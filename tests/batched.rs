use std::{
    convert::Infallible,
    num::NonZeroUsize,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    task::Poll,
};

use futures::future::join_all;
use lock_api::RawMutex;
use motore::UnaryService;
use motore_batch::BatchedService;

/// A spin lock for exercising the custom lock path.
struct SpinLock(AtomicBool);

// SAFETY: the lock only guards short critical sections in a single-threaded
// test executor, so spinning never deadlocks.
unsafe impl RawMutex for SpinLock {
    const INIT: Self = Self(AtomicBool::new(false));

    type GuardMarker = lock_api::GuardSend;

    fn lock(&self) {
        while self.0.swap(true, Ordering::Acquire) {
            std::hint::spin_loop();
        }
    }

    fn try_lock(&self) -> bool {
        !self.0.swap(true, Ordering::Acquire)
    }

    unsafe fn unlock(&self) {
        self.0.store(false, Ordering::Release);
    }
}

/// Yields to the executor once before returning.
async fn yield_once() {
    let mut pending = true;
    std::future::poll_fn(move |cx| {
        if pending {
            pending = false;
            cx.waker().wake_by_ref();
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    })
    .await;
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct TestError;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

struct DoublingService {
    batch_sizes: Arc<Mutex<Vec<usize>>>,
    fail: bool,
}

impl DoublingService {
    fn new(fail: bool) -> Self {
        Self {
            batch_sizes: Arc::new(Mutex::new(Vec::new())),
            fail,
        }
    }
}

impl UnaryService<Box<[u32]>> for DoublingService {
    type Response = Box<[u32]>;

    type Error = TestError;

    async fn call(&self, requests: Box<[u32]>) -> Result<Self::Response, Self::Error> {
        lock(&self.batch_sizes).push(requests.len());
        if self.fail {
            return Err(TestError);
        }
        Ok(requests
            .iter()
            .map(|request| request * 2)
            .collect::<Box<[_]>>())
    }
}

#[test]
fn batches_calls_made_in_one_task_poll() {
    let service = DoublingService::new(false);
    let batch_sizes = Arc::clone(&service.batch_sizes);
    let batched = BatchedService::new(None, service);
    let result = futures::executor::block_on(batched.run(|service| async move {
        join_all((0..3u32).map(|request| service.call(request)))
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
    }));

    assert_eq!(result.unwrap(), vec![0, 2, 4]);
    assert_eq!(*lock(&batch_sizes), vec![3]);
}

#[test]
fn max_batch_splits_pending_requests() {
    let service = DoublingService::new(false);
    let batch_sizes = Arc::clone(&service.batch_sizes);
    let batched = BatchedService::new(
        Some(NonZeroUsize::try_from(2).expect("2 is non-zero")),
        service,
    );
    let result = futures::executor::block_on(batched.run(|service| async move {
        join_all((0..5u32).map(|request| service.call(request)))
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
    }));

    assert_eq!(result.unwrap(), vec![0, 2, 4, 6, 8]);
    let mut sizes = lock(&batch_sizes).clone();
    sizes.sort_unstable();
    assert_eq!(sizes, vec![1, 2, 2]);
}

#[test]
fn sequential_calls_each_resolve_before_the_next() {
    let service = DoublingService::new(false);
    let batch_sizes = Arc::clone(&service.batch_sizes);
    let batched = BatchedService::new(None, service);
    let result = futures::executor::block_on(batched.run(|service| async move {
        let first = service.call(3).await?;
        let second = service.call(4).await?;
        Ok::<_, TestError>(vec![first, second])
    }));

    assert_eq!(result.unwrap(), vec![6, 8]);
    assert_eq!(*lock(&batch_sizes), vec![1, 1]);
}

#[test]
fn batch_error_reaches_every_request() {
    let service = DoublingService::new(true);
    let batched = BatchedService::new(None, service);
    let result: Vec<Result<u32, TestError>> =
        futures::executor::block_on(batched.run(|service| async move {
            join_all((0..3u32).map(|request| service.call(request))).await
        }));

    assert_eq!(result, vec![Err(TestError), Err(TestError), Err(TestError)]);
}

#[test]
fn requests_across_task_polls_share_one_batch() {
    let service = DoublingService::new(false);
    let batch_sizes = Arc::clone(&service.batch_sizes);
    let batched = BatchedService::new(None, service);
    let result = futures::executor::block_on(batched.run(|service| async move {
        let mut calls = Vec::new();
        for request in 0..4u32 {
            let mut call = Box::pin(service.call(request));
            std::future::poll_fn(|cx| {
                assert!(
                    call.as_mut().poll(cx).is_pending(),
                    "the send registers before the loop can receive it"
                );
                Poll::Ready(())
            })
            .await;
            calls.push(call);
            yield_once().await;
        }
        join_all(calls)
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
    }));

    assert_eq!(result.unwrap(), vec![0, 2, 4, 6]);
    assert_eq!(*lock(&batch_sizes), vec![4]);
}

#[test]
fn task_output_is_returned_unchanged() {
    let service = DoublingService::new(false);
    let batched = BatchedService::new(None, service);

    assert_eq!(
        futures::executor::block_on(batched.run(|_service| async move { 42u32 })),
        42
    );
}

#[test]
fn empty_task_with_infallible_service() {
    struct EmptyService;

    impl UnaryService<Box<[Infallible]>> for EmptyService {
        type Response = Box<[Infallible]>;

        type Error = Infallible;

        async fn call(&self, requests: Box<[Infallible]>) -> Result<Self::Response, Self::Error> {
            Ok(requests)
        }
    }

    let batched = BatchedService::new(None, EmptyService);

    assert_eq!(
        futures::executor::block_on(batched.run(|_service| async move { 7u8 })),
        7
    );
}

#[test]
fn custom_lock_supports_batching() {
    let service = DoublingService::new(false);
    let batch_sizes = Arc::clone(&service.batch_sizes);
    let batched = BatchedService::<u32, u32, TestError, DoublingService, SpinLock>::new_with_lock(
        None, service,
    );
    let result = futures::executor::block_on(batched.run(|service| async move {
        join_all((0..3u32).map(|request| service.call(request)))
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
    }));

    assert_eq!(result.unwrap(), vec![0, 2, 4]);
    assert_eq!(*lock(&batch_sizes), vec![3]);
}
