//! Batched request execution for services built on Motore.
//!
//! [`BatchedService::new`] builds a batching service, and
//! [`BatchedService::run`] runs a task against the single-request service it
//! yields. Each call of that service travels to the batching loop through an
//! unbuffered channel, and the loop drives the task future together with the
//! batched service calls.

use std::{
    fmt,
    future::{Future, poll_fn},
    num::NonZeroUsize,
    pin::pin,
    sync::Arc,
    task::Poll,
};

use futures_intrusive::{
    buffer::ArrayBuf,
    channel::{
        TryReceiveError,
        shared::{
            GenericReceiver, GenericSender, Receiver, Sender, generic_channel, unbuffered_channel,
        },
    },
};
use lockfree_object_pool::LinearObjectPool;
use motore::UnaryService;

/// Buffer of a back channel, which carries at most one response.
type BackChannel<Response, Error> = ArrayBuf<Result<Response, Error>, [Result<Response, Error>; 1]>;

/// Sends one response from the batching loop back to a waiting call.
type BackSender<Response, Error> =
    GenericSender<parking_lot::RawMutex, Result<Response, Error>, BackChannel<Response, Error>>;

/// Receives one response from the batching loop for a waiting call.
type BackReceiver<Response, Error> =
    GenericReceiver<parking_lot::RawMutex, Result<Response, Error>, BackChannel<Response, Error>>;

/// A sender and receiver pair of a back channel, one per in-flight call.
type BackChannelPair<Response, Error> =
    (BackSender<Response, Error>, BackReceiver<Response, Error>);

/// A request handed from the single-request service to the batching loop.
struct Envelope<Request, Response: 'static, Error: 'static> {
    /// The request to send as part of a batch.
    request: Request,
    /// Sends the response for this request back to its waiting call.
    back: BackSender<Response, Error>,
}

impl<Request, Response, Error> fmt::Debug for Envelope<Request, Response, Error> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Envelope").finish_non_exhaustive()
    }
}

/// The single-request service passed to the task builder.
///
/// Each call borrows a back channel sender and receiver pair from the pool,
/// sends an envelope carrying the sender through the unbuffered channel, and
/// waits on the receiver until the batching loop writes the response.
pub struct BatchRequestService<Request: 'static, Response: 'static, Error: 'static> {
    /// Sends envelopes to the batching loop.
    sender: Sender<Envelope<Request, Response, Error>>,
    /// Pool of reusable back channel sender and receiver pairs.
    back_pool: Arc<LinearObjectPool<BackChannelPair<Response, Error>>>,
}

impl<Request, Response, Error> Clone for BatchRequestService<Request, Response, Error> {
    /// Creates another handle to the same batching loop.
    fn clone(&self) -> Self {
        Self {
            sender: self.sender.clone(),
            back_pool: Arc::clone(&self.back_pool),
        }
    }
}

impl<Request, Response, Error> fmt::Debug for BatchRequestService<Request, Response, Error> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BatchRequestService")
            .finish_non_exhaustive()
    }
}

impl<Request, Response, Error> BatchRequestService<Request, Response, Error>
where
    Request: Send,
    Response: Send,
    Error: Send,
{
    /// Sends the request to the batching loop and waits for its response.
    async fn call_inner(&self, request: Request) -> Result<Response, Error> {
        let back = self.back_pool.pull_owned();
        self.sender
            .send(Envelope {
                request,
                back: back.0.clone(),
            })
            .await
            .expect("the unbuffered channel cannot be closed while a call is pending");
        back.1
            .receive()
            .await
            .expect("the back channel cannot be closed while a call is pending")
    }
}

impl<Request, Response, Error> UnaryService<Request>
    for BatchRequestService<Request, Response, Error>
where
    Request: Send,
    Response: Send,
    Error: Send,
{
    type Response = Response;

    type Error = Error;

    async fn call(&self, request: Request) -> Result<Self::Response, Self::Error> {
        self.call_inner(request).await
    }
}

/// One iteration of the batching loop.
enum PollOutcome<Batch, Output> {
    /// The task future finished.
    Done(Output),
    /// A batch of requests was collected and is ready to dispatch.
    Batch(Batch),
}

/// Collects requests into batches and calls a batched service.
pub struct BatchedService<Request: 'static, Response: 'static, Error: 'static, Service> {
    /// Maximum number of requests to collect in one batch.
    max_batch: Option<NonZeroUsize>,
    /// Receives requests from the single-request service.
    receiver: Receiver<Envelope<Request, Response, Error>>,
    /// Single-request service handed to the task builder.
    request_service: BatchRequestService<Request, Response, Error>,
    /// Service called with each collected batch of requests.
    service: Service,
}

impl<Request, Response, Error, Service> fmt::Debug
    for BatchedService<Request, Response, Error, Service>
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BatchedService")
            .finish_non_exhaustive()
    }
}

impl<Request, Response, Error, Service> BatchedService<Request, Response, Error, Service>
where
    Request: Send + 'static,
    Response: Send + 'static,
    Error: Clone + Send + 'static,
    Service: UnaryService<Box<[Request]>, Response = Box<[Response]>, Error = Error> + Send + Sync,
{
    /// Creates a batching service around `service`.
    ///
    /// `service` accepts a batch of requests and returns one response for each
    /// request in the same order. `max_batch` limits the number of requests in
    /// one call to `service`; when it is `None`, a batch may contain every
    /// request that is pending at dispatch time.
    pub fn new<MaxBatch>(max_batch: MaxBatch, service: Service) -> Self
    where
        MaxBatch: Into<Option<NonZeroUsize>>,
    {
        let (sender, receiver) = unbuffered_channel::<Envelope<Request, Response, Error>>();
        let back_pool = Arc::new(LinearObjectPool::new(
            || {
                generic_channel::<
                    parking_lot::RawMutex,
                    Result<Response, Error>,
                    BackChannel<Response, Error>,
                >(1)
            },
            |back| {
                while back.1.try_receive().is_ok() {}
            },
        ));
        let request_service = BatchRequestService { sender, back_pool };
        Self {
            max_batch: max_batch.into(),
            receiver,
            request_service,
            service,
        }
    }

    /// Runs `task_builder` against the single-request service, dispatching
    /// each collected batch to the batched service, and returns the task output.
    ///
    /// A batch dispatches once it reaches `max_batch`, or once polling the
    /// task yields no new requests while requests are collected.
    pub async fn run<Builder, Task>(self, task_builder: Builder) -> Task::Output
    where
        Builder: FnOnce(BatchRequestService<Request, Response, Error>) -> Task,
        Task: Future,
    {
        let Self {
            max_batch,
            receiver,
            request_service,
            service,
        } = self;
        let mut task = pin!(task_builder(request_service));

        loop {
            let outcome = poll_fn(|cx| {
                let mut batch = Vec::new();
                let mut back_senders = Vec::new();
                loop {
                    if let Poll::Ready(output) = task.as_mut().poll(cx) {
                        return Poll::Ready(PollOutcome::Done(output));
                    }

                    let remaining = max_batch.map_or(usize::MAX, |limit| limit.get() - batch.len());
                    let (requests, backs): (Vec<Request>, Vec<BackSender<Response, Error>>) =
                        std::iter::from_fn(|| match receiver.try_receive() {
                            Ok(Envelope { request, back }) => Some((request, back)),
                            Err(TryReceiveError::Empty) => None,
                            Err(error) => {
                                debug_assert!(
                                    error.is_closed(),
                                    "try_receive only fails when empty or closed"
                                );
                                None
                            }
                        })
                        .take(remaining)
                        .unzip();

                    if requests.is_empty() {
                        return if batch.is_empty() {
                            Poll::Pending
                        } else {
                            Poll::Ready(PollOutcome::Batch((batch, back_senders)))
                        };
                    }

                    batch.extend(requests);
                    back_senders.extend(backs);
                    if max_batch.is_some_and(|limit| batch.len() == limit.get()) {
                        return Poll::Ready(PollOutcome::Batch((batch, back_senders)));
                    }
                }
            })
            .await;

            match outcome {
                PollOutcome::Done(output) => return output,
                PollOutcome::Batch((requests, back_senders)) => {
                    dispatch_batch(
                        &service,
                        requests.into_boxed_slice(),
                        back_senders.into_boxed_slice(),
                    )
                    .await;
                }
            }
        }
    }
}

/// Calls the batched service with a batch and writes each response back.
async fn dispatch_batch<Request, Response, Error, Service>(
    service: &Service,
    requests: Box<[Request]>,
    back_senders: Box<[BackSender<Response, Error>]>,
) where
    Request: Send,
    Response: Send,
    Error: Clone + Send,
    Service: UnaryService<Box<[Request]>, Response = Box<[Response]>, Error = Error> + Send + Sync,
{
    match service.call(requests).await {
        Ok(responses) => {
            assert_eq!(
                responses.len(),
                back_senders.len(),
                "the batched service returned a response count that differs from the request count",
            );
            for (response, back_sender) in responses.into_iter().zip(back_senders) {
                drop(back_sender.send(Ok(response)).await);
            }
        }
        Err(error) => {
            for back_sender in back_senders {
                drop(back_sender.send(Err(error.clone())).await);
            }
        }
    }
}
