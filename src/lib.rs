//! Batched request execution for services built on Motore.
//!
//! [`BatchedService::builder`] builds a batching service, and
//! [`BatchedService::run`] runs a task against the single-request service it
//! yields. Each call of that service travels to the batching loop through an
//! unbuffered channel, and the loop drives the task future together with the
//! batched service calls.
//!
//! The `service_send` feature, enabled by default, forwards to the motore
//! feature of the same name and keeps the batching machinery `Send`, so a
//! multi-threaded runtime can drive it. Building with
//! `default-features = false` drops every `Send` requirement, which suits
//! single-threaded environments like wasm.

use std::{
    fmt,
    future::{Future, poll_fn},
    num::{NonZeroUsize, TryFromIntError},
    pin::pin,
    sync::Arc,
    task::Poll,
};

/// The trait that a custom lock must implement.
pub use lock_api::RawMutex;
/// Marker types that implementors of [`RawMutex`] use for the `GuardMarker` associated type.
pub use lock_api::{GuardNoSend, GuardSend};
/// The service trait that [`BatchedService`] wraps.
pub use motore::UnaryService;
/// The default lock of [`BatchedService`] and [`BatchRequestService`].
pub use parking_lot::RawMutex as DefaultLock;

use bon::bon;
use futures_intrusive::{
    buffer::ArrayBuf,
    channel::{
        TryReceiveError,
        shared::{GenericReceiver, GenericSender, generic_channel},
    },
};
use object_pool::Pool;

#[cfg(not(feature = "service_send"))]
use std::marker::PhantomData;

/// The thread-safety bounds of the batching machinery while the
/// `service_send` feature is on.
///
/// The marker traits collapse the conditional `Send` requirements into
/// single names, so both feature configurations share one implementation.
#[cfg(feature = "service_send")]
#[doc(hidden)]
pub mod maybe_send {
    /// Requires `Send`, matching the future returned by motore with `service_send`.
    pub trait MaybeSend: Send {}
    impl<T: Send> MaybeSend for T {}

    /// Requires `Send + Sync` for the batched service itself.
    pub trait MaybeSendSync: Send + Sync {}
    impl<T: Send + Sync> MaybeSendSync for T {}

    /// The lock bounds of the internal channels.
    pub trait MaybeSendSyncLock: super::RawMutex + Send + Sync + 'static {}
    impl<Lock: super::RawMutex + Send + Sync + 'static> MaybeSendSyncLock for Lock {}
}

/// The thread-safety bounds of the batching machinery while the
/// `service_send` feature is off, for single-threaded environments.
///
/// The marker traits collapse the conditional `Send` requirements into
/// single names, so both feature configurations share one implementation.
#[cfg(not(feature = "service_send"))]
#[doc(hidden)]
pub mod maybe_send {
    /// Applies to every type, keeping the batching machinery free of `Send` requirements.
    pub trait MaybeSend {}
    impl<T> MaybeSend for T {}

    /// Applies to every type, keeping the batched service free of `Send` and `Sync` requirements.
    pub trait MaybeSendSync {}
    impl<T> MaybeSendSync for T {}

    /// The lock bounds of the internal channels.
    pub trait MaybeSendSyncLock: super::RawMutex + 'static {}
    impl<Lock: super::RawMutex + 'static> MaybeSendSyncLock for Lock {}
}

use maybe_send::{MaybeSend, MaybeSendSync, MaybeSendSyncLock};

/// The item wrapper of the internal channels.
///
/// With the `service_send` feature the items are the values themselves.
/// Without the feature each item is a `SendWrapper`, which satisfies the
/// `Send` requirement of the futures-intrusive channel constructor while
/// the value itself stays on the thread that created it.
///
/// [`SendWrapper`]: send_wrapper::SendWrapper
#[cfg(feature = "service_send")]
mod sendable {
    /// The form of an item stored in a channel.
    pub(crate) type Sendable<T> = T;

    /// Stores a value in its channel item form.
    pub(crate) const fn wrap<T>(value: T) -> Sendable<T> {
        value
    }

    /// Recovers a value from its channel item form.
    pub(crate) const fn unwrap<T>(value: Sendable<T>) -> T {
        value
    }
}

#[cfg(not(feature = "service_send"))]
mod sendable {
    use send_wrapper::SendWrapper;

    /// The form of an item stored in a channel.
    pub(crate) type Sendable<T> = SendWrapper<T>;

    /// Stores a value in its channel item form.
    pub(crate) fn wrap<T>(value: T) -> Sendable<T> {
        SendWrapper::new(value)
    }

    /// Recovers a value from its channel item form.
    pub(crate) fn unwrap<T>(value: Sendable<T>) -> T {
        value.take()
    }
}

use sendable::{Sendable, unwrap, wrap};

/// A request handed from the single-request service to the batching loop.
struct Envelope<Request, Response: 'static, Error: 'static, Lock>
where
    Lock: RawMutex,
{
    /// The request to send as part of a batch.
    request: Request,
    /// Sends the response for this request back to its waiting call.
    back: BackSender<Response, Error, Lock>,
}

impl<Request, Response, Error, Lock> fmt::Debug for Envelope<Request, Response, Error, Lock>
where
    Lock: RawMutex,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Envelope").finish_non_exhaustive()
    }
}

/// Buffer of a back channel, which carries at most one response.
type BackChannel<Response, Error> =
    ArrayBuf<Sendable<Result<Response, Error>>, [Sendable<Result<Response, Error>>; 1]>;

/// Sends one response from the batching loop back to a waiting call.
type BackSender<Response, Error, Lock> =
    GenericSender<Lock, Sendable<Result<Response, Error>>, BackChannel<Response, Error>>;

/// Receives one response from the batching loop for a waiting call.
type BackReceiver<Response, Error, Lock> =
    GenericReceiver<Lock, Sendable<Result<Response, Error>>, BackChannel<Response, Error>>;

/// A sender and receiver pair of a back channel, one per in-flight call.
type BackChannelPair<Response, Error, Lock> = (
    BackSender<Response, Error, Lock>,
    BackReceiver<Response, Error, Lock>,
);

/// Buffer of the request channel, which never stores an envelope.
type RequestChannel<Request, Response, Error, Lock> = ArrayBuf<
    Sendable<Envelope<Request, Response, Error, Lock>>,
    [Sendable<Envelope<Request, Response, Error, Lock>>; 0],
>;

/// Sends envelopes from the single-request service to the batching loop.
type RequestSender<Request, Response, Error, Lock> = GenericSender<
    Lock,
    Sendable<Envelope<Request, Response, Error, Lock>>,
    RequestChannel<Request, Response, Error, Lock>,
>;

/// Receives envelopes from the single-request service.
type RequestReceiver<Request, Response, Error, Lock> = GenericReceiver<
    Lock,
    Sendable<Envelope<Request, Response, Error, Lock>>,
    RequestChannel<Request, Response, Error, Lock>,
>;

/// The single-request service passed to the task builder.
///
/// Each call takes a back channel sender and receiver pair from the pool,
/// sends an envelope carrying the sender through the unbuffered channel, and
/// waits on the receiver until the batching loop writes the response. A call
/// returns its pair to the pool after receiving the response; a dropped call
/// drops its pair instead, so its channel can never reach a later call.
///
/// `Lock` parameterizes the lock used by the internal channels and defaults
/// to [`DefaultLock`]. Environments without parking support can pass a
/// custom lock that implements [`RawMutex`], for example a spin lock.
pub struct BatchRequestService<
    Request: 'static,
    Response: 'static,
    Error: 'static,
    Lock = DefaultLock,
> where
    Lock: MaybeSendSyncLock,
{
    /// Sends envelopes to the batching loop.
    sender: RequestSender<Request, Response, Error, Lock>,
    /// Pool of reusable back channel sender and receiver pairs.
    back_pool: Arc<Pool<BackChannelPair<Response, Error, Lock>>>,
    /// Marks the service single-threaded while the `service_send` feature is off.
    #[cfg(not(feature = "service_send"))]
    _single_threaded: PhantomData<*mut ()>,
}

impl<Request, Response, Error, Lock> Clone for BatchRequestService<Request, Response, Error, Lock>
where
    Lock: MaybeSendSyncLock,
{
    /// Creates another handle to the same batching loop.
    fn clone(&self) -> Self {
        Self {
            sender: self.sender.clone(),
            back_pool: Arc::clone(&self.back_pool),
            #[cfg(not(feature = "service_send"))]
            _single_threaded: PhantomData,
        }
    }
}

impl<Request, Response, Error, Lock> fmt::Debug
    for BatchRequestService<Request, Response, Error, Lock>
where
    Lock: MaybeSendSyncLock,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BatchRequestService")
            .finish_non_exhaustive()
    }
}

impl<Request, Response, Error, Lock> BatchRequestService<Request, Response, Error, Lock>
where
    Request: MaybeSend,
    Response: MaybeSend,
    Error: MaybeSend,
    Lock: MaybeSendSyncLock,
{
    /// Sends the request to the batching loop and waits for its response.
    async fn call_inner(&self, request: Request) -> Result<Response, Error> {
        let reusable =
            self.back_pool.pull(|| {
                generic_channel::<
                    Lock,
                    Sendable<Result<Response, Error>>,
                    BackChannel<Response, Error>,
                >(1)
            });
        let (_pool, pair) = reusable.detach();
        self.sender
            .send(wrap(Envelope {
                request,
                back: pair.0.clone(),
            }))
            .await
            .expect("the request channel cannot be closed while a call is pending");
        let result = unwrap(
            pair.1
                .receive()
                .await
                .expect("the back channel cannot be closed while a call is pending"),
        );
        self.back_pool.attach(pair);
        result
    }
}

impl<Request, Response, Error, Lock> UnaryService<Request>
    for BatchRequestService<Request, Response, Error, Lock>
where
    Request: MaybeSend,
    Response: MaybeSend,
    Error: MaybeSend,
    Lock: MaybeSendSyncLock,
{
    type Response = Response;

    type Error = Error;

    /// Processes one request through the batching loop.
    ///
    /// # Cancellation
    ///
    /// Dropping the returned future is safe at any point. The call's back
    /// channel closes, so the dispatched batch discards the orphaned
    /// response and later calls keep their own responses.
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
///
/// `Lock` parameterizes the lock used by the internal channels and defaults
/// to [`DefaultLock`]. Environments without parking support can pass a
/// custom lock that implements [`RawMutex`], for example a spin lock.
pub struct BatchedService<
    Request: 'static,
    Response: 'static,
    Error: 'static,
    Service,
    Lock = DefaultLock,
> where
    Lock: MaybeSendSyncLock,
{
    /// Maximum number of requests to collect in one batch.
    max_batch: NonZeroUsize,
    /// Receives requests from the single-request service.
    receiver: RequestReceiver<Request, Response, Error, Lock>,
    /// Single-request service handed to the task builder.
    request_service: BatchRequestService<Request, Response, Error, Lock>,
    /// Service called with each collected batch of requests.
    service: Service,
    /// Marks the service single-threaded while the `service_send` feature is off.
    #[cfg(not(feature = "service_send"))]
    _single_threaded: PhantomData<*mut ()>,
}

impl<Request, Response, Error, Service, Lock> fmt::Debug
    for BatchedService<Request, Response, Error, Service, Lock>
where
    Lock: MaybeSendSyncLock,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BatchedService")
            .finish_non_exhaustive()
    }
}

#[bon]
impl<Request, Response, Error, Service> BatchedService<Request, Response, Error, Service>
where
    Request: MaybeSend + 'static,
    Response: MaybeSend + 'static,
    Error: Clone + MaybeSend + 'static,
    Service:
        UnaryService<Box<[Request]>, Response = Box<[Response]>, Error = Error> + MaybeSendSync,
{
    /// Builds a batching service around `service` with the default lock.
    ///
    /// `service` accepts a batch of requests and returns one response for each
    /// request in the same order. `initial_back_channels` pre-allocates that
    /// many back channels and defaults to 4; the pool grows while more calls
    /// are in flight. `max_batch` limits the number of requests in one call
    /// to `service` and defaults to 16.
    #[builder(finish_fn = build)]
    pub fn builder(
        service: Service,
        #[builder(default = 4)] initial_back_channels: usize,
        /// Limits the number of requests in one call to `service`.
        ///
        /// # Errors
        ///
        /// Returns an error when the value is zero.
        #[builder(
            with = |value: usize| -> Result<_, TryFromIntError> { NonZeroUsize::try_from(value) },
            default = NonZeroUsize::new(16).expect("16 is not zero"),
        )]
        max_batch: NonZeroUsize,
    ) -> Self {
        build_batched_service(initial_back_channels, max_batch, service)
    }
}

#[bon]
impl<Request, Response, Error, Service, Lock>
    BatchedService<Request, Response, Error, Service, Lock>
where
    Request: MaybeSend + 'static,
    Response: MaybeSend + 'static,
    Error: Clone + MaybeSend + 'static,
    Service:
        UnaryService<Box<[Request]>, Response = Box<[Response]>, Error = Error> + MaybeSendSync,
    Lock: MaybeSendSyncLock,
{
    /// Builds a batching service around `service` with the lock `Lock`.
    ///
    /// `service` accepts a batch of requests and returns one response for each
    /// request in the same order. `initial_back_channels` pre-allocates that
    /// many back channels and defaults to 4; the pool grows while more calls
    /// are in flight. `max_batch` limits the number of requests in one call
    /// to `service` and defaults to 16.
    #[builder(finish_fn = build)]
    pub fn builder_with_lock(
        service: Service,
        #[builder(default = 4)] initial_back_channels: usize,
        /// Limits the number of requests in one call to `service`.
        ///
        /// # Errors
        ///
        /// Returns an error when the value is zero.
        #[builder(
            with = |value: usize| -> Result<_, TryFromIntError> { NonZeroUsize::try_from(value) },
            default = NonZeroUsize::new(16).expect("16 is not zero"),
        )]
        max_batch: NonZeroUsize,
    ) -> Self {
        build_batched_service(initial_back_channels, max_batch, service)
    }

    /// Runs `task_builder` against the single-request service, dispatching
    /// each collected batch to the batched service, and returns the task output.
    ///
    /// A batch dispatches once it reaches `max_batch`, or once polling the
    /// task yields no new requests while requests are collected.
    pub async fn run<Builder, Task>(self, task_builder: Builder) -> Task::Output
    where
        Builder: FnOnce(BatchRequestService<Request, Response, Error, Lock>) -> Task,
        Task: Future,
    {
        let Self {
            max_batch,
            receiver,
            request_service,
            service,
            #[cfg(not(feature = "service_send"))]
                _single_threaded: _,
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

                    let remaining = max_batch.get() - batch.len();
                    let (requests, backs): (Vec<Request>, Vec<BackSender<Response, Error, Lock>>) =
                        std::iter::from_fn(|| match receiver.try_receive() {
                            Ok(envelope) => {
                                let Envelope { request, back } = unwrap(envelope);
                                Some((request, back))
                            }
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
                    if batch.len() == max_batch.get() {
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

/// Builds the channels and the single-request service for a batching loop.
fn build_batched_service<Request, Response, Error, Service, Lock>(
    initial_back_channels: usize,
    max_batch: NonZeroUsize,
    service: Service,
) -> BatchedService<Request, Response, Error, Service, Lock>
where
    Request: MaybeSend + 'static,
    Response: MaybeSend + 'static,
    Error: Clone + MaybeSend + 'static,
    Service:
        UnaryService<Box<[Request]>, Response = Box<[Response]>, Error = Error> + MaybeSendSync,
    Lock: MaybeSendSyncLock,
{
    let (sender, receiver) = generic_channel::<
        Lock,
        Sendable<Envelope<Request, Response, Error, Lock>>,
        RequestChannel<Request, Response, Error, Lock>,
    >(0);
    let back_pool = Arc::new(Pool::new(initial_back_channels, || {
        generic_channel::<Lock, Sendable<Result<Response, Error>>, BackChannel<Response, Error>>(1)
    }));
    let request_service = BatchRequestService {
        sender,
        back_pool,
        #[cfg(not(feature = "service_send"))]
        _single_threaded: PhantomData,
    };
    BatchedService {
        max_batch,
        receiver,
        request_service,
        service,
        #[cfg(not(feature = "service_send"))]
        _single_threaded: PhantomData,
    }
}

/// Calls the batched service with a batch and writes each response back.
async fn dispatch_batch<Request, Response, Error, Service, Lock>(
    service: &Service,
    requests: Box<[Request]>,
    back_senders: Box<[BackSender<Response, Error, Lock>]>,
) where
    Request: MaybeSend,
    Response: MaybeSend,
    Error: Clone + MaybeSend,
    Service:
        UnaryService<Box<[Request]>, Response = Box<[Response]>, Error = Error> + MaybeSendSync,
    Lock: MaybeSendSyncLock,
{
    match service.call(requests).await {
        Ok(responses) => {
            assert_eq!(
                responses.len(),
                back_senders.len(),
                "the batched service returned a response count that differs from the request count",
            );
            for (response, back_sender) in responses.into_iter().zip(back_senders) {
                drop(back_sender.send(wrap(Ok(response))).await);
            }
        }
        Err(error) => {
            for back_sender in back_senders {
                drop(back_sender.send(wrap(Err(error.clone()))).await);
            }
        }
    }
}
