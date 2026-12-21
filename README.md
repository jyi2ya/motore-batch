# motore-batch

Motore services work with one request at a time. When a downstream protocol accepts batched requests, one downstream call can carry several requests, but Motore offers no component that gathers a task's requests into such batches.

`motore-batch` fills that gap with `BatchedService`. It wraps a service that accepts `Box<[Request]>` and returns `Box<[Response]>`, and runs a task against a service that accepts one `Request` at a time. The single-request service gathers the task's calls, and the batched service dispatches each batch and routes every response back to its request.

A batch dispatches once it reaches `max_batch`, or as soon as the task stops producing new calls. Requests and responses pair by position, and a failed batch delivers its error to every request in the batch, so the batched service error type must implement `Clone`. Only `UnaryService` is supported; services that need a Motore context cannot be driven from the context-free task future.

The `service_send` feature, enabled by default, forwards to the motore feature of the same name and keeps the batching machinery `Send`. Build with `default-features = false` to drop every `Send` requirement in single-threaded environments such as wasm.

> Note: the use case described above is made up. The actual purpose of this crate is an abstraction that conveniently gathers requests automatically and batches host calls in wasm. :-P

```rust
use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use motore_batch::{BatchedService, UnaryService};

/// A batched service that doubles every request and counts its calls.
struct DoublingService {
    calls: Arc<AtomicUsize>,
}

impl UnaryService<Box<[u32]>> for DoublingService {
    type Response = Box<[u32]>;

    type Error = Infallible;

    async fn call(&self, requests: Box<[u32]>) -> Result<Self::Response, Self::Error> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(requests
            .iter()
            .map(|request| request * 2)
            .collect::<Box<[_]>>())
    }
}

let calls = Arc::new(AtomicUsize::new(0));
let batched = BatchedService::builder()
    .service(DoublingService {
        calls: Arc::clone(&calls),
    })
    .build();
let result = futures::executor::block_on(batched.run(|service| async move {
    // The task issues three separate calls.
    futures::future::join_all((0..3u32).map(|request| service.call(request)))
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
}));

assert_eq!(result.unwrap(), vec![0, 2, 4]);
// The three calls were collected into one batch, so the service ran once.
assert_eq!(calls.load(Ordering::Relaxed), 1);
```

The example drives the future with `futures::executor::block_on`; any executor works.
