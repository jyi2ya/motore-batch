# motore-batch

Motore services work with one request at a time. When a downstream protocol accepts batched requests, one downstream call can carry several requests, but Motore offers no component that gathers a task's requests into such batches.

`motore-batch` fills that gap with `BatchedService`. It wraps a service that accepts `Box<[Request]>` and returns `Box<[Response]>`, and runs a task against a service that accepts one `Request` at a time. The single-request service gathers the task's calls, and the batched service dispatches each batch and routes every response back to its request.

A batch dispatches once it reaches `max_batch`, or as soon as the task stops producing new calls. Requests and responses pair by position, and a failed batch delivers its error to every request in the batch, so the batched service error type must implement `Clone`. Only `motore::UnaryService` is supported; services that need a Motore context cannot be driven from the context-free task future.

> Note: the use case described above is made up. The actual purpose of this crate is an abstraction that conveniently gathers requests automatically and batches host calls in wasm. :-P

```rust
let service = BatchBackend::new();
let batched = BatchedService::new(None, service);
let result = batched.run(|service| async_task(service)).await;
```
