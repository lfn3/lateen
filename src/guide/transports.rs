//! Adding behaviour to a transport, such as logging or retries, and carrying
//! calls over channels other than TCP.
//!
//! A transport is a `Transport<R>` for each request `R` it sends, and for
//! each request's `Tell<R>`, and it implements `Flush`. A client takes any
//! transport with all three for its service (see `Calls`). So adding
//! cross-cutting behaviour such as logging or timing is a matter of wrapping
//! another transport, once for every kind of request:
//!
#![cfg_attr(all(feature = "serde", feature = "tcp"), doc = "```rust")]
#![cfg_attr(not(all(feature = "serde", feature = "tcp")), doc = "```rust,ignore")]
//! # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/kv.rs"));
//! use lateen::{Flush, Request, Transport, TransportError};
//! use std::time::Instant;
//!
//! #[derive(Clone)]
//! pub struct Timed<T>(pub T);
//!
//! // Covers calls and `Tell`s alike, to any service `T` sends.
//! impl<T: Transport<R>, R: Request + Send> Transport<R> for Timed<T> {
//!     type Response = T::Response;
//!     type Error = T::Error;
//!
//!     async fn call(&self, req: R) -> Result<T::Response, T::Error> {
//!         let name = format!("{}.{}", req.service_name(), req.method_name());
//!         let start = Instant::now();
//!         let result = self.0.call(req).await;
//!         println!("{name} took {:?}", start.elapsed());
//!         result
//!     }
//! }
//!
//! impl<T: Flush> Flush for Timed<T> {
//!     async fn flush(&self) -> Result<(), TransportError> {
//!         self.0.flush().await
//!     }
//! }
//!
//! // let client = KvStoreClient::new(Timed(TcpTransport::<Postcard>::connect(addr).await?));
//! # #[tokio::main]
//! # async fn main() {
//! #     let client = KvStoreClient::new(Timed(in_memory_transport()));
//! #     assert_eq!(client.count().await.unwrap(), 0);
//! # }
//! ```
//!
//! A call's response is its reply as the transport returns it, which the
//! client reads: for most transports an `EncodedReply` holding the frame's
//! body. A wrapper like `Timed` passes it through. A wrapper can also
//! implement `Transport<R>` for one service's requests alone, to cache its
//! replies, say.
//!
//! `Transport` takes each request by value, so a wrapper like this can send it
//! only once. To send a request more than once, wrap an `EncodedTransport`
//! instead: it takes the service name, the method's index and its argument
//! already encoded in the transport's format, and returns a call's reply still
//! encoded. Every `EncodedTransport` is a `Transport` for each request its
//! format carries, so wrappers like `Timed` go around it: `Timed<Retry<..>>`.
//! A wrapper can't be both, so encoded wrappers go innermost. `TcpTransport`
//! and `MultiplexedTransport` are encoded transports; `InMemoryTransport` and
//! `DirectTransport` implement only `Transport`.
//!
//! This wrapper retries calls that did not run because the server was
//! shutting down. A call that failed any other way may have run, so it is not
//! retried.
//!
#![cfg_attr(all(feature = "serde", feature = "tcp"), doc = "```rust")]
#![cfg_attr(not(all(feature = "serde", feature = "tcp")), doc = "```rust,ignore")]
//! # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/kv.rs"));
//! use lateen::{Body, EncodedTransport, TransportError, WireResponse};
//!
//! #[derive(Clone)]
//! pub struct Retry<T> {
//!     pub inner: T,
//!     pub attempts: usize,
//! }
//!
//! // Retrying sends the body again, so it must be cloneable.
//! impl<T: EncodedTransport> EncodedTransport for Retry<T>
//! where
//!     Body<T::Format>: Clone,
//! {
//!     type Format = T::Format;
//!
//!     async fn call_encoded(
//!         &self,
//!         service: &str,
//!         method: u32,
//!         body: Body<T::Format>,
//!     ) -> Result<WireResponse<Body<T::Format>>, TransportError> {
//!         for _ in 1..self.attempts {
//!             match self.inner.call_encoded(service, method, body.clone()).await {
//!                 Err(TransportError::ShuttingDown) | Ok(WireResponse::ShuttingDown) => {}
//!                 done => return done,
//!             }
//!         }
//!         self.inner.call_encoded(service, method, body).await
//!     }
//!
//!     async fn fire_and_forget_encoded(
//!         &self,
//!         service: &str,
//!         method: u32,
//!         body: Body<T::Format>,
//!     ) -> Result<(), TransportError> {
//!         self.inner.fire_and_forget_encoded(service, method, body).await
//!     }
//!
//!     async fn flush_encoded(&self) -> Result<(), TransportError> {
//!         self.inner.flush_encoded().await
//!     }
//! }
//!
//! // let client = KvStoreClient::new(Retry { inner: reconnecting, attempts: 3 });
//! # #[tokio::main]
//! # async fn main() {
//! #     let client = KvStoreClient::new(Retry { inner: tcp_transport().await, attempts: 3 });
//! #     assert_eq!(client.count().await.unwrap(), 0);
//! # }
//! ```
//!
//! A connection that is going away fails every call the same way, so retrying
//! on it does not help: wrap a transport that picks a connection for each
//! call, such as one that reconnects.
//!
//! ## Other channels
//!
//! To carry calls over something other than TCP, implement `RpcSink` (send
//! batches of requests) and `RpcSource` (receive batches of replies) for your channel and
//! pass them to `MultiplexedTransport::with_driver`, which handles call IDs and
//! matching replies to callers. It returns the transport and its driver, a
//! future that reads replies: spawn it, or poll it alongside the calls.
//! `TcpTransport` is built this way, over `TcpSink` and `TcpSource`. What a
//! sink sends and a source receives
//! is a `Batch` of items (see the `frame` module): requests one way; replies,
//! events and control items such as going-away the other. A channel that
//! carries bytes can lay batches out with `Batch::to_bytes` and
//! `Batch::from_bytes`, as TCP does.
//!
//! On the server side, `Dispatchers` holds registered dispatchers and answers
//! an encoded request, given its service name, method index and body, with the
//! `WireResponse` to send back. `Server` serves byte streams with one. To
//! serve another kind of channel, read each request from it and pass it to
//! `Dispatchers::admit`, which admits it and returns the future that runs it;
//! then send a call's reply back to its caller. Admit a connection's requests
//! to one service one at a time, in the order they were sent, as `Server`
//! does: dispatchers rely on that order.
