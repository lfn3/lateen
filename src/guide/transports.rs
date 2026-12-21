//! Adding behaviour to a transport, such as logging or retries, and carrying
//! calls over channels other than TCP.
//!
//! `Transport` has three methods, `call`, `fire_and_forget` and `flush`, so adding
//! cross-cutting behaviour such as logging or timing is a matter of wrapping
//! another transport:
//!
#![cfg_attr(all(feature = "serde", feature = "tcp"), doc = "```rust")]
#![cfg_attr(not(all(feature = "serde", feature = "tcp")), doc = "```rust,ignore")]
//! # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/kv.rs"));
//! use lateen::{CallError, CarryMethod, EncodedReply, Transport, TransportError};
//! use std::time::Instant;
//!
//! #[derive(Clone)]
//! pub struct Timed<T>(pub T);
//!
//! impl<T: Transport> Transport for Timed<T> {
//!     type Format = T::Format;
//!     type Held = T::Held;
//!
//!     async fn call<M>(
//!         &self,
//!         arg: M::Arg<'_>,
//!     ) -> Result<EncodedReply<M, T::Format, T::Held>, CallError<!>>
//!     where
//!         M: CarryMethod<Self::Format>,
//!     {
//!         let start = Instant::now();
//!         let result = self.0.call::<M>(arg).await;
//!         println!("{}.{} took {:?}", M::SERVICE, M::NAME, start.elapsed());
//!         result
//!     }
//!
//!     async fn fire_and_forget<M>(&self, arg: M::Arg<'_>) -> Result<(), TransportError>
//!     where
//!         M: CarryMethod<Self::Format>,
//!     {
//!         self.0.fire_and_forget::<M>(arg).await
//!     }
//!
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
//! A call's reply comes back still encoded, as an `EncodedReply` holding it in
//! the transport's `Held` (for most transports, the frame's body), and the
//! client method reads it; a wrapper passes it through.
//!
//! Each call is to one method, `M`, which says where it goes, what its
//! argument is and how its reply is read. `Transport` takes the argument by
//! value, so a wrapper like this can send it only once. To send a request more than once, wrap an `EncodedTransport`
//! instead: it takes the service name, the method's index and its argument
//! already encoded in the transport's format, and returns a call's reply still
//! encoded. Every `EncodedTransport` is a `Transport` too. `TcpTransport` and
//! `MultiplexedTransport` are encoded transports; `InMemoryTransport`
//! implements only `Transport`.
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
