//! What can go wrong with a call, and how each side notices a connection that
//! has gone.
//!
//! Awaiting a client method gives `Result<T, lateen::CallError<E>>`, where `E` is the
//! error type from the trait. Your handler's `Err(e)` arrives as
//! `CallError::Service(e)`; the other variants mean the call itself failed.
//!
//! A handler that cannot fail can return `T` directly (including `()`, or
//! nothing at all), or `Result<T, !>` or `Result<T, Infallible>`. Its client
//! method still returns a `Result`, because the call itself can fail, but with
//! `CallError<!>`: there is no `Service` error to handle.
//!
#![cfg_attr(feature = "serde", doc = "```rust")]
#![cfg_attr(not(feature = "serde"), doc = "```rust,ignore")]
//! #[lateen::rpc]
//! pub trait Clock {
//!     async fn now_millis(&self) -> u64;
//!     async fn tick(&self);
//! }
//!
//! async fn read<T>(client: &ClockClient<T>) -> Result<u64, lateen::CallError<!>>
//! where
//!     T: lateen::Transport<Format = lateen::Postcard>,
//! {
//!     client.tick().await?;
//!     client.now_millis().await
//! }
//! # struct Fixed;
//! # impl Clock for Fixed {
//! #     async fn now_millis(&self) -> u64 { 42 }
//! #     async fn tick(&self) {}
//! # }
//! # #[tokio::main]
//! # async fn main() {
//! #     let transport = lateen::InMemoryTransport::<lateen::Postcard>::builder()
//! #         .register(ClockDispatcher::new(Fixed))
//! #         .build();
//! #     assert_eq!(read(&ClockClient::new(transport)).await.unwrap(), 42);
//! # }
//! ```
//!
#![cfg_attr(all(feature = "serde", feature = "tcp"), doc = "```rust")]
#![cfg_attr(not(all(feature = "serde", feature = "tcp")), doc = "```rust,ignore")]
//! # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/kv.rs"));
//! use lateen::CallError;
//!
//! async fn show<T: lateen::Transport<Format = lateen::Postcard>>(client: &KvStoreClient<T>, key: &str) {
//!     match client.get(Get { key: key.into() }).await {
//!         Ok(value) => println!("{key} = {value}"),
//!         Err(CallError::Service(KvError::NotFound(key))) => {
//!             println!("{key} is not set");
//!         }
//!         Err(CallError::Transport(e)) => eprintln!("connection problem: {e}"),
//!         Err(CallError::Protocol(msg)) => eprintln!("client and server disagree: {msg}"),
//!         Err(CallError::Serialization(e)) => eprintln!("could not decode the reply: {e}"),
//!     }
//! }
//! # #[tokio::main]
//! # async fn main() {
//! #     show(&in_memory_client(), "missing").await;
//! # }
//! ```
//!
//! | Variant | When you get it |
//! | --- | --- |
//! | `Service(E)` | The handler returned `Err(E)`. |
//! | `Transport(TransportError)` | The connection failed, closed or went silent (`Unresponsive`), the server is shutting down (`ShuttingDown`, and the call did not run), the request could not be encoded (`Serialization`, and the call was not sent), or the batch holding the reply would not decode (`UndecodableResponse`; other calls carry on). |
//! | `Protocol(String)` | The server could not handle the call: it does not know the service or the method, could not decode the request, or could not encode its reply, or the reply was not one the method gives, which usually means client and server were built from different versions of the trait; or (over TCP) the handler, or decoding the request, panicked. In memory, such a panic reaches the caller instead. |
//! | `Serialization(BoxError)` | The transport's format could not read the reply. With `Postcard`, the error is a `PostcardError`. |
//!
//! ## Connections that drop or go silent
//!
//! If a TCP connection drops, every call waiting on it fails with
//! `CallError::Transport`, and so does every later call on that transport.
//! So does a connection that goes silent, as one does when the network
//! partitions or the server's host loses power: each side sends a heartbeat
//! whenever it has sent nothing else for 10 seconds, and the client gives the
//! connection up once nothing at all has arrived for 30 seconds, failing the
//! calls waiting with `TransportError::Unresponsive`. Once its server starts
//! shutting down, calls on it fail the same way. Whatever the cause,
//! reconnect by calling `TcpTransport::connect` again.
//!
//! The server likewise stops reading from a client it has heard nothing
//! from for 30 seconds, answers what it has read, and closes the connection,
//! so clients that vanish don't hold connections open. Change these with
//! `heartbeat_interval` and `liveness_timeout`, on `Server` and on
//! `TcpTransportBuilder`, keeping each side's timeout well above the other
//! side's interval.
//!
//! None of this limits how long a handler may take. To bound a single call,
//! wrap it in `tokio::time::timeout`: dropping a call stops it waiting.
