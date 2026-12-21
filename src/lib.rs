//! A small, typed RPC library for async Rust. You describe a service as a trait,
//! put `#[rpc]` on it, and get a client and a server-side dispatcher generated for
//! you. Calls run over TCP, between tasks of one process, or, for tests,
//! entirely in memory, with messages in the format each transport is given,
//! such as [postcard](https://docs.rs/postcard).
//!
//! - **Define once:** one trait is the contract for both client and server.
//! - **Typed errors:** a method that can fail returns `Result<T, E>`, and your
//!   `E` reaches the caller intact. One that cannot fail returns plain `T`.
//! - **Concurrent by default:** many calls can be in flight on one TCP
//!   connection, and the server handles each request in its own task.
//! - **Easy to test:** `InMemoryTransport` runs the same client against your
//!   handler with no sockets.
//!
//! **Status:** early development. The API, and the wire format with it, still
//! change without notice, and nothing is on crates.io yet. Try it out, but pin
//! a commit if you depend on it.
//!
//! ## Setup
//!
//! The crate is not on crates.io yet, so depend on it from git. You also need
//! `serde` to derive `Serialize` and `Deserialize` for your messages, which the
//! `Postcard` format sends. The code `#[rpc]` generates refers to this crate as
//! `lateen`, so keep the dependency named `lateen`.
//!
//! ```toml
//! [dependencies]
//! lateen = { git = "https://github.com/lfn3/lateen" }
//! serde = { version = "1", features = ["derive"] }
//! tokio = { version = "1", features = ["full"] }
//! ```
//!
//! `Postcard` comes from the `serde` feature, and `TcpTransport` and `Server`
//! from the `tcp` feature; both are on by default. The crate itself is split
//! into `lateen-core`, which has neither serde nor networking in it, `lateen-serde`
//! and `lateen-tcp`; `lateen` re-exports all three, so depend only on `lateen`.
//!
//! Each method of a service is a type of its own, which says where the method
//! is sent, what it takes and what it returns. A client calls one method at a
//! time, and on the server each request carries a `ReplyTo` that answers it
//! with its own method's reply and no other, so client and server can't mix
//! up two methods' replies. `#[rpc]` generates the method types, with a client
//! and dispatcher around them. To write them by hand instead, see the
//! `ServiceRequest` docs.
//!
//! For complete programs to copy from, see the
//! [`examples`](https://github.com/lfn3/lateen/tree/main/examples)
//! directory. Each example is a crate with its own `Cargo.toml`, listing only
//! the dependencies above:
//!
//! - [`kv-store`](https://github.com/lfn3/lateen/tree/main/examples/kv-store):
//!   the key-value store below, served and called over TCP.
//! - [`hand-written`](https://github.com/lfn3/lateen/tree/main/examples/hand-written):
//!   a service whose messages, client and dispatcher are written by hand
//!   instead of with `#[rpc]`.
//! - [`clean-shutdown`](https://github.com/lfn3/lateen/tree/main/examples/clean-shutdown):
//!   a single-threaded server shut down gracefully, with a grace period for a
//!   call that runs too long.
//!
//! To run one, use `cargo run -p example-kv-store` from a clone of this
//! repository.
//!
//! ## Defining a service
//!
//! The examples below build a small key-value store. A service has three parts:
//!
//! - **Message types** for its requests, replies and errors. With the
//!   `Postcard` format, anything that implements `Serialize` and `Deserialize`
//!   can be sent.
//! - **A trait** marked `#[rpc]`, with one `async fn` per method.
//! - **A handler:** your own type that implements the trait, which answers calls
//!   on the server.
//!
//! Here is all of it, taken from the
//! [`kv-store`](https://github.com/lfn3/lateen/tree/main/examples/kv-store)
//! example. The examples after this one use these types without repeating them.
//!
//! ```rust
#![doc = include_str!("../docs/kv.rs")]
//! ```
//!
//! `#[rpc]` keeps the trait and generates four more types and a module next
//! to it:
//!
//! | Generated type | Used on | What it does |
//! | --- | --- | --- |
//! | `KvStore` (the trait itself) | server | Implement it to handle calls. |
//! | `KvStoreDispatcher<H>` | server | Routes incoming calls to your implementation `H`. |
//! | `KvStoreClient<T>` | client | Has one method per trait method, returning a `Call` to await, sent over transport `T`. |
//! | `kv_store_methods` | both | One type per method, such as `kv_store_methods::Put`, naming it in each `Call` and each `ReplyTo`. |
//! | `KvStoreRequest` | server | A call as the server reads it: one variant per method, holding its argument and the `ReplyTo` that answers it. |
//! | `KvStoreResponse` | server | The reply to a call, in the variant of the same name: the method's result or its error. |
//!
//! The client and dispatcher are all most code needs. The two enums are what
//! the dispatcher handles; on the wire, each frame carries just one value, the
//! method's argument or its result, with the method's index in the frame's
//! header.
//!
//! Handler futures must be `Send`, because the server runs them on a
//! multithreaded runtime. `MemoryKv` uses `tokio::sync::Mutex`, whose guard can
//! be held across an `.await`. A `std::sync::Mutex` works too, as long as its
//! guard is dropped before any `.await`.
//!
//! ## Calling it in memory
//!
//! `InMemoryTransport` hands each call straight to the dispatcher. Nothing is
//! bound or spawned, but requests and responses still go through the format it
//! is given, here postcard, so tests that use it exercise the same encoding as
//! production. The same code works inside a `#[tokio::test]`.
//!
#![cfg_attr(all(feature = "serde", feature = "tcp"), doc = "```rust")]
#![cfg_attr(not(all(feature = "serde", feature = "tcp")), doc = "```rust,ignore")]
//! # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/kv.rs"));
//! use lateen::{InMemoryTransport, Postcard};
//!
//! #[tokio::main]
//! async fn main() {
//!     let transport = InMemoryTransport::<Postcard>::builder()
//!         .register(KvStoreDispatcher::new(MemoryKv::default()))
//!         .build();
//!     let client = KvStoreClient::new(transport);
//!
//!     client
//!         .put(Put { key: "colour".into(), value: "teal".into() })
//!         .await
//!         .unwrap();
//!
//!     let value = client.get(Get { key: "colour".into() }).await.unwrap();
//!     assert_eq!(value, "teal");
//!     assert_eq!(client.count().await.unwrap(), 1);
//! }
//! ```
//!
//! ## Running over TCP
//!
//! On the server, register dispatchers with a `Server` and call `serve`. It
//! serves until it is dropped or shut down, or hits an accept error it can't
//! recover from. Implement `Listener` to handle accept errors differently.
//! A server uses one format, and its clients use the same one. Each side
//! checks this when a client connects: if the formats differ, or the byte
//! orders of `Flat` peers, `connect` fails with
//! `TransportError::Incompatible`, and the server closes the connection
//! without reading a request.
//!
#![cfg_attr(all(feature = "serde", feature = "tcp"), doc = "```rust,no_run")]
#![cfg_attr(not(all(feature = "serde", feature = "tcp")), doc = "```rust,ignore")]
//! # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/kv.rs"));
//! use lateen::{Postcard, Server};
//!
//! #[tokio::main]
//! async fn main() -> std::io::Result<()> {
//!     Server::<Postcard>::new()
//!         .register(KvStoreDispatcher::new(MemoryKv::default()))
//!         .serve("127.0.0.1:9000")
//!         .await
//! }
//! ```
//!
//! On the client, connect a `TcpTransport` and wrap it in the generated client.
//! The client code is the same as with `InMemoryTransport`; only the transport
//! changes.
//!
#![cfg_attr(all(feature = "serde", feature = "tcp"), doc = "```rust,no_run")]
#![cfg_attr(not(all(feature = "serde", feature = "tcp")), doc = "```rust,ignore")]
//! # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/kv.rs"));
//! use lateen::{Postcard, TcpTransport};
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let transport = TcpTransport::<Postcard>::connect("127.0.0.1:9000").await?;
//!     let client = KvStoreClient::new(transport);
//!
//!     client
//!         .put(Put { key: "colour".into(), value: "teal".into() })
//!         .await?;
//!     let value = client.get(Get { key: "colour".into() }).await?;
//!     println!("colour = {value}");
//!
//!     Ok(())
//! }
//! ```
//!
//! To pick the transport at the call site, write your code against the
//! `Transport` trait, naming the format your messages use:
//!
#![cfg_attr(all(feature = "serde", feature = "tcp"), doc = "```rust")]
#![cfg_attr(not(all(feature = "serde", feature = "tcp")), doc = "```rust,ignore")]
//! # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/kv.rs"));
//! use lateen::{Postcard, Transport};
//!
//! async fn copy_key<T: Transport<Format = Postcard>>(
//!     client: &KvStoreClient<T>,
//!     from: &str,
//!     to: &str,
//! ) -> Result<(), lateen::CallError<KvError>> {
//!     let value = client.get(Get { key: from.into() }).await?;
//!     client.put(Put { key: to.into(), value }).await
//! }
//! # #[tokio::main]
//! # async fn main() {
//! #     let client = in_memory_client();
//! #     client.put(Put { key: "a".into(), value: "1".into() }).await.unwrap();
//! #     copy_key(&client, "a", "b").await.unwrap();
//! #     assert_eq!(client.get(Get { key: "b".into() }).await.unwrap(), "1");
//! # }
//! ```
//!
//! ## Guides
//!
//! The rest of the crate is covered in guides, one page each:
//!
//! - [Shutting down](crate::guide::shutdown): stopping a server, its clients
//!   and in-process transports without leaving any caller unsure whether its
//!   call ran.
//! - [Choosing where it runs](crate::guide::runtimes): serving and calling
//!   without spawning tasks, for example on one pinned thread.
//! - [Handling errors](crate::guide::errors): what each `CallError` means, and
//!   how each side notices a connection that has gone.
//! - [Concurrent and fire-and-forget calls](crate::guide::calls): many calls
//!   over one connection, and calls that want no reply.
//! - [Several services](crate::guide::services): hosting several services on
//!   one server, and services that run only in-process.
//! - [Wrapping a transport](crate::guide::transports): logging, retries, and
//!   carrying calls over channels other than TCP.
//! - [Formats](crate::guide::formats): `Postcard`, `Flat`, `Fixed` and
//!   `Direct`, and reading arguments and replies in place, without copying.
//! - [Rules for `#[rpc]` traits](crate::guide::traits): what a service trait
//!   may contain, and which changes to it break clients.

// The crate docs above are also the body of README.md, and the guides in
// src/guide those of docs/guide/*.md. After changing them, regenerate the
// markdown with `UPDATE_README=1 cargo test --test readme`. Without
// UPDATE_README, that test fails if the two differ (see tests/readme.rs).
//
// Examples that use `Postcard` open with a pair of `cfg_attr` lines so that
// without the `serde` feature, or the `tcp` feature for those that also use
// TCP, they are ignored rather than failing to compile. The markdown shows the
// default-feature form.

#[cfg(doctest)]
mod compile_fail;
pub mod guide;

pub use lateen_core::*;
pub use lateen_macros::{Fixed, Flat, rpc};
#[cfg(feature = "serde")]
pub use lateen_serde::{Postcard, PostcardError};
#[cfg(feature = "tcp")]
pub use lateen_tcp::*;
