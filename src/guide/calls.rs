//! Many calls at once over one connection, and calls sent without waiting for
//! a reply.
//!
//! ## Concurrent calls
//!
//! Clients are cheap to clone, and clones share their transport. Over TCP that
//! means one connection: each call is tagged with an ID, so many calls can be in
//! flight at once and replies can come back in any order. The server handles a
//! connection's requests concurrently, so a slow call does not hold up the
//! others; `Server::serve` also gives each request its own task.
//!
#![cfg_attr(all(feature = "serde", feature = "tcp"), doc = "```rust")]
#![cfg_attr(not(all(feature = "serde", feature = "tcp")), doc = "```rust,ignore")]
//! # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/kv.rs"));
//! use tokio::task::JoinSet;
//!
//! async fn fill<T: lateen::Transport<Format = lateen::Postcard>>(
//!     client: &KvStoreClient<T>,
//! ) -> Result<(), Box<dyn std::error::Error>> {
//!     let mut tasks = JoinSet::new();
//!     for i in 0..100 {
//!         let client = client.clone();
//!         tasks.spawn(async move {
//!             client
//!                 .put(Put { key: format!("key-{i}"), value: i.to_string() })
//!                 .await
//!         });
//!     }
//!     while let Some(result) = tasks.join_next().await {
//!         result??;
//!     }
//!     Ok(())
//! }
//! # #[tokio::main]
//! # async fn main() {
//! #     let client = in_memory_client();
//! #     fill(&client).await.unwrap();
//! #     assert_eq!(client.count().await.unwrap(), 100);
//! # }
//! ```
//!
//! ## Fire-and-forget calls
//!
//! A client method returns an `lateen::Call`. Awaiting it calls the method and
//! waits for the reply. To send it without waiting, call `fire_and_forget` on
//! it instead: the client returns once the request is sent, and the server
//! runs the handler but sends nothing back. This suits notifications and
//! logging, where the caller has nothing to wait for. The caller decides,
//! so any method can be sent either way.
//!
#![cfg_attr(feature = "serde", doc = "```rust")]
#![cfg_attr(not(feature = "serde"), doc = "```rust,ignore")]
//! #[lateen::rpc]
//! pub trait Audit {
//!     async fn record(&self, line: String);
//! }
//!
//! async fn login<T>(audit: &AuditClient<T>) -> Result<(), lateen::TransportError>
//! where
//!     T: lateen::Transport<Format = lateen::Postcard>,
//! {
//!     audit.record("alice logged in".into()).fire_and_forget().await
//! }
//! # struct Stdout;
//! # impl Audit for Stdout {
//! #     async fn record(&self, line: String) { println!("{line}"); }
//! # }
//! # #[tokio::main]
//! # async fn main() {
//! #     let transport = lateen::InMemoryTransport::<lateen::Postcard>::builder()
//! #         .register(AuditDispatcher::new(Stdout))
//! #         .build();
//! #     login(&AuditClient::new(transport)).await.unwrap();
//! # }
//! ```
//!
//! `fire_and_forget` returns `Result<(), TransportError>`, and `Ok` means the
//! request was queued to be sent, not that it ran. Requests queued together
//! are written together, and sending waits while the queue is full (see
//! `TcpTransport::builder` to size it). Before exiting, or wherever a request
//! must have left, call `Transport::flush`, which waits until everything
//! queued has been written. Its errors are all local: the argument
//! could not be encoded, or the connection is closed or its server shutting
//! down. The server drops a fire-and-forget request it cannot route or whose
//! argument does not decode, and no one hears what the handler returns, or if
//! it panics. One the server reads after it starts shutting down still runs.
//!
//! The server starts handling a connection's requests to each service, with
//! or without a reply, in the order they were sent. The generated dispatcher
//! then runs them concurrently, so two fire-and-forget calls from one client
//! may run in either order, and so may one and the call after it. A hand-written
//! `ServiceDispatcher` that queues requests for a single worker while
//! admitting them keeps them in order (see `ServiceDispatcher::dispatch`).
//! `InMemoryTransport` runs the handler before `fire_and_forget` returns;
//! `DirectTransport` returns once the service has admitted the request (see
//! [Local services](crate::guide::services#local-services)).
//!
//! A `Call` is awaited through `IntoFuture`, so a function that takes
//! `impl Future` needs `.into_future()` on it first. `tokio::join!` and
//! `tokio::time::timeout` take it as it is.
