//! Several services on one server or transport, and services that run only
//! in-process.
//!
//! ## Several services on one server
//!
//! A server can host any number of services, and one client connection can talk
//! to all of them. Calls are routed by service name, which is the trait's name.
//!
//! ```rust
//! #[lateen::rpc]
//! pub trait Health {
//!     async fn status(&self) -> Result<String, String>;
//! }
//!
//! pub struct AlwaysOk;
//!
//! impl Health for AlwaysOk {
//!     async fn status(&self) -> Result<String, String> {
//!         Ok("ok".into())
//!     }
//! }
//! ```
//!
#![cfg_attr(all(feature = "serde", feature = "tcp"), doc = "```rust")]
#![cfg_attr(not(all(feature = "serde", feature = "tcp")), doc = "```rust,ignore")]
//! # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/kv.rs"));
//! # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/health.rs"));
//! use lateen::{Postcard, Server, TcpTransport};
//!
//! async fn serve() -> std::io::Result<()> {
//!     Server::<Postcard>::new()
//!         .register(KvStoreDispatcher::new(MemoryKv::default()))
//!         .register(HealthDispatcher::new(AlwaysOk))
//!         .serve("127.0.0.1:9000")
//!         .await
//! }
//!
//! type Tcp = TcpTransport<Postcard>;
//!
//! async fn connect() -> Result<(KvStoreClient<Tcp>, HealthClient<Tcp>), lateen::TransportError> {
//!     let transport = Tcp::connect("127.0.0.1:9000").await?;
//!     // Both clients share the one connection.
//!     Ok((KvStoreClient::new(transport.clone()), HealthClient::new(transport)))
//! }
//! # fn main() {}
//! ```
//!
//! `InMemoryTransport::<Postcard>::builder()` takes several `register` calls in
//! the same way.
//!
//! One handler can implement several services. Share it between their
//! dispatchers with `from_arc`:
//!
#![cfg_attr(feature = "serde", doc = "```rust")]
#![cfg_attr(not(feature = "serde"), doc = "```rust,ignore")]
//! use lateen::{InMemoryTransport, Postcard};
//! use std::sync::{
//!     Arc,
//!     atomic::{AtomicU64, Ordering},
//! };
//!
//! #[lateen::rpc]
//! pub trait Orders {
//!     async fn place(&self, item: String);
//! }
//!
//! #[lateen::rpc]
//! pub trait Stats {
//!     async fn placed(&self) -> u64;
//! }
//!
//! #[derive(Default)]
//! struct Shop {
//!     placed: AtomicU64,
//! }
//!
//! impl Orders for Shop {
//!     async fn place(&self, _item: String) {
//!         self.placed.fetch_add(1, Ordering::Relaxed);
//!     }
//! }
//!
//! impl Stats for Shop {
//!     async fn placed(&self) -> u64 {
//!         self.placed.load(Ordering::Relaxed)
//!     }
//! }
//!
//! #[tokio::main]
//! async fn main() {
//!     let shop = Arc::new(Shop::default());
//!     let transport = InMemoryTransport::<Postcard>::builder()
//!         .register(OrdersDispatcher::from_arc(Arc::clone(&shop)))
//!         .register(StatsDispatcher::from_arc(shop))
//!         .build();
//!
//!     OrdersClient::new(transport.clone()).place("tea".into()).await.unwrap();
//!     assert_eq!(StatsClient::new(transport).placed().await.unwrap(), 1);
//! }
//! ```
//!
//! ## Local services
//!
//! `#[rpc(local)]` makes a service that runs only in-process. Its messages can
//! be any `Send + 'static` type, such as a channel or an `Arc`, since they are
//! never encoded. Its client needs a transport whose format is `Direct`, such
//! as `DirectTransport`; using it with a transport that leaves the process is
//! a compile error.
//!
//! ```rust
//! use lateen::DirectTransport;
//! use std::sync::Arc;
//! use tokio::sync::oneshot;
//!
//! #[lateen::rpc(local)]
//! pub trait Jobs {
//!     /// Runs `job` later, and sends `done` when it has.
//!     async fn submit(&self, job: (Arc<str>, oneshot::Sender<()>));
//! }
//!
//! struct RunAtOnce;
//!
//! impl Jobs for RunAtOnce {
//!     async fn submit(&self, (name, done): (Arc<str>, oneshot::Sender<()>)) {
//!         println!("running {name}");
//!         let _ = done.send(());
//!     }
//! }
//!
//! #[tokio::main]
//! async fn main() {
//!     let (transport, driver) = DirectTransport::builder()
//!         .register(JobsDispatcher::new(RunAtOnce))
//!         .build();
//!     tokio::spawn(driver);
//!     let client = JobsClient::new(transport);
//!
//!     let (done, finished) = oneshot::channel();
//!     client.submit(("backup".into(), done)).await.unwrap();
//!     finished.await.unwrap();
//! }
//! ```
//!
//! A portable service runs over `DirectTransport` too, without encoding its
//! messages.
//!
//! `DirectTransport` admits a service's requests one at a time, in the order
//! they were sent, as a server does for one connection. A fire-and-forget
//! request returns once admitted, and its handler runs on the transport's
//! driver, which `build` returns for you to spawn or poll, so a handler can
//! send to its own service, or to one that sends back to it, without waiting
//! for itself. A call runs its handler on the caller's task.
//! `InMemoryTransport::<Direct>` also carries local services and admits the
//! same way, but runs a fire-and-forget request's handler before returning.
