//! Stopping a server, its clients and in-process transports without leaving
//! any caller unsure whether its call ran.
//!
//! Give a `Server` a `Shutdown` with `shutdown`, and trigger it to shut down.
//! The server stops accepting, tells each client it is going away, and finishes
//! the calls it is running. Clients stop sending at once, failing later calls
//! with `TransportError::ShuttingDown` without sending them, so each
//! connection closes as soon as its running calls are answered. So every call
//! either runs and gets its reply, or fails with `ShuttingDown` and does not
//! run, which makes it safe to retry elsewhere. `serve` returns once every
//! connection has closed.
//!
#![cfg_attr(all(feature = "serde", feature = "tcp"), doc = "```rust,no_run")]
#![cfg_attr(not(all(feature = "serde", feature = "tcp")), doc = "```rust,ignore")]
//! # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/kv.rs"));
//! use lateen::{InFlight, Postcard, Server, Shutdown};
//! use std::time::Duration;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let shutdown = Shutdown::new();
//!     // Give the calls running 30 seconds from the trigger.
//!     let grace = InFlight::grace(|| tokio::time::sleep(Duration::from_secs(30)));
//!     let server = Server::<Postcard>::new()
//!         .register(KvStoreDispatcher::new(MemoryKv::default()))
//!         .shutdown(shutdown.clone(), grace);
//!     let serving = tokio::spawn(server.serve("127.0.0.1:9000"));
//!
//!     tokio::signal::ctrl_c().await?;
//!     shutdown.trigger();
//!     serving.await??;
//!     Ok(())
//! }
//! ```
//!
//! A client that does not hang up, for example because nothing polls its
//! driver, holds its connection open until the grace period runs out. The
//! server then drops the connection and cancels its handlers, and their
//! callers fail with `TransportError::ConnectionClosed`. With
//! `InFlight::Continue` in place of a grace, the server waits for every
//! client to hang up, and with `InFlight::Cancel` it drops every connection
//! at once, though it still tells each client it is going away first.
//!
//! A server without a `Shutdown` shuts down the same way when its `serve`
//! future is dropped, with `InFlight::Continue`.
//!
//! ## Clients and in-process transports
//!
//! A transport otherwise runs until every clone of it is dropped, and the
//! clones that live longest are often held by handlers, which can keep each
//! other's transports alive for good. Give a transport the same `Shutdown`,
//! and one trigger stops it however many clones are left, together with the
//! server and the other transports given it:
//!
//! - `TcpTransport::builder().shutdown(shutdown, in_flight)` for a TCP
//!   client;
//! - `DirectTransport::builder().shutdown(shutdown, in_flight)`;
//! - `InMemoryTransport::builder().shutdown(shutdown)`.
//!
//! Once it is triggered, a transport refuses new requests with
//! `TransportError::ShuttingDown`, without running or sending them. Then it
//! lets go of its connection, or of its handlers once the requests they are
//! running have finished, so handlers holding each other's transports no
//! longer keep them alive.
//! `in_flight`, an `InFlight`, says what happens to the requests a transport
//! is running or waiting on:
//!
//! - `InFlight::Continue` lets them finish. A TCP client's waiting calls get
//!   their replies, and `DirectTransport`'s driver runs the fire-and-forget
//!   requests it queued.
//! - `InFlight::Cancel` drops them at once. Waiting calls fail with
//!   `TransportError::ConnectionClosed`, which, unlike `ShuttingDown`, means
//!   a call may have run.
//! - `InFlight::grace(|| deadline)` lets them finish until the future it
//!   makes completes, then cancels the rest. Each transport, and each of a
//!   server's connections, makes its deadline when the trigger fires, so
//!   `|| tokio::time::sleep(d)` gives each one `d` from then.
//!
//! The modes are the server's too, so one `InFlight` can serve them all.
//!
//! Here one trigger stops a server, a client of it, and a `DirectTransport`,
//! each giving its requests 30 seconds:
//!
#![cfg_attr(all(feature = "serde", feature = "tcp"), doc = "```rust,no_run")]
#![cfg_attr(not(all(feature = "serde", feature = "tcp")), doc = "```rust,ignore")]
//! # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/kv.rs"));
//! use lateen::{DirectTransport, InFlight, Postcard, Server, Shutdown, TcpTransport};
//! use std::time::Duration;
//! use tokio::net::TcpListener;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let shutdown = Shutdown::new();
//!     let in_flight = InFlight::grace(|| tokio::time::sleep(Duration::from_secs(30)));
//!
//!     let server = Server::<Postcard>::new()
//!         .register(KvStoreDispatcher::new(MemoryKv::default()))
//!         .shutdown(shutdown.clone(), in_flight.clone());
//!     let listener = TcpListener::bind("127.0.0.1:9000").await?;
//!     let serving = tokio::spawn(server.serve_listener(listener));
//!
//!     let remote = KvStoreClient::new(
//!         TcpTransport::<Postcard>::builder()
//!             .shutdown(shutdown.clone(), in_flight.clone())
//!             .connect("127.0.0.1:9000")
//!             .await?,
//!     );
//!     let (direct, driver) = DirectTransport::builder()
//!         .register(KvStoreDispatcher::new(MemoryKv::default()))
//!         .shutdown(shutdown.clone(), in_flight)
//!         .build();
//!     let driving = tokio::spawn(driver);
//!     let local = KvStoreClient::new(direct);
//!     // Hand `remote` and `local` to the rest of the program.
//! #   let _ = (remote, local);
//!
//!     tokio::signal::ctrl_c().await?;
//!     shutdown.trigger();
//!     serving.await??;
//!     driving.await?;
//!     Ok(())
//! }
//! ```
//!
//! On `DirectTransport` and `InMemoryTransport` a call's handler runs on its
//! caller's task, so a call already running when the trigger fires is left
//! to its caller: it stops when that task does, as most tasks do on
//! shutdown. `InFlight` covers only what runs on the driver, and
//! `InMemoryTransport`, having none, takes no mode. To stop those calls on
//! the trigger too, wrap the transport in `transport.cancel_on(shutdown)`,
//! which fails them with `ConnectionClosed`.
//!
//! A server that serves its connections itself, with `Server::serve_connection`,
//! shuts down as in
//! [Shutting down without spawning](crate::guide::runtimes#shutting-down-without-spawning).
