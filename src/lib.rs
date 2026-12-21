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
//! ## Contents
//!
//! - [Setup](#setup)
//! - [Defining a service](#defining-a-service)
//! - [Calling it in memory](#calling-it-in-memory)
//! - [Running over TCP](#running-over-tcp)
//! - [Shutting down](#shutting-down)
//! - [Choosing where it runs](#choosing-where-it-runs)
//! - [Handling errors](#handling-errors)
//! - [Making concurrent calls](#making-concurrent-calls)
//! - [Fire-and-forget calls](#fire-and-forget-calls)
//! - [Several services on one server](#several-services-on-one-server)
//! - [Wrapping a transport](#wrapping-a-transport)
//! - [Formats](#formats)
//! - [Reading replies in place](#reading-replies-in-place)
//! - [Local services](#local-services)
//! - [Rules for `#[rpc]` traits](#rules-for-rpc-traits)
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
//! A service's calls are a request enum with one variant per method, and its
//! replies a matching response enum. `#[rpc]` generates both, with a client
//! and dispatcher around them. To write them by hand instead, see the
//! `ServiceRequest` docs.
//!
//! For complete programs to copy from, see the
//! [`examples`](https://github.com/lfn3/lateen/tree/main/examples)
//! directory. Each example is a crate with its own `Cargo.toml`, listing only
//! the dependencies above:
//!
//! - [`kv-store`](https://github.com/lfn3/lateen/tree/main/examples/kv-store):
//!   the key-value store from this guide, served and called over TCP.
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
//! `#[rpc]` keeps the trait and generates four more types next to it:
//!
//! | Generated type | Used on | What it does |
//! | --- | --- | --- |
//! | `KvStore` (the trait itself) | server | Implement it to handle calls. |
//! | `KvStoreDispatcher<H>` | server | Routes incoming calls to your implementation `H`. |
//! | `KvStoreClient<T>` | client | Has one method per trait method, returning a `Call` to await, sent over transport `T`. |
//! | `KvStoreRequest` | both | A call: one variant per method, such as `Put(Put)` or `Count`. |
//! | `KvStoreResponse` | both | The reply to a call, in the variant of the same name. |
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
//! `Calls` trait, naming the service it calls:
//!
#![cfg_attr(all(feature = "serde", feature = "tcp"), doc = "```rust")]
#![cfg_attr(not(all(feature = "serde", feature = "tcp")), doc = "```rust,ignore")]
//! # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/kv.rs"));
//! use lateen::Calls;
//!
//! async fn copy_key<T: Calls<KvStoreRequest>>(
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
//! ## Shutting down
//!
//! Give a `Server` a `Shutdown` with `shutdown`, and trigger it to shut down
//! without leaving any caller unsure whether its call ran. The
//! server stops accepting, tells each client it is going away, and finishes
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
//! ### Clients and in-process transports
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
//! ## Choosing where it runs
//!
//! `Server::serve` and `TcpTransport::connect` spawn tasks onto the current
//! tokio runtime: the server spawns one per connection and one per request,
//! and the client one per connection to send requests and read replies. To
//! decide yourself where that work runs, for example to keep a server on one
//! thread pinned to a core, use the versions that spawn nothing:
//!
//! - `Server::serve_connection` serves one connection. Every request on it is
//!   handled within the future it returns.
//! - `TcpTransport::from_stream` returns the transport together with a driver
//!   future. Calls only make progress while the driver is being polled.
//!
//! This server runs on a single thread, with one local task per connection:
//!
#![cfg_attr(all(feature = "serde", feature = "tcp"), doc = "```rust,no_run")]
#![cfg_attr(not(all(feature = "serde", feature = "tcp")), doc = "```rust,ignore")]
//! # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/kv.rs"));
//! use lateen::{InFlight, Postcard, Server, Shutdown};
//! use std::{io, rc::Rc, time::Duration};
//! use tokio::{net::TcpListener, runtime, task};
//!
//! fn main() -> io::Result<()> {
//!     // Pin this thread to a core here if you need to.
//!     let runtime = runtime::Builder::new_current_thread().enable_all().build()?;
//!     let shutdown = Shutdown::new();
//!     let connections = task::LocalSet::new();
//!     let accepting = connections.block_on(&runtime, async {
//!         let server = Rc::new(
//!             Server::<Postcard>::new()
//!                 .register(KvStoreDispatcher::new(MemoryKv::default()))
//!                 .shutdown(
//!                     shutdown.clone(),
//!                     InFlight::grace(|| tokio::time::sleep(Duration::from_secs(30))),
//!                 ),
//!         );
//!         let listener = TcpListener::bind("127.0.0.1:9000").await?;
//!         loop {
//!             match listener.accept().await {
//!                 Ok((stream, _)) => {
//!                     let server = Rc::clone(&server);
//!                     task::spawn_local(async move { server.serve_connection(stream).await });
//!                 }
//!                 // Only that connection failed.
//!                 Err(e) if matches!(
//!                     e.kind(),
//!                     io::ErrorKind::ConnectionAborted
//!                         | io::ErrorKind::ConnectionReset
//!                         | io::ErrorKind::Interrupted
//!                 ) => {}
//!                 Err(e) => return Err(e),
//!             }
//!         }
//!     });
//!     // Accepting failed: shut the open connections down gracefully.
//!     shutdown.trigger();
//!     runtime.block_on(connections);
//!     accepting
//! }
//! ```
//!
//! On the client, poll the driver alongside the calls, or spawn it wherever
//! suits you:
//!
#![cfg_attr(all(feature = "serde", feature = "tcp"), doc = "```rust,no_run")]
#![cfg_attr(not(all(feature = "serde", feature = "tcp")), doc = "```rust,ignore")]
//! # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/kv.rs"));
//! use lateen::{Postcard, TcpTransport};
//! use tokio::net::TcpStream;
//!
//! async fn count(addr: &str) -> Result<usize, Box<dyn std::error::Error>> {
//!     let stream = TcpStream::connect(addr).await?;
//!     let (transport, driver) = TcpTransport::<Postcard>::from_stream(stream);
//!     let client = KvStoreClient::new(transport);
//!     let calls = async move {
//!         let count = client.count().await;
//!         // The last client is gone, so the driver closes the connection.
//!         drop(client);
//!         count
//!     };
//!     let (count, ()) = tokio::join!(calls, driver);
//!     Ok(count?)
//! }
//! # fn main() {}
//! ```
//!
//! ### Shutting down without spawning
//!
//! `Server::serve_connection` shuts its connection down the same way, within
//! the future it returns, applying the server's `InFlight` itself. Stop
//! accepting when the `Shutdown` is triggered (await `Shutdown::triggered`),
//! then wait for the connections to close. Serve the connections still
//! waiting to be accepted too: their clients may have sent calls already, and
//! closing the listener resets them unanswered. The `clean-shutdown` example
//! runs a single-threaded server this way.
//!
//! A client can also close its connection without losing work: let its calls
//! finish, drop every clone of its client and transport, then await the
//! driver. The driver sends what is queued, closes its side, and completes
//! once the server has answered every request it received and closed the
//! connection.
//!
//! Dropping anything out of turn fails the calls waiting on it with
//! `TransportError::ConnectionClosed`:
//!
//! - Dropping the client's driver closes the connection, but the server still
//!   runs the requests it received: the error does not mean the call did not
//!   run.
//! - Dropping a `serve_connection` future cancels the handlers it is running.
//! - Dropping a call's future only stops the caller waiting. The request has
//!   been sent, and the server still runs it.
//! - Dropping `Server::serve` stops new connections. Without a `Shutdown`,
//!   it also shuts the ones it accepted down gracefully; with one, they keep
//!   being served until it is triggered.
//!
//! ## Handling errors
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
//!     T: lateen::Calls<ClockRequest>,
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
//! async fn show<T: lateen::Calls<KvStoreRequest>>(client: &KvStoreClient<T>, key: &str) {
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
//!
//! ## Making concurrent calls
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
//! async fn fill<T: lateen::Calls<KvStoreRequest>>(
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
//!     T: lateen::Calls<AuditRequest>,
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
//! must have left, call the transport's `Flush::flush`, which waits until everything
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
//! [Local services](#local-services)).
//!
//! A `Call` is awaited through `IntoFuture`, so a function that takes
//! `impl Future` needs `.into_future()` on it first. `tokio::join!` and
//! `tokio::time::timeout` take it as it is.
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
//! ## Wrapping a transport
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
//!
//! ## Formats
//!
//! A transport is given its format when it is made, as in
//! `TcpTransport::<Postcard>`, and a server likewise, as in
//! `Server::<Postcard>`. Nothing about a format appears on a service or its
//! messages: the same trait runs over any transport whose format carries its
//! types, and the compiler checks that it does when you call a method.
//!
//! | Format | Carries | Feature |
//! | --- | --- | --- |
//! | `Postcard` | any type that implements serde's `Serialize` and `Deserialize` | `serde` (default) |
//! | `Flat` | types that `#[derive(lateen::Flat)]` or `#[derive(lateen::Fixed)]`, numbers, strings, lists, `Option`s and tuples | always |
//! | `Fixed` | types that `#[derive(lateen::Fixed)]`, numbers, `bool`, `char`, and arrays of them | always |
//! | `Direct` | any `Send + 'static` type, moved rather than encoded; in-process only | always |
//!
//! A type is carried by format `F` if it implements `Carry<F>`, or
//! `CarryFrom<'a, F>` if it borrows from the message for `'a`; both follow
//! from the format implementing `Encodes<'a, T>`. Code generic over the
//! transport names the service it calls, as in `T: Calls<KvStoreRequest>`, and
//! leaves the format to the transport.
//!
//! `Flat` writes each message as one block of bytes: its fixed-size fields,
//! then its strings and lists. `Fixed` carries only messages with no
//! variable-size data, whose bytes are just their fields; use it to require
//! that every message is fixed-size. A fixed-size message is flat too, so a
//! service whose messages are all fixed-size runs with either, and a `Fixed`
//! client can call a `Flat` server. Both are in the machine's byte order and
//! alignment, and peers check only the byte order: use them between peers
//! built for the same target architecture.
//!
//! An argument can borrow from the frame it arrives in, so the handler reads
//! it where it lies rather than from a copy. Here `customer` points into the
//! frame, as do the ticks, which the handler can hold across `.await`. Owned
//! fields (`String`, `Vec<Tick>`) work too, and a client can build the
//! argument from values it only borrows.
//!
//! ```rust
//! use lateen::{Flat, InMemoryTransport};
//! use zerocopy::{Immutable, IntoBytes, KnownLayout, TryFromBytes};
//!
//! #[derive(TryFromBytes, IntoBytes, Immutable, KnownLayout, lateen::Fixed, Clone, Copy)]
//! #[repr(C)]
//! pub struct Tick {
//!     pub instrument: u32,
//!     pub qty: u32,
//!     pub price: i64,
//! }
//!
//! #[derive(lateen::Flat)]
//! pub struct Order<'a> {
//!     pub customer: &'a str,
//!     pub ticks: &'a [Tick],
//! }
//!
//! #[lateen::rpc]
//! pub trait Orders {
//!     async fn place(&self, order: Order<'_>) -> u64;
//! }
//!
//! struct Count;
//!
//! impl Orders for Count {
//!     async fn place(&self, order: Order<'_>) -> u64 {
//!         tokio::task::yield_now().await;
//!         order.ticks.iter().map(|tick| u64::from(tick.qty)).sum()
//!     }
//! }
//!
//! #[tokio::main]
//! async fn main() {
//!     let transport = InMemoryTransport::<Flat>::builder()
//!         .register(OrdersDispatcher::new(Count))
//!         .build();
//!     let client = OrdersClient::new(transport);
//!
//!     let tick = Tick { instrument: 1, qty: 3, price: 100 };
//!     let order = Order { customer: "ferris", ticks: &[tick, tick] };
//!     assert_eq!(client.place(order).await.unwrap(), 6);
//! }
//! ```
//!
//! A `Fixed` type also derives the four
//! [zerocopy](https://docs.rs/zerocopy) traits above, which check that it can
//! be read from any bytes safely, so depend on `zerocopy` with its `derive`
//! feature. They need `#[repr(C)]` on a struct, and a primitive representation
//! such as `#[repr(u8)]` on an enum, and refuse a type with padding: add
//! explicit padding fields where the compiler would put it. The `flat` module
//! describes the layout. `Fixed` reads copies; to borrow a fixed-size value in
//! place, as `&'a Tick`, use `Flat`. `Postcard` borrows what serde borrows,
//! such as a `&'a str` field.
//!
//! `Direct` moves values, so it can't carry an argument or a result that
//! borrows: a service with one runs only over formats that encode.
//!
//! ## Reading replies in place
//!
//! A result can borrow too: on the server from the handler or its argument,
//! and on the client from the reply it arrives in. Awaiting a call copies its
//! result out, so a borrowed result is read in place instead:
//! `in_place().await` returns a `Received`, which holds the reply and lends
//! the result from `get` for as long as it lives. A `Received` can be held
//! across `.await` and sent to another task. Here the client reads the
//! customer and the item names from the reply, and the handler sends a view
//! of its own data.
//!
//! ```rust
//! use lateen::{Flat, InMemoryTransport};
//!
//! #[derive(lateen::Flat)]
//! pub struct Order<'a> {
//!     pub id: u64,
//!     pub customer: &'a str,
//!     pub items: &'a [&'a str],
//! }
//!
//! #[lateen::rpc]
//! pub trait Orders {
//!     async fn latest(&self) -> Order<'_>;
//!     async fn count(&self) -> u64;
//! }
//!
//! struct Book {
//!     customer: String,
//!     items: Vec<&'static str>,
//! }
//!
//! impl Orders for Book {
//!     async fn latest(&self) -> Order<'_> {
//!         Order { id: 7, customer: &self.customer, items: &self.items }
//!     }
//!
//!     async fn count(&self) -> u64 {
//!         1
//!     }
//! }
//!
//! #[tokio::main]
//! async fn main() {
//!     let book = Book { customer: "ferris".into(), items: vec!["apple", "pear"] };
//!     let transport = InMemoryTransport::<Flat>::builder()
//!         .register(OrdersDispatcher::new(book))
//!         .build();
//!     let client = OrdersClient::new(transport);
//!
//!     let latest = client.latest().in_place().await.unwrap();
//!     tokio::task::yield_now().await;
//!     let order = latest.get();
//!     assert_eq!((order.id, order.customer), (7, "ferris"));
//!     assert_eq!(order.items, ["apple", "pear"]);
//!
//!     assert_eq!(client.count().await.unwrap(), 1);
//! }
//! ```
//!
//! A `Result<Order<'_>, E>` reads the same way, with `in_place` returning the
//! error; the error itself is owned. Any call can be read in place: the
//! `Received` holds whatever reply the transport returned, anything that
//! implements `ReadReply`. Over `DirectTransport` that is the moved result,
//! and a sender that returns its response as a value returns an `Owned`.
//! `Flat` lends strings and lists of fixed-size items from the reply; a list
//! whose items borrow, such as `&[&str]`, or a reply whose bytes arrive
//! misaligned, is read into memory the `Received` owns. `Postcard` lends what
//! serde borrows.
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
//!
//! ## Rules for `#[rpc]` traits
//!
//! - Every method takes `&self` and at most one more argument. To send several
//!   values, wrap them in a struct or a tuple.
//! - Every method returns `Result<T, E>` if it can fail, or anything else if it
//!   cannot: `T`, `()`, nothing, `Result<T, !>` or `Result<T, Infallible>`.
//!   `#[rpc]` reads the return type as written, so spell out both arguments of
//!   `Result` (an alias such as `io::Result<T>` is rejected) and write the error
//!   as `!` or `Infallible` for a method that cannot fail.
//! - A method can be `async fn` or a plain `fn`. A plain `fn` suits handlers
//!   that never wait: the server calls it directly, on the task handling the
//!   request, so it should not block. The client method returns a `Call`
//!   either way.
//! - The argument, `T` and `E` must all be carried by the transport's format:
//!   for `Postcard`, implement `Serialize` and `Deserialize`. Those of an
//!   `#[rpc(local)]` service can be any `Send + 'static` type.
//! - The argument may borrow, as `Order<'_>`, `&str` or `Order<'a>` with `'a`
//!   declared on the method do. Write a borrowed type's lifetime, even as
//!   `'_`: `#[rpc]` can't see one left out. `T` may borrow the same way, and
//!   is then read with `in_place` rather than awaited. `E` is owned, and so is
//!   every argument and result of an `#[rpc(local)]` service.
//! - The code `#[rpc]` generates uses the never type `!`, so it needs Rust 1.100
//!   or later.
//! - Implementations must be `Send + Sync + 'static`, and their futures `Send`.
//! - The trait name is the service name on the wire, and renaming it is a
//!   breaking change. Methods are sent by their index, their position in the
//!   trait, not their name: renaming one is safe, as is adding one at the end,
//!   but reordering methods or inserting one before others breaks clients built
//!   against the old order.
//! - Each method's variant is its name in UpperCamelCase, so `#[rpc]` rejects
//!   two methods that would share one, such as `get_all` and `getAll`.

// The crate docs above are also the body of README.md. After changing them,
// regenerate the README with `UPDATE_README=1 cargo test --test readme`.
// Without UPDATE_README, that test fails if the two differ (see tests/readme.rs).
//
// Examples that use `Postcard` open with a pair of `cfg_attr` lines so that
// without the `serde` feature, or the `tcp` feature for those that also use
// TCP, they are ignored rather than failing to compile. The README shows the
// default-feature form.

#[cfg(doctest)]
mod compile_fail;

pub use lateen_core::*;
pub use lateen_macros::{Fixed, Flat, rpc};
#[cfg(feature = "serde")]
pub use lateen_serde::{Postcard, PostcardError};
#[cfg(feature = "tcp")]
pub use lateen_tcp::*;
