//! Serving and calling without spawning tasks, to decide yourself where the
//! work runs.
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
//! use std::{io, time::Duration};
//! use tokio::{net::TcpListener, runtime, task};
//!
//! fn main() -> io::Result<()> {
//!     // Pin this thread to a core here if you need to.
//!     let runtime = runtime::Builder::new_current_thread().enable_all().build()?;
//!     let shutdown = Shutdown::new();
//!     let connections = task::LocalSet::new();
//!     let accepting = connections.block_on(&runtime, async {
//!         let server = Server::<Postcard>::new()
//!             .register(KvStoreDispatcher::new(MemoryKv::default()))
//!             .shutdown(
//!                 shutdown.clone(),
//!                 InFlight::grace(|| tokio::time::sleep(Duration::from_secs(30))),
//!             );
//!         let listener = TcpListener::bind("127.0.0.1:9000").await?;
//!         loop {
//!             match listener.accept().await {
//!                 // The future borrows nothing from the server.
//!                 Ok((stream, _)) => {
//!                     task::spawn_local(server.serve_connection(stream));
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
//! ## Shutting down without spawning
//!
//! `Server::serve_connection` shuts its connection down the same way as
//! [`Server::serve`](crate::guide::shutdown), within the future it returns,
//! applying the server's `InFlight` itself. Stop
//! accepting when the `Shutdown` is triggered (await `Shutdown::triggered`),
//! then wait for the connections to close. Serve the connections still
//! waiting to be accepted too: their clients may have sent calls already, and
//! closing the listener resets them unanswered. The `clean-shutdown` example
//! runs a single-threaded server this way.
//!
//! No one `serve_connection` future knows it is the last, so none shuts the
//! server's services down. To shut them down too, as `serve` does, await
//! `server.handle().shutdown()`, which triggers the shutdown, waits for every
//! `serve_connection` future to complete, then shuts the services down (see
//! [Telling handlers](crate::guide::shutdown#telling-handlers)). Stop
//! accepting on `ServerHandle::shutdown_token` rather than the `Shutdown` the
//! server was given, so the handle stops the accepting too.
//!
//! Each `serve_connection` future counts from when it is made, but the
//! handle can't see the accept loop. Have the loop hold a guard from
//! `ServerHandle::serving` from before it starts until it has made a future
//! for each connection still waiting to be accepted. Otherwise a
//! `shutdown` awaited in between finds no connection open, and shuts the
//! services down before the queued ones are served.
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
