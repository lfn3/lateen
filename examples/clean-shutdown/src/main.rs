//! Shutting a single-threaded server down gracefully.
//!
//! The server is built from `Server::serve_connection`, which spawns nothing,
//! so this program decides where each connection runs. `Server::serve` does
//! the same on a multithreaded runtime in one call. When its `Shutdown` is
//! triggered, the server:
//!
//! 1. Stops accepting connections (this program's accept loop does that).
//! 2. Tells every connection to shut down. Each finishes the calls it is
//!    running and runs no new ones: a client fails later calls with
//!    `TransportError::ShuttingDown` without sending them, and hangs up once
//!    its calls are answered.
//! 3. Drops any connection still open after the grace period. That cancels
//!    its handlers, and their callers get `ConnectionClosed`.
//!
//! Three clients show the outcomes: one call finishes during shutdown, one
//! made after it is refused, and one runs past the grace period.
//! `tests/graceful_shutdown_test.rs` in the repository checks each of these.
//!
//! Run it with `cargo run -p example-clean-shutdown`.

use rpc::{CallError, Server, Shutdown, TcpTransport, TransportError};
use std::{
    io,
    net::SocketAddr,
    pin::pin,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    task::{self, JoinSet, LocalSet},
    time,
};

#[rpc::rpc]
pub trait Worker {
    /// Takes `ms` milliseconds, then returns how many calls have finished.
    async fn work(&self, ms: u64) -> u32;
}

#[derive(Clone, Default)]
pub struct Sleeper {
    started: Arc<AtomicU32>,
    finished: Arc<AtomicU32>,
}

impl Worker for Sleeper {
    async fn work(&self, ms: u64) -> u32 {
        self.started.fetch_add(1, SeqCst);
        time::sleep(Duration::from_millis(ms)).await;
        self.finished.fetch_add(1, SeqCst) + 1
    }
}

/// Serves connections until `shutdown` is triggered, then waits for them to
/// close. Each closes by itself within the server's grace period.
async fn serve(server: Server, listener: TcpListener, shutdown: Shutdown) {
    let server = Rc::new(server);
    let mut connections = JoinSet::new();
    let mut triggered = pin!(shutdown.triggered());
    loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    let server = Rc::clone(&server);
                    connections.spawn_local(async move { server.serve_connection(stream).await });
                }
                // Only that connection failed.
                Err(e) if e.kind() == io::ErrorKind::ConnectionAborted => {}
                // Likely to persist, such as running out of file descriptors,
                // so wait rather than spin. Returning would drop every
                // connection without a grace period.
                Err(_) => time::sleep(Duration::from_millis(100)).await,
            },
            // Clear away connections whose clients have hung up.
            Some(_) = connections.join_next() => {}
            () = &mut triggered => break,
        }
    }

    drop(listener);
    println!("server: shutting down");
    while connections.join_next().await.is_some() {}
    println!("server: shut down");
}

async fn connect(addr: SocketAddr) -> io::Result<WorkerClient<TcpTransport>> {
    let (transport, driver) = TcpTransport::from_stream(TcpStream::connect(addr).await?);
    task::spawn_local(driver);
    Ok(WorkerClient::new(transport))
}

pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    // Everything runs on this thread. `serve_connection` borrows the
    // server, which `spawn_local` lets an `Rc` share between connections.
    LocalSet::new()
        .run_until(async {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?;
            let shutdown = Shutdown::new();
            let sleeper = Sleeper::default();
            let server = Server::new()
                .register(WorkerDispatcher::new(sleeper.clone()))
                .with_graceful_shutdown(&shutdown)
                .grace_period(Duration::from_millis(200));
            let server = task::spawn_local(serve(server, listener, shutdown.clone()));

            let busy = connect(addr).await?;
            let idle = connect(addr).await?;
            let slow = connect(addr).await?;
            let busy = task::spawn_local(async move { busy.work(50).await });
            let slow = task::spawn_local(async move { slow.work(60_000).await });
            while sleeper.started.load(SeqCst) < 2 {
                time::sleep(Duration::from_millis(1)).await;
            }

            shutdown.trigger();

            println!("busy client: call answered ({})", busy.await??);
            match idle.work(10).await {
                Err(CallError::Transport(TransportError::ShuttingDown)) => {
                    println!("idle client: call refused with ShuttingDown, and not run");
                }
                other => return Err(format!("expected ShuttingDown, got {other:?}").into()),
            }
            server.await?;
            match slow.await? {
                Err(CallError::Transport(TransportError::ConnectionClosed)) => {
                    println!("slow client: call cut off with ConnectionClosed");
                }
                other => return Err(format!("expected ConnectionClosed, got {other:?}").into()),
            }
            Ok(())
        })
        .await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    run().await
}

#[cfg(test)]
mod tests {
    // `cargo test --workspace` runs every example this way, so CI catches an
    // example that no longer works.
    #[tokio::test]
    async fn example_runs() {
        super::run().await.unwrap();
    }
}
