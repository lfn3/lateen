//! Shutting a single-threaded server down gracefully.
//!
//! The server is built from `Server::serve_connection_until`, which spawns
//! nothing, so this program decides where each connection runs and when it
//! stops. `Server::serve_until` does the same on a multithreaded runtime in
//! one call. On shutdown the server:
//!
//! 1. Stops accepting connections.
//! 2. Tells every connection to shut down. Each finishes the calls it is
//!    running and runs no new ones: a client fails later calls with
//!    `TransportError::ShuttingDown` without sending them, and hangs up once
//!    its calls are answered.
//! 3. Waits for the connections to close, for at most a grace period, then
//!    drops those still open. That cancels their handlers, and their callers
//!    get `ConnectionClosed`.
//!
//! Three clients show the outcomes: one call finishes during shutdown, one
//! made after it is refused, and one runs past the grace period.
//! `tests/graceful_shutdown_test.rs` in the repository checks each of these.
//!
//! Run it with `cargo run -p example-clean-shutdown`.

use rpc::{CallError, Server, TcpTransport, TransportError};
use std::{
    io,
    net::SocketAddr,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{oneshot, watch},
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

/// Serves connections until `stop` fires or accepting fails, then shuts down
/// as described above.
async fn serve(
    server: Server,
    listener: TcpListener,
    mut stop: oneshot::Receiver<()>,
    grace: Duration,
) -> io::Result<()> {
    let server = Rc::new(server);
    let (shut_down, shutting_down) = watch::channel(false);
    let mut connections = JoinSet::new();
    let result = loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    let server = Rc::clone(&server);
                    let mut shutting_down = shutting_down.clone();
                    let shutdown = async move {
                        let _ = shutting_down.wait_for(|&yes| yes).await;
                    };
                    connections.spawn_local(async move {
                        server.serve_connection_until(stream, shutdown).await;
                    });
                }
                // Only that connection failed.
                Err(e) if e.kind() == io::ErrorKind::ConnectionAborted => {}
                // Shut down rather than return at once, which would drop
                // every connection without a grace period.
                Err(e) => break Err(e),
            },
            // Clear away connections whose clients have hung up.
            Some(_) = connections.join_next() => {}
            _ = &mut stop => break Ok(()),
        }
    };

    drop(listener);
    shut_down.send_replace(true);
    println!("server: shutting down");

    let closed = time::timeout(grace, async {
        while connections.join_next().await.is_some() {}
    });
    if closed.await.is_err() {
        println!(
            "server: {} connection(s) still open after {grace:?}, dropping them",
            connections.len()
        );
        connections.shutdown().await;
    }
    println!("server: shut down");
    result
}

async fn connect(addr: SocketAddr) -> io::Result<WorkerClient<TcpTransport>> {
    let (transport, driver) = TcpTransport::from_stream(TcpStream::connect(addr).await?);
    task::spawn_local(driver);
    Ok(WorkerClient::new(transport))
}

pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    // Everything runs on this thread. `serve_connection_until` borrows the
    // server, which `spawn_local` lets an `Rc` share between connections.
    LocalSet::new()
        .run_until(async {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?;
            let (stop, stopped) = oneshot::channel();
            let sleeper = Sleeper::default();
            let server = Server::new().register(WorkerDispatcher::new(sleeper.clone()));
            let grace = Duration::from_millis(200);
            let server = task::spawn_local(serve(server, listener, stopped, grace));

            let busy = connect(addr).await?;
            let idle = connect(addr).await?;
            let slow = connect(addr).await?;
            let busy = task::spawn_local(async move { busy.work(50).await });
            let slow = task::spawn_local(async move { slow.work(60_000).await });
            while sleeper.started.load(SeqCst) < 2 {
                time::sleep(Duration::from_millis(1)).await;
            }

            let _ = stop.send(());

            println!("busy client: call answered ({})", busy.await??);
            match idle.work(10).await {
                Err(CallError::Transport(TransportError::ShuttingDown)) => {
                    println!("idle client: call refused with ShuttingDown, and not run");
                }
                other => return Err(format!("expected ShuttingDown, got {other:?}").into()),
            }
            server.await??;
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
