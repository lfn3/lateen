//! Shutting a server and its clients down without losing work.
//!
//! This uses the APIs that spawn nothing, `Server::serve_connection` and
//! `TcpTransport::from_stream`, so the program decides when each piece stops.
//! The order that loses nothing is:
//!
//! 1. Client: let its calls finish. A call whose future is dropped has still
//!    been sent, and the server still runs it.
//! 2. Client: drop every client and transport clone. The driver sends what is
//!    already queued, then closes its side of the connection.
//! 3. Client: await the driver. It completes once the server has answered
//!    every request it received and closed the connection.
//! 4. Server: stop accepting, then await each connection. A connection ends
//!    once its client has done steps 1 to 3.
//!
//! Anything dropped out of turn fails the calls waiting on it with
//! `ConnectionClosed`. Dropping the client's driver early closes the
//! connection, but the server still finishes those requests: the error does
//! not mean the call did not run. Dropping a server connection early cancels
//! the handlers it was running.
//!
//! A client may never do its part, so this server gives open connections a
//! grace period after it stops accepting and drops whatever is left. One of
//! the clients below is still waiting on a call when that happens.
//! `tests/shutdown_test.rs` in the repository checks each of these effects.
//!
//! Run it with `cargo run -p example-clean-shutdown`.

use rpc::{CallError, Server, TcpTransport, TransportError};
use std::{
    io,
    rc::Rc,
    sync::atomic::{AtomicU32, Ordering::SeqCst},
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::oneshot,
    task::{self, JoinSet, LocalSet},
    time,
};

#[rpc::rpc]
pub trait Worker {
    /// Takes `ms` milliseconds, then returns how many calls have finished.
    async fn work(&self, ms: u64) -> u32;
}

#[derive(Default)]
pub struct Sleeper {
    finished: AtomicU32,
}

impl Worker for Sleeper {
    async fn work(&self, ms: u64) -> u32 {
        time::sleep(Duration::from_millis(ms)).await;
        self.finished.fetch_add(1, SeqCst) + 1
    }
}

/// Serves connections until `stop` fires, then waits up to `grace` for the
/// open ones to be closed by their clients before dropping the rest.
async fn serve(
    server: Server,
    listener: TcpListener,
    mut stop: oneshot::Receiver<()>,
    grace: Duration,
) -> io::Result<()> {
    let server = Rc::new(server);
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, _) = accepted?;
                let server = Rc::clone(&server);
                connections.spawn_local(async move { server.serve_connection(stream).await });
            }
            // Clear away connections whose clients have hung up.
            Some(_) = connections.join_next() => {}
            _ = &mut stop => break,
        }
    }

    // Step 4: stop accepting. New connections are refused from here on.
    drop(listener);
    println!("server: stopped accepting");

    let drained = time::timeout(grace, async {
        while connections.join_next().await.is_some() {}
    })
    .await;
    if drained.is_err() {
        // Dropping a connection cancels the handlers it is running, and
        // their callers get `ConnectionClosed`.
        println!(
            "server: {} connection(s) still open after {grace:?}, dropping them",
            connections.len()
        );
        connections.shutdown().await;
    }
    println!("server: shut down");
    Ok(())
}

/// A client that follows steps 1 to 3.
async fn well_behaved(addr: std::net::SocketAddr) -> Result<(), Box<dyn std::error::Error>> {
    let (transport, driver) = TcpTransport::from_stream(TcpStream::connect(addr).await?);
    let driver = task::spawn_local(driver);
    let client = WorkerClient::new(transport);

    // Step 1: let the calls finish.
    let (a, b, c) = tokio::join!(client.work(30), client.work(10), client.work(20));
    println!("client: 3 calls answered ({}, {}, {})", a?, b?, c?);

    // Step 2: drop every client and transport clone.
    drop(client);

    // Step 3: await the driver.
    driver.await?;
    println!("client: connection closed cleanly");
    Ok(())
}

pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    // Everything runs on this thread. `serve_connection` borrows the server,
    // which `spawn_local` lets an `Rc` share between connections.
    LocalSet::new()
        .run_until(async {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?;
            let (stop, stopped) = oneshot::channel();
            let server = Server::new().register(WorkerDispatcher::new(Sleeper::default()));
            let server =
                task::spawn_local(serve(server, listener, stopped, Duration::from_millis(100)));

            // A client that is still waiting on a long call at shutdown.
            let (transport, driver) = TcpTransport::from_stream(TcpStream::connect(addr).await?);
            task::spawn_local(driver);
            let slow =
                task::spawn_local(async move { WorkerClient::new(transport).work(60_000).await });

            well_behaved(addr).await?;

            let _ = stop.send(());
            server.await??;

            match slow.await? {
                Err(CallError::Transport(TransportError::ConnectionClosed)) => {
                    println!("slow client: call failed with ConnectionClosed");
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
