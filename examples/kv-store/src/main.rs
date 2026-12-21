//! A key-value store served over TCP, built with `#[rpc]`.
//!
//! This is the service from the crate's README as one program: it starts a
//! server on a free local port, connects a client to it, and makes a few calls.
//! The service is defined in `kv.rs`; this file runs it. Run it with
//! `cargo run -p example-kv-store`.

// The crate's README shows kv.rs as it is, and its doc tests build against
// it (through the docs/kv.rs symlink in the lateen crate), so this example is the
// one copy of that code. An included file cannot have `//!` comments, so kv.rs
// uses `//` ones.
mod kv;

use kv::{Get, KvError, KvStoreClient, KvStoreDispatcher, MemoryKv, Put};
use lateen::{CallError, Postcard, Server, TcpTransport};
use tokio::net::TcpListener;

pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    // Port 0 lets the OS pick a free port, so this never clashes with
    // anything else running.
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = Server::<Postcard>::new().register(KvStoreDispatcher::new(MemoryKv::default()));
    tokio::spawn(server.serve_listener(listener));

    let client = KvStoreClient::new(TcpTransport::<Postcard>::connect(addr).await?);

    client
        .put(Put {
            key: "colour".into(),
            value: "teal".into(),
        })
        .await?;
    let colour = client
        .get(Get {
            key: "colour".into(),
        })
        .await?;
    println!("colour = {colour}");
    assert_eq!(colour, "teal");

    // The handler's `Err(KvError)` reaches the client as `CallError::Service`.
    match client.get(Get { key: "size".into() }).await {
        Err(CallError::Service(KvError::NotFound(key))) => println!("{key:?} is not set"),
        other => return Err(format!("expected NotFound, got {other:?}").into()),
    }

    let count = client.count().await?;
    println!("{count} key(s) stored");
    assert_eq!(count, 1);

    Ok(())
}

#[tokio::main]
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
