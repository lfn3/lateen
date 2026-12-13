//! A key-value store served over TCP, built with `#[rpc]`.
//!
//! This is the service from the crate's README as one program: it starts a
//! server on a free local port, connects a client to it, and makes a few calls.
//! Run it with `cargo run -p example-kv-store`.

use rpc::{CallError, Server, TcpTransport};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tokio::{net::TcpListener, sync::Mutex};

#[derive(Debug, Serialize, Deserialize)]
pub struct Put {
    pub key: String,
    pub value: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Get {
    pub key: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum KvError {
    NotFound(String),
}

impl std::fmt::Display for KvError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            KvError::NotFound(key) => write!(f, "no value for key {key:?}"),
        }
    }
}

impl std::error::Error for KvError {}

// The trait is the contract for both sides. `#[rpc]` also generates
// `KvStoreClient` and `KvStoreDispatcher` from it.
#[rpc::rpc]
pub trait KvStore {
    async fn put(&self, req: Put) -> Result<(), KvError>;
    async fn get(&self, req: Get) -> Result<String, KvError>;
    // A method that cannot fail can return its value directly.
    async fn count(&self) -> usize;
}

#[derive(Default)]
pub struct MemoryKv {
    map: Mutex<HashMap<String, String>>,
}

impl KvStore for MemoryKv {
    async fn put(&self, req: Put) -> Result<(), KvError> {
        self.map.lock().await.insert(req.key, req.value);
        Ok(())
    }

    async fn get(&self, req: Get) -> Result<String, KvError> {
        self.map
            .lock()
            .await
            .get(&req.key)
            .cloned()
            .ok_or(KvError::NotFound(req.key))
    }

    async fn count(&self) -> usize {
        self.map.lock().await.len()
    }
}

pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    // Port 0 lets the OS pick a free port, so this never clashes with
    // anything else running.
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = Server::new().register(KvStoreDispatcher::new(MemoryKv::default()));
    tokio::spawn(server.serve_listener(listener));

    let client = KvStoreClient::new(TcpTransport::connect(addr).await?);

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
