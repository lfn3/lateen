// Shared setup for the crate-level doc examples in src/lib.rs. Those examples
// pull this file in through a hidden `include!` line, so the README can show
// each step on its own while every example still compiles and runs.
//
// Keep this in step with the examples in src/lib.rs that define these items.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Mutex;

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

#[rpc::rpc]
pub trait KvStore {
    async fn put(&self, req: Put) -> Result<(), KvError>;
    async fn get(&self, req: Get) -> Result<String, KvError>;
    async fn count(&self) -> Result<usize, KvError>;
}

#[derive(Default)]
pub struct MemoryKv {
    map: Mutex<HashMap<String, String>>,
}

impl KvStore for MemoryKv {
    async fn put(&self, req: Put) -> Result<(), KvError> {
        self.map.lock().unwrap().insert(req.key, req.value);
        Ok(())
    }

    async fn get(&self, req: Get) -> Result<String, KvError> {
        self.map
            .lock()
            .unwrap()
            .get(&req.key)
            .cloned()
            .ok_or(KvError::NotFound(req.key))
    }

    async fn count(&self) -> Result<usize, KvError> {
        Ok(self.map.lock().unwrap().len())
    }
}

/// An in-memory transport serving a fresh `MemoryKv`, for examples that need
/// to run a client without a network.
pub fn in_memory_transport() -> rpc::InMemoryTransport {
    rpc::InMemoryTransport::builder()
        .register(KvStoreDispatcher::new(MemoryKv::default()))
        .build()
}

pub fn in_memory_client() -> KvStoreClient<rpc::InMemoryTransport> {
    KvStoreClient::new(in_memory_transport())
}
