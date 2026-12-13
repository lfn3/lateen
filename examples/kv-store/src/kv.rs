// The service itself: its messages, the `#[rpc]` trait and a handler. main.rs
// serves and calls it.
//
// The crate's README walks through this same code, and its doc tests include
// this file, so it is the one copy they all build against. That is also why it
// uses `//` comments rather than `//!` ones: `include!` cannot take inner doc
// comments.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tokio::sync::Mutex;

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

// Not required by #[rpc], but it lets `?` turn a CallError<KvError> into a
// Box<dyn Error>, as the client code does.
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
    // A method can take no request, and one that cannot fail can return its
    // value directly.
    async fn count(&self) -> usize;
}

// The dispatcher shares one instance of the handler across all requests, so
// its state sits behind a Mutex.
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
