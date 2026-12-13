//! `#[rpc]` traits may declare plain (non-async) methods alongside async ones.
//! The handler implements them synchronously; the generated client still
//! exposes them as `async fn`, since every call goes over a transport.

use rpc::{CallError, InMemoryTransport, Server, TcpTransport, rpc};
use std::sync::Mutex;

#[rpc]
pub trait Counter {
    /// Sync, with a request argument.
    fn add(&self, n: u32) -> Result<u32, String>;
    /// Sync, with no request argument.
    fn total(&self) -> Result<u32, String>;
    /// Sync, returning a service error.
    fn fail(&self, msg: String) -> Result<(), String>;
    /// Async, in the same trait.
    async fn add_later(&self, n: u32) -> Result<u32, String>;
}

/// Plain methods with each kind of return type that cannot fail.
#[rpc]
pub trait Gauge {
    fn set(&self, n: u32);
    fn get(&self) -> u32;
    fn checked_get(&self) -> Result<u32, !>;
}

#[derive(Default)]
struct MemGauge {
    value: std::sync::atomic::AtomicU32,
}

impl Gauge for MemGauge {
    fn set(&self, n: u32) {
        self.value.store(n, std::sync::atomic::Ordering::Relaxed);
    }

    fn get(&self) -> u32 {
        self.value.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn checked_get(&self) -> Result<u32, !> {
        Ok(self.get())
    }
}

#[tokio::test]
async fn sync_methods_that_cannot_fail() {
    let transport = InMemoryTransport::builder()
        .register(GaugeDispatcher::new(MemGauge::default()))
        .build();
    let client = GaugeClient::new(transport);

    client.set(7).await.unwrap();
    assert_eq!(client.get().await.unwrap(), 7);
    assert_eq!(client.checked_get().await.unwrap(), 7);
}

#[derive(Default)]
struct MemCounter {
    total: Mutex<u32>,
}

impl Counter for MemCounter {
    fn add(&self, n: u32) -> Result<u32, String> {
        let mut total = self.total.lock().map_err(|e| e.to_string())?;
        *total += n;
        Ok(*total)
    }

    fn total(&self) -> Result<u32, String> {
        Ok(*self.total.lock().map_err(|e| e.to_string())?)
    }

    fn fail(&self, msg: String) -> Result<(), String> {
        Err(msg)
    }

    async fn add_later(&self, n: u32) -> Result<u32, String> {
        tokio::task::yield_now().await;
        self.add(n)
    }
}

/// Exercises every method through `client`, whatever the transport.
async fn exercise<T: rpc::Transport>(client: CounterClient<T>) {
    assert_eq!(client.total().await.unwrap(), 0);
    assert_eq!(client.add(2).await.unwrap(), 2);
    assert_eq!(client.add_later(3).await.unwrap(), 5);
    assert_eq!(client.total().await.unwrap(), 5);

    let err = client.fail("nope".into()).await.unwrap_err();
    assert!(
        matches!(err, CallError::Service(ref m) if m == "nope"),
        "got {err:?}"
    );
}

#[tokio::test]
async fn sync_methods_in_memory() {
    let transport = InMemoryTransport::builder()
        .register(CounterDispatcher::new(MemCounter::default()))
        .build();
    exercise(CounterClient::new(transport)).await;
}

#[tokio::test]
async fn sync_methods_over_tcp() {
    // Keep the listener and hand it to the server, so no other process can
    // take the port between finding it and serving on it. Connections made
    // before the server task first runs wait in the listener's backlog.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = Server::new().register(CounterDispatcher::new(MemCounter::default()));
    tokio::spawn(async move {
        server.serve_listener(listener).await.unwrap();
    });

    let transport = TcpTransport::connect(addr).await.unwrap();
    exercise(CounterClient::new(transport)).await;
}
