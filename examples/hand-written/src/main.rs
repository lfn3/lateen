//! A service with its messages, client and dispatcher written by hand, without
//! `#[rpc]`.
//!
//! The service's requests and replies are each an enum with a variant per
//! method; the transport does the encoding. What's written here is what
//! `#[rpc]` would generate for this trait:
//!
//! ```rust,ignore
//! #[rpc]
//! pub trait Counter {
//!     async fn add(&self, amount: u64) -> Result<u64, CounterError>;
//!     async fn total(&self) -> u64;
//! }
//! ```
//!
//! so a client from one talks to a dispatcher from the other. Run it with
//! `cargo run -p example-hand-written`.

use rpc::{
    BoxFuture, CallError, Reply, Server, ServiceDispatcher, ServiceRequest, TcpTransport, Transport,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::{net::TcpListener, sync::Mutex};

#[derive(Debug, Serialize, Deserialize)]
pub enum CounterError {
    Overflow,
}

// ---- Messages --------------------------------------------------------------

// The variants are sent by their position, so both sides must list the
// methods in the same order. Their names don't matter on the wire.

/// A call to one of the service's methods, holding its argument.
#[derive(Serialize, Deserialize)]
pub enum CounterRequest {
    Add(u64),
    Total,
}

/// The reply to a `CounterRequest`, in a variant of the same name. A method
/// that can fail replies with its `Result`.
#[derive(Serialize, Deserialize)]
pub enum CounterResponse {
    Add(Result<u64, CounterError>),
    Total(u64),
}

impl ServiceRequest for CounterRequest {
    /// The name both sides use for this service on the wire.
    const SERVICE: &'static str = "Counter";
    type Response = CounterResponse;

    fn method(&self) -> &'static str {
        match self {
            Self::Add(_) => "add",
            Self::Total => "total",
        }
    }
}

impl std::fmt::Display for CounterError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CounterError::Overflow => write!(f, "the counter would overflow"),
        }
    }
}

impl std::error::Error for CounterError {}

// ---- Server side -----------------------------------------------------------

#[derive(Default)]
pub struct CounterHandler {
    total: Mutex<u64>,
}

impl CounterHandler {
    async fn add(&self, amount: u64) -> Result<u64, CounterError> {
        let mut total = self.total.lock().await;
        *total = total.checked_add(amount).ok_or(CounterError::Overflow)?;
        Ok(*total)
    }

    async fn total(&self) -> u64 {
        *self.total.lock().await
    }
}

/// Routes each incoming call to the handler. A `Server` or `InMemoryTransport`
/// takes any `ServiceDispatcher`, generated or not.
pub struct CounterDispatcher {
    handler: Arc<CounterHandler>,
}

impl ServiceDispatcher for CounterDispatcher {
    type Request = CounterRequest;

    /// Admits each call at once, so calls on a connection run concurrently.
    fn dispatch(&self, req: CounterRequest) -> BoxFuture<'_, Reply<CounterRequest>> {
        // The `Reply` outlives `self`, so it needs its own handle.
        let handler = Arc::clone(&self.handler);
        let reply: Reply<CounterRequest> = Box::pin(async move {
            match req {
                CounterRequest::Add(amount) => CounterResponse::Add(handler.add(amount).await),
                CounterRequest::Total => CounterResponse::Total(handler.total().await),
            }
        });
        Box::pin(std::future::ready(reply))
    }
}

// ---- Client side -----------------------------------------------------------

#[derive(Clone)]
pub struct CounterClient<T: Transport> {
    transport: T,
}

impl<T: Transport> CounterClient<T> {
    pub fn new(transport: T) -> Self {
        Self { transport }
    }

    /// A method that can fail: the handler's error comes back as
    /// `CallError::Service`.
    pub async fn add(&self, amount: u64) -> Result<u64, CallError<CounterError>> {
        match self.transport.call(CounterRequest::Add(amount)).await {
            Ok(CounterResponse::Add(reply)) => reply.map_err(CallError::Service),
            Ok(_) => Err(CallError::Protocol("not the reply to `add`".into())),
            // The transport's error has no `Service` variant to convert.
            Err(e) => Err(e.widen()),
        }
    }

    /// A method that cannot fail and takes no argument.
    pub async fn total(&self) -> Result<u64, CallError<!>> {
        match self.transport.call(CounterRequest::Total).await? {
            CounterResponse::Total(total) => Ok(total),
            _ => Err(CallError::Protocol("not the reply to `total`".into())),
        }
    }
}

// ---- Running it ------------------------------------------------------------

pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    // Port 0 lets the OS pick a free port.
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let dispatcher = CounterDispatcher {
        handler: Arc::new(CounterHandler::default()),
    };
    tokio::spawn(Server::new().register(dispatcher).serve_listener(listener));

    let client = CounterClient::new(TcpTransport::connect(addr).await?);

    client.add(2).await?;
    let after = client.add(3).await?;
    println!("total after adding 2 and 3: {after}");
    assert_eq!(after, 5);

    match client.add(u64::MAX).await {
        Err(CallError::Service(CounterError::Overflow)) => println!("adding u64::MAX overflows"),
        other => return Err(format!("expected Overflow, got {other:?}").into()),
    }

    let total = client.total().await?;
    assert_eq!(total, 5);

    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    run().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use rpc::InMemoryTransport;

    // `cargo test --workspace` runs every example this way, so CI catches an
    // example that no longer works.
    #[tokio::test]
    async fn example_runs() {
        run().await.unwrap();
    }

    // The same trait written with `#[rpc]`. Its client must work against the
    // hand-written dispatcher, which shows the two produce the same wire
    // format.
    mod generated {
        #[rpc::rpc]
        pub trait Counter {
            async fn add(&self, amount: u64) -> Result<u64, super::CounterError>;
            async fn total(&self) -> u64;
        }
    }

    #[tokio::test]
    async fn generated_client_talks_to_hand_written_dispatcher() {
        let transport = InMemoryTransport::builder()
            .register(CounterDispatcher {
                handler: Arc::new(CounterHandler::default()),
            })
            .build();
        let client = generated::CounterClient::new(transport);

        assert_eq!(client.add(4).await.unwrap(), 4);
        assert!(matches!(
            client.add(u64::MAX).await,
            Err(CallError::Service(CounterError::Overflow))
        ));
        assert_eq!(client.total().await.unwrap(), 4);
    }
}
