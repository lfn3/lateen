//! A service with its messages, client and dispatcher written by hand, without
//! `#[rpc]`.
//!
//! The service's requests and replies are each an enum with a variant per
//! method. The enums are never sent whole: each frame carries one value, the
//! method's argument or its result, written in the transport's format, with
//! the method's index in the frame's header. What's written here is what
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

use lateen::{
    BoxFuture, CallError, Calls, Carry, CarryError, CarryFrom, CarryRequest, Format, Postcard,
    ReadReply, ReadRequest, ReadRequestError, Reply, Server, ServiceDispatcher, ServiceRequest,
    TcpTransport,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::{net::TcpListener, sync::Mutex};

#[derive(Debug, Serialize, Deserialize)]
pub enum CounterError {
    Overflow,
}

// ---- Messages --------------------------------------------------------------

// Methods are sent by their index, so both sides must number them the same
// way. Their names don't matter on the wire. Nothing is derived on the enums,
// since they are never encoded whole.

/// A call to one of the service's methods, holding its argument.
pub enum CounterRequest {
    Add(u64),
    Total,
}

/// The reply to a `CounterRequest`, in a variant of the same name. A method
/// that can fail replies with its `Result`.
pub enum CounterResponse {
    Add(Result<u64, CounterError>),
    Total(u64),
}

impl ServiceRequest for CounterRequest {
    /// The name both sides use for this service on the wire.
    const SERVICE: &'static str = "Counter";
    /// The methods, in the order of their indexes.
    const METHODS: &'static [&'static str] = &["add", "total"];
    type Response<'r> = CounterResponse;

    fn method_index(&self) -> u32 {
        match self {
            Self::Add(_) => 0,
            Self::Total => 1,
        }
    }
}

/// How each method's argument and result are written, in any format that
/// carries the types involved: with `Postcard`, any serde type.
impl<F: Format> CarryRequest<F> for CounterRequest
where
    u64: Carry<F>,
    CounterError: Carry<F>,
    (): Carry<F>,
{
    fn write_request(self) -> Result<F::Body, F::Error> {
        match self {
            Self::Add(amount) => F::encode(amount),
            // A method without an argument sends `()`.
            Self::Total => F::encode(()),
        }
    }

    /// A reply is the handler's `Ok` value or its `Err`, never the `Result`.
    fn write_reply(
        method: u32,
        reply: CounterResponse,
    ) -> Result<Result<F::Body, F::Body>, CarryError<F::Error>> {
        let written = match (method, reply) {
            (0, CounterResponse::Add(Ok(total))) => F::encode(total).map(Ok),
            (0, CounterResponse::Add(Err(e))) => F::encode(e).map(Err),
            (1, CounterResponse::Total(total)) => F::encode(total).map(Ok),
            _ => return Err(CarryError::WrongReply),
        };
        written.map_err(CarryError::Format)
    }

    /// Reads a reply. A reply that borrows from its frame would borrow from
    /// `reply` for `'r`; these borrow nothing.
    fn read_reply<'r>(
        method: u32,
        reply: Result<F::Incoming<'r>, F::Incoming<'r>>,
    ) -> Result<CounterResponse, CarryError<F::Error>>
    where
        Self: 'r,
    {
        let read = match (method, reply) {
            (0, Ok(msg)) => CarryFrom::read(msg).map(|total| CounterResponse::Add(Ok(total))),
            (0, Err(msg)) => CarryFrom::read(msg).map(|e| CounterResponse::Add(Err(e))),
            (1, Ok(msg)) => CarryFrom::read(msg).map(CounterResponse::Total),
            // `total` cannot fail.
            (1, Err(_)) => return Err(CarryError::WrongReply),
            _ => return Err(CarryError::UnknownMethod),
        };
        read.map_err(CarryError::Format)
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

/// How a request is read on the server. Its argument borrows nothing from
/// the frame, so this holds for a frame borrowed for any lifetime.
impl<F: Format> ReadRequest<'_, F> for CounterRequest
where
    u64: Carry<F>,
    CounterError: Carry<F>,
    (): Carry<F>,
{
    fn read_request(method: u32, msg: F::Incoming<'_>) -> Result<Self, ReadRequestError<F::Error>> {
        let read = match method {
            0 => CarryFrom::read(msg).map(Self::Add),
            1 => CarryFrom::read(msg).map(|()| Self::Total),
            _ => return Err(ReadRequestError::UnknownMethod),
        };
        read.map_err(ReadRequestError::Format)
    }
}

/// Routes each incoming call to the handler. A `Server` or `InMemoryTransport`
/// takes any `ServiceDispatcher`, generated or not.
pub struct CounterDispatcher {
    handler: Arc<CounterHandler>,
}

impl ServiceDispatcher for CounterDispatcher {
    type Request<'a> = CounterRequest;

    /// Admits each call at once, so calls on a connection run concurrently.
    fn dispatch<'a>(&'a self, req: CounterRequest) -> BoxFuture<'a, Reply<'a, CounterRequest>> {
        let handler = &self.handler;
        let reply: Reply<'a, CounterRequest> = Box::pin(async move {
            match req {
                CounterRequest::Add(amount) => CounterResponse::Add(handler.add(amount).await),
                CounterRequest::Total => CounterResponse::Total(handler.total().await),
            }
        });
        Box::pin(std::future::ready(reply))
    }
}

// ---- Client side -----------------------------------------------------------

/// A client over any `T` that can send the counter's requests: a transport,
/// or a sender for this service alone.
#[derive(Clone)]
pub struct CounterClient<T> {
    transport: T,
}

impl<T: Calls<CounterRequest>> CounterClient<T> {
    pub fn new(transport: T) -> Self {
        Self { transport }
    }

    /// A method that can fail: the handler's error comes back as
    /// `CallError::Service`.
    pub async fn add(&self, amount: u64) -> Result<u64, CallError<CounterError>> {
        // The transport's error has no `Service` variant to convert, so it is
        // widened.
        let mut reply = self
            .transport
            .call(CounterRequest::Add(amount))
            .await
            .map_err(CallError::widen)?;
        // The reply may arrive still encoded; reading it gives the response
        // enum.
        match reply.read().map_err(CallError::widen)? {
            CounterResponse::Add(reply) => reply.map_err(CallError::Service),
            _ => Err(CallError::Protocol("not the reply to `add`".into())),
        }
    }

    /// A method that cannot fail and takes no argument.
    pub async fn total(&self) -> Result<u64, CallError<!>> {
        let mut reply = self.transport.call(CounterRequest::Total).await?;
        match reply.read()? {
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
    tokio::spawn(
        Server::<Postcard>::new()
            .register(dispatcher)
            .serve_listener(listener),
    );

    let client = CounterClient::new(TcpTransport::<Postcard>::connect(addr).await?);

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
    use lateen::InMemoryTransport;

    // `cargo test --workspace` runs every example this way, so CI catches an
    // example that no longer works.
    #[tokio::test]
    async fn example_runs() {
        run().await.unwrap();
    }

    // The same trait written with `#[rpc]`. Its client must work against the
    // hand-written dispatcher, which shows the two produce the same frames.
    mod generated {
        #[lateen::rpc]
        pub trait Counter {
            async fn add(&self, amount: u64) -> Result<u64, super::CounterError>;
            async fn total(&self) -> u64;
        }
    }

    #[tokio::test]
    async fn generated_client_talks_to_hand_written_dispatcher() {
        let transport = InMemoryTransport::<Postcard>::builder()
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
