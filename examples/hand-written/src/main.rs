//! A service with its messages, client and dispatcher written by hand, without
//! `#[rpc]`.
//!
//! Each method is a type of its own, which says where the method is sent,
//! what it takes and what it returns. A call is to one method, and on the
//! server each request carries the right to answer it with that method's
//! reply, so neither side can mix up two methods' replies. Each frame
//! carries one value, the method's argument or its result, written in the
//! transport's format, with the method's index in the frame's header. What's
//! written here is what `#[rpc]` would generate for this trait:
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
    BoxFuture, CallError, Carry, CarryReply, Format, Method, Outcome, Postcard, ReadReplyError,
    ReadRequest, ReadRequestError, Reply, ReplyTo, Response, Server, ServiceDispatcher,
    ServiceRequest, TcpTransport, Transport, WriteReply, codec, method,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::{net::TcpListener, sync::Mutex};

#[derive(Debug, Serialize, Deserialize)]
pub enum CounterError {
    Overflow,
}

// ---- Methods ---------------------------------------------------------------

// Methods are sent by their index, so both sides must number them the same
// way. Their names don't matter on the wire. The types only name a method.

/// `add`: adds to the total, and can fail.
pub struct Add;

/// `total`: takes no argument, and cannot fail.
pub struct Total;

impl Method for Add {
    const NAME: &'static str = "add";
    const INDEX: u32 = 0;
    type Request = CounterRequest;
    type Arg<'a> = u64;
    /// The result, which may borrow from its frame for `'r`; this one
    /// borrows nothing.
    type Ok<'r> = u64;
    type Err = CounterError;

    fn wrap<'r>(outcome: Outcome<'r, Self>) -> Response<'r, CounterRequest>
    where
        Self: 'r,
    {
        CounterResponse::Add(outcome)
    }

    fn shorten<'a: 'b, 'b>(ok: &'b u64) -> &'b u64 {
        ok
    }
}

impl Method for Total {
    const NAME: &'static str = "total";
    const INDEX: u32 = 1;
    type Request = CounterRequest;
    /// A method without an argument sends `()`.
    type Arg<'a> = ();
    type Ok<'r> = u64;
    /// A method that cannot fail has the error `!`.
    type Err = !;

    fn wrap<'r>(outcome: Outcome<'r, Self>) -> Response<'r, CounterRequest>
    where
        Self: 'r,
    {
        CounterResponse::Total(outcome)
    }

    fn shorten<'a: 'b, 'b>(ok: &'b u64) -> &'b u64 {
        ok
    }
}

/// How `add`'s reply is written, in any format that carries the types
/// involved: with `Postcard`, any serde type. A reply is the handler's `Ok`
/// value or its `Err`, never the `Result`.
impl<F: Format> CarryReply<F> for Add
where
    u64: Carry<F>,
    CounterError: Carry<F>,
{
    fn write_reply(outcome: Outcome<'_, Self>) -> Result<Result<F::Body, F::Body>, F::Error> {
        method::write_outcome::<F, _, _>(outcome)
    }

    /// Reads a reply. A result that borrows from its frame would borrow from
    /// `reply` for `'r`; this one borrows nothing.
    fn read_reply<'r>(
        reply: Result<F::Incoming<'r>, F::Incoming<'r>>,
    ) -> Result<Outcome<'r, Self>, ReadReplyError<F::Error>>
    where
        Self: 'r,
    {
        method::read_outcome::<F, _, _>(reply)
    }
}

impl<F: Format> CarryReply<F> for Total
where
    u64: Carry<F>,
{
    fn write_reply(outcome: Outcome<'_, Self>) -> Result<Result<F::Body, F::Body>, F::Error> {
        method::write_infallible::<F, _>(outcome)
    }

    /// `total` cannot fail, so an error in place of its reply is refused.
    fn read_reply<'r>(
        reply: Result<F::Incoming<'r>, F::Incoming<'r>>,
    ) -> Result<Outcome<'r, Self>, ReadReplyError<F::Error>>
    where
        Self: 'r,
    {
        method::read_infallible::<F, _>(reply)
    }
}

// ---- Messages --------------------------------------------------------------

// Nothing is derived on the enums, since they are never encoded whole.

/// A request as the server reads it: the method's argument, and the right
/// to answer it.
pub enum CounterRequest {
    Add(u64, ReplyTo<Add>),
    Total(ReplyTo<Total>),
}

/// The reply to a `CounterRequest`, whichever method it answers.
pub enum CounterResponse {
    Add(Outcome<'static, Add>),
    Total(Outcome<'static, Total>),
}

impl ServiceRequest for CounterRequest {
    /// The name both sides use for this service on the wire.
    const SERVICE: &'static str = "Counter";
    /// The methods, in the order of their indexes.
    const METHODS: &'static [&'static str] = &["add", "total"];
    type Response<'r> = CounterResponse;
}

/// How each reply is written: by its own method.
impl<F: Format> WriteReply<F> for CounterRequest
where
    u64: Carry<F>,
    CounterError: Carry<F>,
{
    fn write_reply(reply: CounterResponse) -> Result<Result<F::Body, F::Body>, F::Error> {
        match reply {
            CounterResponse::Add(outcome) => <Add as CarryReply<F>>::write_reply(outcome),
            CounterResponse::Total(outcome) => <Total as CarryReply<F>>::write_reply(outcome),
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

/// How a request is read on the server. Its argument borrows nothing from
/// the frame, so this holds for a frame borrowed for any lifetime.
impl<F: Format> ReadRequest<'_, F> for CounterRequest
where
    u64: Carry<F>,
    CounterError: Carry<F>,
    (): Carry<F>,
{
    /// Each method's request is read with its own type, which gives it the
    /// right to answer.
    fn read_request(method: u32, msg: F::Incoming<'_>) -> Result<Self, ReadRequestError<F::Error>> {
        let read = match method {
            Add::INDEX => codec::read_call::<F, Add>(msg).map(|(n, reply)| Self::Add(n, reply)),
            Total::INDEX => codec::read_call::<F, Total>(msg).map(|((), reply)| Self::Total(reply)),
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
    /// Each request is answered through its own `ReplyTo`, which takes only
    /// its method's reply.
    fn dispatch<'a>(&'a self, req: CounterRequest) -> BoxFuture<'a, Reply<'a, CounterRequest>> {
        let handler = &self.handler;
        let reply: Reply<'a, CounterRequest> = Box::pin(async move {
            match req {
                CounterRequest::Add(amount, reply) => reply.send(handler.add(amount).await),
                CounterRequest::Total(reply) => reply.send(Ok(handler.total().await)),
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

/// A call is to one method, so it returns that method's reply.
impl<T: Transport> CounterClient<T>
where
    u64: Carry<T::Format>,
    CounterError: Carry<T::Format>,
    (): Carry<T::Format>,
{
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
            .call::<Add>(amount)
            .await
            .map_err(CallError::widen)?;
        // The reply arrives still encoded, and is read as `add`'s outcome.
        reply
            .read()
            .map_err(CallError::widen)?
            .map_err(CallError::Service)
    }

    /// A method that cannot fail and takes no argument.
    pub async fn total(&self) -> Result<u64, CallError<!>> {
        let mut reply = self.transport.call::<Total>(()).await?;
        let Ok(total) = reply.read()?;
        Ok(total)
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
