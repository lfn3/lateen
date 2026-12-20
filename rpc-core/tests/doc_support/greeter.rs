use rpc_core::{
    BoxFuture, CannotFail, Carry, CarryError, CarryReply, Format, Method, Outcome, ReadRequest,
    Reply, ReplyTo, ServiceDispatcher, ServiceRequest, WriteReply,
};

/// The service's one method, `greet`: it takes a name and cannot fail.
struct Greet;

impl Method for Greet {
    const SERVICE: &'static str = "Greeter";
    const NAME: &'static str = "greet";
    // Its index in `GreeterRequest::METHODS`.
    const INDEX: u32 = 0;
    type Arg<'a> = String;
    type Returns = CannotFail<String>;
    type Response = GreeterResponse;

    fn wrap(reply: Outcome<Self>) -> GreeterResponse {
        GreeterResponse::Greet(reply)
    }
}

/// A request, with the right to answer it.
enum GreeterRequest {
    Greet(String, ReplyTo<Greet>),
}

/// A reply, whichever method it answers.
enum GreeterResponse {
    Greet(Outcome<Greet>),
}

impl ServiceRequest for GreeterRequest {
    const SERVICE: &'static str = "Greeter";
    const METHODS: &'static [&'static str] = &["greet"];
    type Response = GreeterResponse;
}

// Every format that carries a `String` carries this service.
impl<F: Format> WriteReply<F> for GreeterRequest
where
    String: Carry<F>,
{
    fn write_reply(reply: GreeterResponse) -> Result<Result<F::Body, F::Body>, F::Error> {
        match reply {
            GreeterResponse::Greet(reply) => <Greet as CarryReply<F>>::write_reply(reply),
        }
    }
}

// The request borrows nothing, so it is read the same way from a message
// borrowed for any lifetime.
impl<F: Format> ReadRequest<'_, F> for GreeterRequest
where
    String: Carry<F>,
{
    fn read_request(method: u32, msg: F::Incoming<'_>) -> Result<Self, CarryError<F::Error>> {
        match method {
            Greet::INDEX => rpc_core::codec::read_call::<F, Greet>(msg)
                .map(|(name, reply)| Self::Greet(name, reply))
                .map_err(CarryError::Format),
            _ => Err(CarryError::UnknownMethod),
        }
    }
}

struct Greeter;

impl ServiceDispatcher for Greeter {
    type Request<'a> = GreeterRequest;

    fn dispatch<'a>(&'a self, req: GreeterRequest) -> BoxFuture<'a, Reply<'a, GreeterRequest>> {
        let reply: Reply<'a, GreeterRequest> = Box::pin(async move {
            match req {
                // Only `greet`'s reply can answer `greet`.
                GreeterRequest::Greet(name, reply) => reply.send(Ok(format!("hello, {name}"))),
            }
        });
        // Nothing to wait for before it runs.
        Box::pin(std::future::ready(reply))
    }
}
