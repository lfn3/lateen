use lateen_core::{
    BoxFuture, Carry, CarryReply, Format, Method, Outcome, ReadReplyError, ReadRequest,
    ReadRequestError, Reply, ReplyTo, ServiceDispatcher, ServiceRequest, WriteReply,
};

/// The service's one method, `greet`: it takes a name and cannot fail.
struct Greet;

impl Method for Greet {
    const NAME: &'static str = "greet";
    // Its index in `GreeterRequest::METHODS`.
    const INDEX: u32 = 0;
    type Request = GreeterRequest;
    type Arg<'a> = String;
    type Ok<'r> = String;
    type Err = !;

    fn wrap<'r>(outcome: Outcome<'r, Self>) -> GreeterResponse
    where
        Self: 'r,
    {
        GreeterResponse::Greet(outcome)
    }

    fn shorten<'a: 'b, 'b>(ok: &'b String) -> &'b String {
        ok
    }
}

// Every format that carries a `String` carries `greet`'s reply.
impl<F: Format> CarryReply<F> for Greet
where
    String: Carry<F>,
{
    fn write_reply(outcome: Outcome<'_, Self>) -> Result<Result<F::Body, F::Body>, F::Error> {
        lateen_core::method::write_infallible::<F, _>(outcome)
    }

    fn read_reply<'r>(
        reply: Result<F::Incoming<'r>, F::Incoming<'r>>,
    ) -> Result<Outcome<'r, Self>, ReadReplyError<F::Error>>
    where
        Self: 'r,
    {
        lateen_core::method::read_infallible::<F, _>(reply)
    }
}

/// A request, with the right to answer it.
enum GreeterRequest {
    Greet(String, ReplyTo<Greet>),
}

/// A reply, whichever method it answers.
enum GreeterResponse {
    Greet(Outcome<'static, Greet>),
}

impl ServiceRequest for GreeterRequest {
    const SERVICE: &'static str = "Greeter";
    const METHODS: &'static [&'static str] = &["greet"];
    type Response<'r> = GreeterResponse;
}

impl<F: Format> WriteReply<F> for GreeterRequest
where
    String: Carry<F>,
{
    fn write_reply(reply: GreeterResponse) -> Result<Result<F::Body, F::Body>, F::Error> {
        match reply {
            GreeterResponse::Greet(outcome) => <Greet as CarryReply<F>>::write_reply(outcome),
        }
    }
}

// The request borrows nothing, so it is read the same way from a message
// borrowed for any lifetime.
impl<F: Format> ReadRequest<'_, F> for GreeterRequest
where
    String: Carry<F>,
{
    fn read_request(method: u32, msg: F::Incoming<'_>) -> Result<Self, ReadRequestError<F::Error>> {
        match method {
            Greet::INDEX => lateen_core::codec::read_call::<F, Greet>(msg)
                .map(|(name, reply)| Self::Greet(name, reply))
                .map_err(ReadRequestError::Format),
            _ => Err(ReadRequestError::UnknownMethod),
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
