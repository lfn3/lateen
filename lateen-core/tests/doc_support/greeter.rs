use lateen_core::{
    BoxFuture, Carry, CarryError, CarryFrom, CarryRequest, Format, ReadRequest, ReadRequestError, Reply,
    ServiceDispatcher, ServiceRequest,
};

enum GreeterRequest {
    Greet(String),
}

enum GreeterResponse {
    Greet(String),
}

impl ServiceRequest for GreeterRequest {
    const SERVICE: &'static str = "Greeter";
    const METHODS: &'static [&'static str] = &["greet"];
    type Response<'r> = GreeterResponse;

    fn method_index(&self) -> u32 {
        match self {
            Self::Greet(_) => 0,
        }
    }
}

// Every format that carries a `String` carries this service.
impl<F: Format> CarryRequest<F> for GreeterRequest
where
    String: Carry<F>,
{
    fn write_request(self) -> Result<F::Body, F::Error> {
        match self {
            Self::Greet(name) => F::encode(name),
        }
    }

    fn write_reply(
        method: u32,
        reply: GreeterResponse,
    ) -> Result<Result<F::Body, F::Body>, CarryError<F::Error>> {
        match (method, reply) {
            (0, GreeterResponse::Greet(s)) => F::encode(s).map(Ok).map_err(CarryError::Format),
            _ => Err(CarryError::WrongReply),
        }
    }

    fn read_reply<'r>(
        method: u32,
        reply: Result<F::Incoming<'r>, F::Incoming<'r>>,
    ) -> Result<GreeterResponse, CarryError<F::Error>>
    where
        Self: 'r,
    {
        match (method, reply) {
            (0, Ok(msg)) => CarryFrom::read(msg)
                .map(GreeterResponse::Greet)
                .map_err(CarryError::Format),
            // `greet` cannot fail.
            (0, Err(_)) => Err(CarryError::WrongReply),
            _ => Err(CarryError::UnknownMethod),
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
            0 => CarryFrom::read(msg)
                .map(Self::Greet)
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
                GreeterRequest::Greet(name) => GreeterResponse::Greet(format!("hello, {name}")),
            }
        });
        // Nothing to wait for before it runs.
        Box::pin(std::future::ready(reply))
    }
}
