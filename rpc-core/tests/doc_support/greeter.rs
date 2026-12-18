use rpc_core::{
    BoxFuture, Carry, CarryError, CarryRequest, Format, Reply, ServiceDispatcher, ServiceRequest,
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
    type Response = GreeterResponse;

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

    fn read_request(method: u32, body: F::Body) -> Result<Self, CarryError<F::Error>> {
        match method {
            0 => F::decode(body).map(Self::Greet).map_err(CarryError::Format),
            _ => Err(CarryError::UnknownMethod),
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

    fn read_reply(
        method: u32,
        reply: Result<F::Body, F::Body>,
    ) -> Result<GreeterResponse, CarryError<F::Error>> {
        match (method, reply) {
            (0, Ok(body)) => F::decode(body)
                .map(GreeterResponse::Greet)
                .map_err(CarryError::Format),
            // `greet` cannot fail.
            (0, Err(_)) => Err(CarryError::WrongReply),
            _ => Err(CarryError::UnknownMethod),
        }
    }
}

struct Greeter;

impl ServiceDispatcher for Greeter {
    type Request = GreeterRequest;

    fn dispatch(&self, req: GreeterRequest) -> BoxFuture<'_, Reply<GreeterRequest>> {
        let reply: Reply<GreeterRequest> = Box::pin(async move {
            match req {
                GreeterRequest::Greet(name) => GreeterResponse::Greet(format!("hello, {name}")),
            }
        });
        // Nothing to wait for before it runs.
        Box::pin(std::future::ready(reply))
    }
}
