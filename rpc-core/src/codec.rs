//! The encoding of requests and replies.
//!
//! A request's argument is encoded with [`encode_request`], and the service's
//! [`WireResponse`] decoded with [`decode_reply`]. An
//! [`EncodedTransport`](crate::EncodedTransport) gets both from its
//! [`Transport`](crate::Transport) impl, and
//! [`Dispatchers::admit`](crate::Dispatchers::admit) decodes the request and
//! encodes the reply on the server. Use these directly to call a service from
//! a transport of your own that implements `Transport`.

use crate::{
    CallError, Format, TransportError, WireResponse,
    transport::{
        CarryError, CarryRequest, ReadRequest, ReadRequestError, ServiceRequest, method_name,
    },
};

/// Encodes a request's argument as the body of a
/// [`RequestItem`](crate::frame::RequestItem). Its method's index, for the
/// item's header, is [`req.method_index()`](crate::ServiceRequest::method_index).
///
/// Fails with [`TransportError::Serialization`] if the format cannot write
/// the argument.
pub fn encode_request<F: Format, R: CarryRequest<F>>(req: R) -> Result<F::Body, TransportError> {
    req.write_request()
        .map_err(|e| TransportError::Serialization(Box::new(e)))
}

/// Decodes the reply to a call of method `method` of `R`'s service.
///
/// A reply that is not one the method gives, such as an error from a method
/// that cannot fail, is a [`CallError::Protocol`]: client and server disagree
/// on the service.
pub fn decode_reply<F: Format, R: CarryRequest<F>>(
    method: u32,
    wire: WireResponse<F::Body>,
) -> Result<R::Response, CallError<!>> {
    let reply = match wire {
        WireResponse::Ok(body) => Ok(body),
        WireResponse::Err(body) => Err(body),
        WireResponse::ProtocolError(msg) => return Err(CallError::Protocol(msg)),
        WireResponse::ShuttingDown => {
            return Err(CallError::Transport(TransportError::ShuttingDown));
        }
    };
    R::read_reply(method, reply).map_err(|e| match e {
        CarryError::Format(e) => CallError::Serialization(Box::new(e)),
        CarryError::UnknownMethod => CallError::Protocol(unknown_method::<R>(method)),
        // Only an error can be the wrong reply to a method, when it cannot fail.
        CarryError::WrongReply => CallError::Protocol(format!(
            "the server answered `{}`, which cannot fail, with an error, \
             so client and server disagree on the service",
            method_name::<R>(method)
        )),
    })
}

/// Decodes the argument of method `method`, or returns the reply saying why
/// it could not.
pub(crate) fn decode_request<'a, F: Format, R: ReadRequest<'a, F>>(
    method: u32,
    msg: F::Incoming<'a>,
) -> Result<R, WireResponse<F::Body>> {
    R::read_request(method, msg).map_err(|e| {
        WireResponse::ProtocolError(match e {
            ReadRequestError::Format(e) => format!(
                "could not decode the arguments of {} method #{method} ({}): {e}",
                R::SERVICE,
                method_name::<R>(method),
            ),
            ReadRequestError::UnknownMethod => unknown_method::<R>(method),
        })
    })
}

/// The name of method `method` of `R`'s service, or the reply saying it has
/// no such method.
pub(crate) fn check_method<R: ServiceRequest, B>(
    method: u32,
) -> Result<&'static str, WireResponse<B>> {
    usize::try_from(method)
        .ok()
        .and_then(|i| R::METHODS.get(i))
        .copied()
        .ok_or_else(|| WireResponse::ProtocolError(unknown_method::<R>(method)))
}

/// Encodes a dispatcher's reply to method `method`. If it cannot be encoded,
/// the reply is a [`WireResponse::ProtocolError`] saying so.
pub(crate) fn encode_reply<F: Format, R: CarryRequest<F>>(
    method: u32,
    resp: R::Response,
) -> WireResponse<F::Body> {
    match R::write_reply(method, resp) {
        Ok(Ok(body)) => WireResponse::Ok(body),
        Ok(Err(body)) => WireResponse::Err(body),
        Err(CarryError::Format(e)) => {
            WireResponse::ProtocolError(format!("could not encode the reply: {e}"))
        }
        Err(CarryError::WrongReply | CarryError::UnknownMethod) => {
            WireResponse::ProtocolError(wrong_reply::<R>(method))
        }
    }
}

fn unknown_method<R: ServiceRequest>(method: u32) -> String {
    format!(
        "{} has no method #{method}; it has {}",
        R::SERVICE,
        R::METHODS.len()
    )
}

fn wrong_reply<R: ServiceRequest>(method: u32) -> String {
    format!(
        "the server did not answer `{}` with its reply",
        method_name::<R>(method)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Carry, CarryFrom, Direct, ServiceRequest};

    /// A service with one method that can fail and one that cannot.
    enum Req {
        Div(u32),
        Ping,
    }

    enum Resp {
        Div(Result<u32, String>),
        Ping(()),
    }

    impl ServiceRequest for Req {
        const SERVICE: &'static str = "Calc";
        const METHODS: &'static [&'static str] = &["div", "ping"];
        type Response = Resp;

        fn method_index(&self) -> u32 {
            match self {
                Self::Div(_) => 0,
                Self::Ping => 1,
            }
        }
    }

    impl<F: Format> CarryRequest<F> for Req
    where
        u32: Carry<F>,
        String: Carry<F>,
        (): Carry<F>,
    {
        fn write_request(self) -> Result<F::Body, F::Error> {
            match self {
                Self::Div(n) => F::encode(n),
                Self::Ping => F::encode(()),
            }
        }

        fn write_reply(
            method: u32,
            reply: Resp,
        ) -> Result<Result<F::Body, F::Body>, CarryError<F::Error>> {
            let written = match (method, reply) {
                (0, Resp::Div(Ok(n))) => F::encode(n).map(Ok),
                (0, Resp::Div(Err(e))) => F::encode(e).map(Err),
                (1, Resp::Ping(())) => F::encode(()).map(Ok),
                _ => return Err(CarryError::WrongReply),
            };
            written.map_err(CarryError::Format)
        }

        fn read_reply(
            method: u32,
            reply: Result<F::Body, F::Body>,
        ) -> Result<Resp, CarryError<F::Error>> {
            let read = match (method, reply) {
                (0, Ok(body)) => F::decode(body).map(|n| Resp::Div(Ok(n))),
                (0, Err(body)) => F::decode(body).map(|e| Resp::Div(Err(e))),
                (1, Ok(body)) => F::decode(body).map(Resp::Ping),
                (1, Err(_)) => return Err(CarryError::WrongReply),
                _ => return Err(CarryError::UnknownMethod),
            };
            read.map_err(CarryError::Format)
        }
    }

    impl<F: Format> ReadRequest<'_, F> for Req
    where
        u32: Carry<F>,
        String: Carry<F>,
        (): Carry<F>,
    {
        fn read_request(
            method: u32,
            msg: F::Incoming<'_>,
        ) -> Result<Self, ReadRequestError<F::Error>> {
            match method {
                0 => CarryFrom::read(msg).map(Self::Div),
                1 => CarryFrom::read(msg).map(|()| Self::Ping),
                _ => return Err(ReadRequestError::UnknownMethod),
            }
            .map_err(ReadRequestError::Format)
        }
    }

    /// Reads the argument of method `method` from `body`.
    fn decode_request_body(
        method: u32,
        mut body: Box<dyn std::any::Any + Send>,
    ) -> Result<Req, WireResponse<Box<dyn std::any::Any + Send>>> {
        decode_request::<Direct, Req>(method, Direct::incoming(&mut body, &()))
    }

    #[test]
    fn replies_round_trip() {
        let wire = encode_reply::<Direct, Req>(0, Resp::Div(Err("by zero".into())));
        assert!(matches!(wire, WireResponse::Err(_)));
        let Resp::Div(Err(e)) = decode_reply::<Direct, Req>(0, wire).unwrap() else {
            panic!("expected the error back");
        };
        assert_eq!(e, "by zero");
    }

    #[test]
    fn an_error_from_a_method_that_cannot_fail_is_a_protocol_error() {
        let wire = WireResponse::Err(Direct::encode(()).unwrap());
        assert!(matches!(
            decode_reply::<Direct, Req>(1, wire),
            Err(CallError::Protocol(msg)) if msg.starts_with("the server answered `ping`, which cannot fail")
        ));
    }

    #[test]
    fn a_reply_of_the_wrong_type_is_a_serialization_error() {
        let wire = WireResponse::Ok(Direct::encode("not a u32").unwrap());
        assert!(matches!(
            decode_reply::<Direct, Req>(0, wire),
            Err(CallError::Serialization(_))
        ));
    }

    #[test]
    fn another_methods_reply_is_refused_by_the_server() {
        let wire = encode_reply::<Direct, Req>(1, Resp::Div(Ok(1)));
        assert!(matches!(
            wire,
            WireResponse::ProtocolError(msg) if msg == "the server did not answer `ping` with its reply"
        ));
    }

    #[test]
    fn protocol_error_reaches_the_client() {
        let wire = WireResponse::ProtocolError("boom".into());
        assert!(matches!(
            decode_reply::<Direct, Req>(0, wire),
            Err(CallError::Protocol(msg)) if msg == "boom"
        ));
    }

    #[test]
    fn shutting_down_is_a_transport_error() {
        assert!(matches!(
            decode_reply::<Direct, Req>(0, WireResponse::ShuttingDown),
            Err(CallError::Transport(TransportError::ShuttingDown))
        ));
    }

    #[test]
    fn an_unknown_method_names_how_many_there_are() {
        let Err(WireResponse::ProtocolError(msg)) =
            decode_request_body(5, Direct::encode(()).unwrap())
        else {
            panic!("expected a protocol error");
        };
        assert_eq!(msg, "Calc has no method #5; it has 2");
    }

    #[test]
    fn an_undecodable_argument_names_its_method() {
        let Err(WireResponse::ProtocolError(msg)) =
            decode_request_body(0, Direct::encode("x").unwrap())
        else {
            panic!("expected a protocol error");
        };
        assert!(
            msg.starts_with("could not decode the arguments of Calc method #0 (div): "),
            "got {msg:?}"
        );
    }
}
