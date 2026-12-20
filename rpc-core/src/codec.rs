//! The encoding of requests and replies.
//!
//! A call's argument is encoded with [`encode_request`], and the service's
//! [`WireResponse`] decoded with [`decode_reply`]. An
//! [`EncodedTransport`](crate::EncodedTransport) gets both from its
//! [`Transport`](crate::Transport) impl, and
//! [`Dispatchers::admit`](crate::Dispatchers::admit) decodes the request and
//! encodes the reply on the server. Use these directly to call a service from
//! a transport of your own that implements `Transport`.

use crate::{
    CallError, CarryFrom, Format, TransportError, WireResponse,
    transport::{
        CarryError, CarryMethod, CarryReply, ErrOf, Method, OkOf, ReadRequest, ReplyTo,
        ServiceRequest, WriteReply, method_name,
    },
};

/// Encodes the argument of a call to method `M` as the body of a
/// [`RequestItem`](crate::frame::RequestItem), whose header holds
/// [`M::SERVICE`](Method::SERVICE) and [`M::INDEX`](Method::INDEX).
pub fn encode_request<'a, F: Format, M: CarryMethod<F>>(
    arg: M::Arg<'a>,
) -> Result<F::Body, CallError<ErrOf<M>>> {
    M::write_arg(arg).map_err(|e| CallError::Serialization(Box::new(e)))
}

/// Decodes the reply to a call to method `M`: the handler's error is
/// [`CallError::Service`].
///
/// A reply that is not one the method gives, an error from a method that
/// cannot fail, is a [`CallError::Protocol`]: client and server disagree on
/// the service.
pub fn decode_reply<F: Format, M: CarryReply<F>>(
    wire: WireResponse<F::Body>,
) -> Result<OkOf<M>, CallError<ErrOf<M>>> {
    let reply = match wire {
        WireResponse::Ok(body) => Ok(body),
        WireResponse::Err(body) => Err(body),
        WireResponse::ProtocolError(msg) => return Err(CallError::Protocol(msg)),
        WireResponse::ShuttingDown => {
            return Err(CallError::Transport(TransportError::ShuttingDown));
        }
    };
    match M::read_reply(reply) {
        Ok(reply) => reply.map_err(CallError::Service),
        Err(CarryError::Format(e)) => Err(CallError::Serialization(Box::new(e))),
        // Only an error can be the wrong reply to a method, when it cannot fail.
        Err(CarryError::WrongReply | CarryError::UnknownMethod) => {
            Err(CallError::Protocol(format!(
                "the server answered `{}`, which cannot fail, with an error, \
                 so client and server disagree on the service",
                M::NAME
            )))
        }
    }
}

/// Reads the argument of a request to method `M` from `msg`, with the
/// [`ReplyTo`] that answers it. A [`ReadRequest`] reads each method's
/// requests with this.
pub fn read_call<'a, F: Format, M: Method>(
    msg: F::Incoming<'a>,
) -> Result<(M::Arg<'a>, ReplyTo<M>), F::Error>
where
    M::Arg<'a>: CarryFrom<'a, F>,
{
    CarryFrom::read(msg).map(|arg| (arg, ReplyTo::new()))
}

/// Decodes the argument of method `method`, or returns the reply saying why
/// it could not.
pub(crate) fn decode_request<'a, F: Format, R: ReadRequest<'a, F>>(
    method: u32,
    msg: F::Incoming<'a>,
) -> Result<R, WireResponse<F::Body>> {
    R::read_request(method, msg).map_err(|e| {
        WireResponse::ProtocolError(match e {
            CarryError::Format(e) => format!(
                "could not decode the arguments of {} method #{method} ({}): {e}",
                R::SERVICE,
                method_name::<R>(method),
            ),
            CarryError::UnknownMethod | CarryError::WrongReply => unknown_method::<R>(method),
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

/// Encodes a dispatcher's reply. If it cannot be encoded, the reply is a
/// [`WireResponse::ProtocolError`] saying so.
pub(crate) fn encode_reply<F: Format, R: WriteReply<F>>(
    resp: R::Response,
) -> WireResponse<F::Body> {
    match R::write_reply(resp) {
        Ok(Ok(body)) => WireResponse::Ok(body),
        Ok(Err(body)) => WireResponse::Err(body),
        Err(e) => WireResponse::ProtocolError(format!("could not encode the reply: {e}")),
    }
}

fn unknown_method<R: ServiceRequest>(method: u32) -> String {
    format!(
        "{} has no method #{method}; it has {}",
        R::SERVICE,
        R::METHODS.len()
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CanFail, CannotFail, Carry, Direct, Outcome, ServiceRequest};

    /// A service with one method that can fail and one that cannot.
    enum Req {
        Div(u32, ReplyTo<Div>),
        Ping(ReplyTo<Ping>),
    }

    enum Resp {
        Div(Outcome<Div>),
        Ping(Outcome<Ping>),
    }

    struct Div;
    struct Ping;

    impl Method for Div {
        const SERVICE: &'static str = "Calc";
        const NAME: &'static str = "div";
        const INDEX: u32 = 0;
        type Arg<'a> = u32;
        type Returns = CanFail<u32, String>;
        type Response = Resp;

        fn wrap(reply: Outcome<Self>) -> Resp {
            Resp::Div(reply)
        }
    }

    impl Method for Ping {
        const SERVICE: &'static str = "Calc";
        const NAME: &'static str = "ping";
        const INDEX: u32 = 1;
        type Arg<'a> = ();
        type Returns = CannotFail<()>;
        type Response = Resp;

        fn wrap(reply: Outcome<Self>) -> Resp {
            Resp::Ping(reply)
        }
    }

    impl ServiceRequest for Req {
        const SERVICE: &'static str = "Calc";
        const METHODS: &'static [&'static str] = &["div", "ping"];
        type Response = Resp;
    }

    impl<F: Format> WriteReply<F> for Req
    where
        u32: Carry<F>,
        String: Carry<F>,
        (): Carry<F>,
    {
        fn write_reply(reply: Resp) -> Result<Result<F::Body, F::Body>, F::Error> {
            match reply {
                Resp::Div(reply) => <Div as CarryReply<F>>::write_reply(reply),
                Resp::Ping(reply) => <Ping as CarryReply<F>>::write_reply(reply),
            }
        }
    }

    impl<F: Format> ReadRequest<'_, F> for Req
    where
        u32: Carry<F>,
        String: Carry<F>,
        (): Carry<F>,
    {
        fn read_request(method: u32, msg: F::Incoming<'_>) -> Result<Self, CarryError<F::Error>> {
            match method {
                Div::INDEX => read_call::<F, Div>(msg).map(|(n, reply)| Self::Div(n, reply)),
                Ping::INDEX => read_call::<F, Ping>(msg).map(|((), reply)| Self::Ping(reply)),
                _ => return Err(CarryError::UnknownMethod),
            }
            .map_err(CarryError::Format)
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
        let wire = encode_reply::<Direct, Req>(Resp::Div(Err("by zero".into())));
        assert!(matches!(wire, WireResponse::Err(_)));
        let Err(CallError::Service(e)) = decode_reply::<Direct, Div>(wire) else {
            panic!("expected the error back");
        };
        assert_eq!(e, "by zero");
    }

    #[test]
    fn a_request_is_read_with_the_reply_to_its_method() {
        let Ok(Req::Div(n, reply)) = decode_request_body(0, Direct::encode(6u32).unwrap()) else {
            panic!("expected a request to `div`");
        };
        let wire = encode_reply::<Direct, Req>(reply.send(Ok(n / 2)).into_inner());
        assert_eq!(decode_reply::<Direct, Div>(wire).unwrap(), 3);
    }

    #[test]
    fn an_error_from_a_method_that_cannot_fail_is_a_protocol_error() {
        let wire = WireResponse::Err(Direct::encode(()).unwrap());
        assert!(matches!(
            decode_reply::<Direct, Ping>(wire),
            Err(CallError::Protocol(msg)) if msg.starts_with("the server answered `ping`, which cannot fail")
        ));
    }

    #[test]
    fn a_reply_of_the_wrong_type_is_a_serialization_error() {
        let wire = WireResponse::Ok(Direct::encode("not a u32").unwrap());
        assert!(matches!(
            decode_reply::<Direct, Div>(wire),
            Err(CallError::Serialization(_))
        ));
    }

    #[test]
    fn protocol_error_reaches_the_client() {
        let wire = WireResponse::ProtocolError("boom".into());
        assert!(matches!(
            decode_reply::<Direct, Div>(wire),
            Err(CallError::Protocol(msg)) if msg == "boom"
        ));
    }

    #[test]
    fn shutting_down_is_a_transport_error() {
        assert!(matches!(
            decode_reply::<Direct, Div>(WireResponse::ShuttingDown),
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
