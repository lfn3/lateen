//! The encoding of requests and replies.
//!
//! A call's argument is encoded with [`encode_request`], and its
//! [`WireResponse`] read with [`EncodedReply`](crate::EncodedReply). An
//! [`EncodedTransport`](crate::EncodedTransport) gets both from its
//! [`Transport`](crate::Transport) impl, and
//! [`Dispatchers::admit`](crate::Dispatchers::admit) decodes the request and
//! encodes the reply on the server. Use these directly to call a service from
//! a transport of your own that implements `Transport`.
//!
//! A [`ReadRequest`] reads each method's request with [`read_call`].

use crate::{
    CarryFrom, Format, TransportError, WireResponse,
    method::{CarryMethod, Method, ReplyTo},
    transport::{ReadRequest, ReadRequestError, Response, ServiceRequest, WriteReply, method_name},
};

/// Encodes the argument of a call to `M` as the body of a
/// [`RequestItem`](crate::frame::RequestItem). Its method's index, for the
/// item's header, is [`M::INDEX`](Method::INDEX).
///
/// Fails with [`TransportError::Serialization`] if the format cannot write
/// the argument.
pub fn encode_request<F: Format, M: CarryMethod<F>>(
    arg: M::Arg<'_>,
) -> Result<F::Body, TransportError> {
    M::write_arg(arg).map_err(|e| TransportError::Serialization(Box::new(e)))
}

/// Reads the argument of a request to `M` from `msg`, with the [`ReplyTo`]
/// that answers it: what a [`ReadRequest`] returns for the method's index.
pub fn read_call<'a, F: Format, M: Method>(
    msg: F::Incoming<'a>,
) -> Result<(M::Arg<'a>, ReplyTo<M>), F::Error>
where
    M::Arg<'a>: CarryFrom<'a, F>,
{
    let arg = <M::Arg<'a> as CarryFrom<'a, F>>::read(msg)?;
    Ok((arg, ReplyTo::new()))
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

/// Encodes a dispatcher's reply. If it cannot be encoded, the reply is a
/// [`WireResponse::ProtocolError`] saying so.
pub(crate) fn encode_reply<F: Format, R: WriteReply<F>>(
    resp: Response<'_, R>,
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
    use crate::{
        CallError, Carry, CarryReply, Direct, EncodedReply, Outcome, OwnedReply, ReadReplyError,
        method::{read_infallible, read_outcome, write_infallible, write_outcome},
    };

    type AnyBody = Box<dyn std::any::Any + Send>;

    /// Reads the reply to `M` from `wire`, as a client does.
    fn decode_reply<M: CarryReply<Direct> + OwnedReply>(
        wire: WireResponse<AnyBody>,
    ) -> Result<Result<M::Owned, M::Err>, CallError<!>> {
        let mut reply = EncodedReply::<M, Direct>::from_wire(wire)?;
        Ok(reply.read()?.map(M::owned))
    }

    /// A service with one method that can fail and one that cannot.
    enum Req {
        Div(u32, ReplyTo<Div>),
        Ping(ReplyTo<Ping>),
    }

    enum Resp {
        Div(Outcome<'static, Div>),
        Ping(Outcome<'static, Ping>),
    }

    struct Div;
    struct Ping;

    impl Method for Div {
        const NAME: &'static str = "div";
        const INDEX: u32 = 0;
        type Request = Req;
        type Arg<'a> = u32;
        type Ok<'r> = u32;
        type Err = String;

        fn wrap<'r>(outcome: Outcome<'r, Self>) -> Resp
        where
            Self: 'r,
        {
            Resp::Div(outcome)
        }

        fn shorten<'a: 'b, 'b>(ok: &'b u32) -> &'b u32 {
            ok
        }
    }

    impl Method for Ping {
        const NAME: &'static str = "ping";
        const INDEX: u32 = 1;
        type Request = Req;
        type Arg<'a> = ();
        type Ok<'r> = ();
        type Err = !;

        fn wrap<'r>(outcome: Outcome<'r, Self>) -> Resp
        where
            Self: 'r,
        {
            Resp::Ping(outcome)
        }

        fn shorten<'a: 'b, 'b>(ok: &'b ()) -> &'b () {
            ok
        }
    }

    impl OwnedReply for Div {
        type Owned = u32;

        fn owned(ok: u32) -> u32 {
            ok
        }
    }

    impl OwnedReply for Ping {
        type Owned = ();

        fn owned(ok: ()) {
            ok
        }
    }

    impl<F: Format> CarryReply<F> for Div
    where
        u32: Carry<F>,
        String: Carry<F>,
    {
        fn write_reply(outcome: Outcome<'_, Self>) -> Result<Result<F::Body, F::Body>, F::Error> {
            write_outcome::<F, _, _>(outcome)
        }

        fn read_reply<'r>(
            reply: Result<F::Incoming<'r>, F::Incoming<'r>>,
        ) -> Result<Outcome<'r, Self>, ReadReplyError<F::Error>>
        where
            Self: 'r,
        {
            read_outcome::<F, _, _>(reply)
        }
    }

    impl<F: Format> CarryReply<F> for Ping
    where
        (): Carry<F>,
    {
        fn write_reply(outcome: Outcome<'_, Self>) -> Result<Result<F::Body, F::Body>, F::Error> {
            write_infallible::<F, _>(outcome)
        }

        fn read_reply<'r>(
            reply: Result<F::Incoming<'r>, F::Incoming<'r>>,
        ) -> Result<Outcome<'r, Self>, ReadReplyError<F::Error>>
        where
            Self: 'r,
        {
            read_infallible::<F, _>(reply)
        }
    }

    impl ServiceRequest for Req {
        const SERVICE: &'static str = "Calc";
        const METHODS: &'static [&'static str] = &["div", "ping"];
        type Response<'r> = Resp;
    }

    impl<F: Format> WriteReply<F> for Req
    where
        u32: Carry<F>,
        String: Carry<F>,
        (): Carry<F>,
    {
        fn write_reply(reply: Resp) -> Result<Result<F::Body, F::Body>, F::Error> {
            match reply {
                Resp::Div(outcome) => <Div as CarryReply<F>>::write_reply(outcome),
                Resp::Ping(outcome) => <Ping as CarryReply<F>>::write_reply(outcome),
            }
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
                Div::INDEX => read_call::<F, Div>(msg).map(|(n, reply)| Self::Div(n, reply)),
                Ping::INDEX => read_call::<F, Ping>(msg).map(|((), reply)| Self::Ping(reply)),
                _ => return Err(ReadRequestError::UnknownMethod),
            }
            .map_err(ReadRequestError::Format)
        }
    }

    /// Reads the argument of method `method` from `body`.
    fn decode_request_body(method: u32, mut body: AnyBody) -> Result<Req, WireResponse<AnyBody>> {
        decode_request::<Direct, Req>(method, Direct::incoming(&mut body, &()))
    }

    #[test]
    fn replies_round_trip() {
        let wire = encode_reply::<Direct, Req>(Resp::Div(Err("by zero".into())));
        assert!(matches!(wire, WireResponse::Err(_)));
        let Err(e) = decode_reply::<Div>(wire).unwrap() else {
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
        assert!(matches!(decode_reply::<Div>(wire), Ok(Ok(3))));
    }

    #[test]
    fn an_error_from_a_method_that_cannot_fail_is_a_protocol_error() {
        let wire = WireResponse::Err(Direct::encode(()).unwrap());
        assert!(matches!(
            decode_reply::<Ping>(wire),
            Err(CallError::Protocol(msg)) if msg.starts_with("the server answered `ping`, which cannot fail")
        ));
    }

    #[test]
    fn a_reply_of_the_wrong_type_is_a_serialization_error() {
        let wire = WireResponse::Ok(Direct::encode("not a u32").unwrap());
        assert!(matches!(
            decode_reply::<Div>(wire),
            Err(CallError::Serialization(_))
        ));
    }

    #[test]
    fn protocol_error_reaches_the_client() {
        let wire = WireResponse::ProtocolError("boom".into());
        assert!(matches!(
            decode_reply::<Div>(wire),
            Err(CallError::Protocol(msg)) if msg == "boom"
        ));
    }

    #[test]
    fn shutting_down_is_a_transport_error() {
        assert!(matches!(
            decode_reply::<Div>(WireResponse::ShuttingDown),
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
