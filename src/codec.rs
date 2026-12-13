//! The encoding the serializing transports use, for a [`Transport`] that sends
//! calls itself.
//!
//! Such a transport encodes the request with [`encode_request`], has the
//! service answer it with a [`WireResponse`], and decodes that with
//! [`decode_reply`]. [`MultiplexedTransport`](crate::MultiplexedTransport)
//! does all of this already; carrying its frames over a new channel only needs
//! an [`RpcSink`](crate::RpcSink) and an [`RpcSource`](crate::RpcSource).
//!
//! [`Transport`]: crate::Transport

use crate::{CallError, TransportError, WireResponse};
use serde::{Serialize, de::DeserializeOwned};

/// Encodes a request as the payload of a [`RequestFrame`](crate::frame::RequestFrame).
pub fn encode_request<Req>(req: &Req) -> Result<Vec<u8>, CallError<!>>
where
    Req: Serialize + ?Sized,
{
    postcard::to_allocvec(req).map_err(CallError::Serialization)
}

/// Decodes a service's reply.
///
/// A reply with bytes left over is a [`CallError::Protocol`]: client and
/// server disagree on its type.
pub fn decode_reply<Resp>(wire: WireResponse) -> Result<Resp, CallError<!>>
where
    Resp: DeserializeOwned,
{
    match wire {
        WireResponse::Ok(bytes) => match decode_whole(&bytes) {
            Ok(reply) => Ok(reply),
            Err(Undecodable::Invalid(e)) => Err(CallError::Serialization(e)),
            Err(Undecodable::LeftOver(n)) => Err(CallError::Protocol(format!(
                "the reply had {n} bytes left over, so client and server disagree on its type"
            ))),
        },
        WireResponse::ProtocolError(msg) => Err(CallError::Protocol(msg)),
        WireResponse::ShuttingDown => Err(CallError::Transport(TransportError::ShuttingDown)),
    }
}

pub(crate) enum Undecodable {
    Invalid(postcard::Error),
    LeftOver(usize),
}

/// Decodes all of `bytes` as one `T`.
// Postcard isn't self-describing, so a sender with a different `T` can
// produce bytes that decode as the wrong value. Left-over bytes are the one
// sign of that it leaves.
pub(crate) fn decode_whole<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, Undecodable> {
    let (value, rest) = postcard::take_from_bytes(bytes).map_err(Undecodable::Invalid)?;
    match rest.len() {
        0 => Ok(value),
        n => Err(Undecodable::LeftOver(n)),
    }
}

/// Encodes a dispatcher's reply. If it cannot be encoded, the reply is a
/// [`WireResponse::ProtocolError`] saying so.
pub(crate) fn encode_reply<Resp: Serialize>(resp: &Resp) -> WireResponse {
    match postcard::to_allocvec(resp) {
        Ok(bytes) => WireResponse::Ok(bytes),
        Err(e) => WireResponse::ProtocolError(format!("could not encode the reply: {e}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Serializer;

    /// A value postcard refuses to encode: it reports an error from
    /// `Serialize` itself.
    struct Unencodable;

    impl Serialize for Unencodable {
        fn serialize<S: Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("refused"))
        }
    }

    #[test]
    fn reply_round_trips() {
        let wire = encode_reply(&(7u32, "x"));
        let decoded: (u32, String) = decode_reply(wire).unwrap();
        assert_eq!(decoded, (7, "x".to_string()));
    }

    #[test]
    fn reply_with_bytes_left_over_is_a_protocol_error() {
        let wire = encode_reply(&(7u32, 8u32));
        assert!(matches!(
            decode_reply::<u32>(wire),
            Err(CallError::Protocol(msg)) if msg.contains("1 bytes left over")
        ));
    }

    #[test]
    fn protocol_error_reaches_the_client() {
        let wire = WireResponse::ProtocolError("boom".into());
        assert!(matches!(
            decode_reply::<u32>(wire),
            Err(CallError::Protocol(msg)) if msg == "boom"
        ));
    }

    #[test]
    fn shutting_down_is_a_transport_error() {
        assert!(matches!(
            decode_reply::<u32>(WireResponse::ShuttingDown),
            Err(CallError::Transport(TransportError::ShuttingDown))
        ));
    }

    #[test]
    fn unencodable_reply_is_a_protocol_error() {
        assert!(matches!(
            encode_reply(&Unencodable),
            WireResponse::ProtocolError(_)
        ));
    }

    #[test]
    fn unencodable_request_is_a_serialization_error() {
        assert!(matches!(
            encode_request(&Unencodable),
            Err(CallError::Serialization(_))
        ));
    }
}
