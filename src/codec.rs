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
use serde::{
    Serialize,
    de::{self, DeserializeOwned},
};
use std::fmt;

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

/// The variant names of `T`, if it deserializes as an enum, in the order of
/// their indexes on the wire.
pub(crate) fn enum_variants<T: DeserializeOwned>() -> Option<&'static [&'static str]> {
    let mut probe = VariantsProbe(None);
    // Fails by design: the probe stops `T` at its first request for data.
    let _ = T::deserialize(&mut probe);
    probe.0
}

/// A deserializer that holds no data and records the variants of an enum
/// asked of it.
struct VariantsProbe(Option<&'static [&'static str]>);

impl<'de> de::Deserializer<'de> for &mut VariantsProbe {
    type Error = ProbeStopped;

    fn deserialize_any<V: de::Visitor<'de>>(self, _: V) -> Result<V::Value, ProbeStopped> {
        Err(ProbeStopped)
    }

    fn deserialize_enum<V: de::Visitor<'de>>(
        self,
        _name: &'static str,
        variants: &'static [&'static str],
        _: V,
    ) -> Result<V::Value, ProbeStopped> {
        self.0 = Some(variants);
        Err(ProbeStopped)
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf option unit unit_struct newtype_struct seq tuple
        tuple_struct map struct identifier ignored_any
    }
}

#[derive(Debug)]
struct ProbeStopped;

impl fmt::Display for ProbeStopped {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the variants probe holds no data")
    }
}

impl std::error::Error for ProbeStopped {}

impl de::Error for ProbeStopped {
    fn custom<T: fmt::Display>(_: T) -> Self {
        ProbeStopped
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
    fn enum_variants_lists_an_enums_variants_in_order() {
        #[derive(serde::Deserialize)]
        #[allow(dead_code)]
        enum Methods {
            First(u32),
            Second,
        }
        assert_eq!(enum_variants::<Methods>(), Some(&["First", "Second"][..]));
    }

    #[test]
    fn enum_variants_of_a_non_enum_is_none() {
        assert_eq!(enum_variants::<(u32, String)>(), None);
    }

    #[test]
    fn unencodable_request_is_a_serialization_error() {
        assert!(matches!(
            encode_request(&Unencodable),
            Err(CallError::Serialization(_))
        ));
    }
}
