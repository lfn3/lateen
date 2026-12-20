//! The [`Postcard`] format for the [`rpc`](https://github.com/lfn3/rust-messaging)
//! crate, which carries any type that implements serde's `Serialize` and
//! `DeserializeOwned`. Depend on `rpc` rather than on this crate: it
//! re-exports `Postcard` behind its default `serde` feature.

use rpc_core::{Carry, Encodes, Format, FormatId};
use serde::{Serialize, de::DeserializeOwned};

/// Messages encoded with [postcard](https://docs.rs/postcard): compact, and
/// carrying any serde type. Every message is copied in and out of its frame.
///
/// Postcard isn't self-describing, so client and server must agree on each
/// message's type. A body with bytes left over after its value is refused,
/// as the one sign postcard leaves that they don't.
pub enum Postcard {}

/// Why a value could not be written or read with [`Postcard`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PostcardError {
    #[error(transparent)]
    Postcard(#[from] postcard::Error),
    /// The body held more than one value: the sender encoded another type.
    #[error("{0} bytes left over, so client and server disagree on the message's type")]
    LeftOver(usize),
}

impl Format for Postcard {
    const ID: FormatId = FormatId::portable("postcard");
    type Incoming<'a> = &'a [u8];
    type Outgoing<'a> = &'a mut Vec<u8>;
    type Error = PostcardError;
    type Body = Vec<u8>;

    fn encode<T: Carry<Self>>(value: T) -> Result<Vec<u8>, PostcardError> {
        let mut body = Vec::new();
        T::write(value, &mut body)?;
        Ok(body)
    }

    fn decode<T: Carry<Self>>(body: Vec<u8>) -> Result<T, PostcardError> {
        T::read(&body)
    }
}

impl<T: Serialize + DeserializeOwned> Encodes<T> for Postcard {
    fn write(value: T, out: &mut Vec<u8>) -> Result<(), PostcardError> {
        *out = postcard::to_extend(&value, std::mem::take(out))?;
        Ok(())
    }

    fn read(msg: &[u8]) -> Result<T, PostcardError> {
        let (value, rest) = postcard::take_from_bytes(msg)?;
        match rest.len() {
            0 => Ok(value),
            n => Err(PostcardError::LeftOver(n)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Serializer;

    #[test]
    fn values_round_trip() {
        let body = Postcard::encode((7u32, String::from("x"))).unwrap();
        let read: (u32, String) = Postcard::decode(body).unwrap();
        assert_eq!(read, (7, "x".to_string()));
    }

    #[test]
    fn bytes_left_over_are_refused() {
        let body = Postcard::encode((7u32, 8u32)).unwrap();
        let err = Postcard::decode::<u32>(body).unwrap_err();
        assert!(matches!(err, PostcardError::LeftOver(1)), "got {err:?}");
    }

    #[test]
    fn a_truncated_body_is_refused() {
        let err = Postcard::decode::<String>(vec![5, b'a']).unwrap_err();
        assert!(matches!(err, PostcardError::Postcard(_)), "got {err:?}");
    }

    /// A value postcard refuses to encode: it reports an error from
    /// `Serialize` itself.
    struct Unencodable;

    impl Serialize for Unencodable {
        fn serialize<S: Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("refused"))
        }
    }

    impl<'de> serde::Deserialize<'de> for Unencodable {
        fn deserialize<D: serde::Deserializer<'de>>(_: D) -> Result<Self, D::Error> {
            Ok(Self)
        }
    }

    #[test]
    fn a_value_that_refuses_to_serialize_is_an_error() {
        assert!(Postcard::encode(Unencodable).is_err());
    }
}
