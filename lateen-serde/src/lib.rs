//! The [`Postcard`] format for the [`lateen`](https://github.com/lfn3/lateen)
//! crate, which carries any type that implements serde's `Serialize` and
//! `DeserializeOwned`. Depend on `lateen` rather than on this crate: it
//! re-exports `Postcard` behind its default `serde` feature.

use lateen_core::{CarryFrom, Encodes, Format, FormatId, Holds};
use serde::{Deserialize, Serialize};

/// Messages encoded with [postcard](https://docs.rs/postcard): compact, and
/// carrying any serde type. Every message is copied in and out of its frame,
/// except fields that serde borrows (`&'a str`, or `#[serde(borrow)]`),
/// which point into it.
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
    type Scratch = ();

    fn encode<'a, T: CarryFrom<'a, Self>>(value: T) -> Result<Vec<u8>, PostcardError> {
        let mut body = Vec::new();
        T::write(value, &mut body)?;
        Ok(body)
    }

    fn incoming<'a>(body: &'a mut Vec<u8>, (): &'a ()) -> &'a [u8] {
        body
    }
}

impl Holds<Postcard> for Vec<u8> {
    fn incoming<'a>(&'a mut self, scratch: &'a ()) -> &'a [u8] {
        Postcard::incoming(self, scratch)
    }
}

impl<'a, T: Serialize + Deserialize<'a>> Encodes<'a, T> for Postcard {
    fn write(value: T, out: &mut Vec<u8>) -> Result<(), PostcardError> {
        *out = postcard::to_extend(&value, std::mem::take(out))?;
        Ok(())
    }

    fn read(msg: &'a [u8]) -> Result<T, PostcardError> {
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

    mod properties {
        use super::*;
        use hegel::DefaultGenerator as DeriveGenerator;
        use hegel::TestCase;
        use hegel::generators::{self as gs, DefaultGenerator, PrintableGenerator};
        use serde::de::DeserializeOwned;
        use std::fmt::Debug;

        #[derive(DeriveGenerator, Serialize, Deserialize, Debug, Clone, PartialEq)]
        struct Order {
            id: u64,
            customer: String,
            lines: Vec<Line>,
            note: Option<String>,
            urgent: bool,
            status: Status,
        }

        #[derive(DeriveGenerator, Serialize, Deserialize, Debug, Clone, PartialEq)]
        struct Line {
            sku: u32,
            quantity: i16,
            code: char,
        }

        #[derive(DeriveGenerator, Serialize, Deserialize, Debug, Clone, PartialEq)]
        enum Status {
            Open,
            Held(String),
            Shipped { at: i64, tracking: Vec<u8> },
        }

        /// Checks that a generated `T` survives a round trip, and that its
        /// body with bytes appended is refused as [`PostcardError::LeftOver`].
        fn check<T>(tc: &TestCase)
        where
            T: DefaultGenerator + Serialize + DeserializeOwned + Clone + PartialEq + Debug,
            T::Generator: PrintableGenerator<T>,
        {
            let value: T = tc.draw(gs::default::<T>());
            let body = Postcard::encode(value.clone()).unwrap();
            assert_eq!(Postcard::decode::<T>(body.clone()).unwrap(), value);

            let extra = tc.draw(gs::vecs(gs::integers::<u8>()).min_size(1).max_size(16));
            let n = extra.len();
            let mut longer = body;
            longer.extend(extra);
            match Postcard::decode::<T>(longer) {
                Err(PostcardError::LeftOver(left)) => assert_eq!(left, n),
                other => panic!("expected LeftOver({n}), got {other:?}"),
            }
        }

        #[hegel::test]
        fn values_round_trip_and_extra_bytes_are_left_over(tc: TestCase) {
            // One type per case, so shrinking reports the simplest that fails.
            match tc.draw(gs::integers::<u8>().max_value(7)) {
                0 => check::<u8>(&tc),
                1 => check::<i64>(&tc),
                2 => check::<u128>(&tc),
                3 => check::<String>(&tc),
                4 => check::<Vec<u16>>(&tc),
                5 => check::<Option<(bool, char)>>(&tc),
                6 => check::<Status>(&tc),
                _ => check::<Order>(&tc),
            }
        }
    }
}
