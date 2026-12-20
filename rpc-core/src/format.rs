//! Wire formats: how a message is written to and read from a frame body.
//!
//! Each transport uses one [`Format`], and a service runs over it if its
//! message types [`Carry`] that format. Messages themselves name no format.

use crate::hello::FormatId;
use std::{any::Any, convert::Infallible, fmt, marker::PhantomData};

/// A way of writing messages into frame bodies and reading them back.
///
/// A transport and the server it talks to use the same format. Implement
/// [`Encodes`] for each type the format can carry.
pub trait Format: Sized + Send + Sync + 'static {
    /// What the format is on the wire. Peers check that theirs match when
    /// they connect (see [`hello`](crate::hello)).
    const ID: FormatId;

    /// A received message, as the format reads it.
    // A GAT, so a later format can borrow it from the transport's buffer.
    type Incoming<'a>;

    /// Where an outgoing message is written.
    // A GAT, so a later format can write into a buffer the transport lends.
    type Outgoing<'a>;

    /// Why a message could not be written or read.
    type Error: std::error::Error + Send + Sync + 'static;

    /// One encoded message, owned: the body of a frame.
    type Body: Send + 'static;

    /// Writes `value` into a new body.
    fn encode<T: Carry<Self>>(value: T) -> Result<Self::Body, Self::Error>;

    /// Reads a `T` from `body`.
    fn decode<T: Carry<Self>>(body: Self::Body) -> Result<T, Self::Error>;
}

/// A format that can carry values of type `T`.
///
/// Implement this, rather than [`Carry`], to teach a format a type: `Carry`
/// follows from it.
// `Carry` can't be implemented directly by a format's crate for every `T`
// (`impl<T> Carry<Postcard> for T` breaks the orphan rule), so formats
// implement this and `Carry` is blanket-implemented over it.
pub trait Encodes<T>: Format {
    /// Writes `value` to `out`.
    fn write(value: T, out: Self::Outgoing<'_>) -> Result<(), Self::Error>;

    /// Reads a value from `msg`.
    fn read(msg: Self::Incoming<'_>) -> Result<T, Self::Error>;
}

/// A type that format `F` can carry: a method's argument, its result or its
/// error.
///
/// Every type `F` [`Encodes`] implements this. A client of a portable
/// service needs each of its types to carry the transport's format.
pub trait Carry<F: Format>: Sized {
    /// Writes `value` to `out`.
    // No `self` receiver: this is implemented for nearly every type, so a
    // method would shadow other `write` methods (`RwLock::write`, say)
    // wherever `Carry` is in scope.
    fn write(value: Self, out: F::Outgoing<'_>) -> Result<(), F::Error>;

    /// Reads a value from `msg`.
    fn read(msg: F::Incoming<'_>) -> Result<Self, F::Error>;
}

impl<T, F: Encodes<T>> Carry<F> for T {
    fn write(value: Self, out: F::Outgoing<'_>) -> Result<(), F::Error> {
        F::write(value, out)
    }

    fn read(msg: F::Incoming<'_>) -> Result<Self, F::Error> {
        F::read(msg)
    }
}

/// The format of in-process transports, which move values rather than
/// encode them. It carries any `Send + 'static` type, so it suits local
/// services (`#[rpc(local)]`) as well as portable ones, but no frame of it
/// can leave the process.
///
/// Use it with [`DirectTransport`](crate::DirectTransport), or in tests with
/// [`InMemoryTransport`](crate::InMemoryTransport):
/// `InMemoryTransport::<Direct>::builder()`.
pub enum Direct {}

/// A [`Direct`] body that held a value of another type than the one read.
#[derive(Debug)]
pub struct WrongType {
    expected: &'static str,
}

impl fmt::Display for WrongType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the message was not a {}", self.expected)
    }
}

impl std::error::Error for WrongType {}

impl Format for Direct {
    const ID: FormatId = FormatId::native("direct");
    type Incoming<'a> = Box<dyn Any + Send>;
    type Outgoing<'a> = &'a mut Box<dyn Any + Send>;
    type Error = WrongType;
    type Body = Box<dyn Any + Send>;

    fn encode<T: Carry<Self>>(value: T) -> Result<Self::Body, WrongType> {
        let mut body: Self::Body = Box::new(());
        T::write(value, &mut body)?;
        Ok(body)
    }

    fn decode<T: Carry<Self>>(body: Self::Body) -> Result<T, WrongType> {
        T::read(body)
    }
}

impl<T: Send + 'static> Encodes<T> for Direct {
    fn write(value: T, out: &mut Box<dyn Any + Send>) -> Result<(), WrongType> {
        *out = Box::new(value);
        Ok(())
    }

    fn read(msg: Box<dyn Any + Send>) -> Result<T, WrongType> {
        msg.downcast().map(|value| *value).map_err(|_| WrongType {
            expected: std::any::type_name::<T>(),
        })
    }
}

/// Messages in the [flat layout](crate::flat): each is one block of bytes,
/// with variable-size data after its fixed-size fields. It carries types
/// that `#[derive(rpc::Flat)]` or `#[derive(rpc::Fixed)]`, along with
/// numbers, strings, lists and the other types that implement
/// [`flat::Flat`](crate::flat::Flat).
///
/// For now, messages are read into owned values, so they can't borrow
/// fields from the frame.
///
/// Values are in the machine's byte order and alignment. Peers check when
/// they connect that they use this format and the same byte order, but not
/// that they agree on alignment, the size of enum tags or the layout of each
/// message: use it only between peers built for the same target
/// architecture, from the same message definitions.
///
/// Reading refuses messages past the [read limits](crate::flat::ReadLimits)
/// of `L`, the [defaults](crate::flat::DefaultLimits) unless given another
/// [`Limits`](crate::flat::Limits) type: `InMemoryTransport::<Flat<Deep>>`.
pub struct Flat<L = crate::flat::DefaultLimits>(Infallible, PhantomData<fn() -> L>);

/// Messages that are [`Fixed`](crate::flat::Fixed): no variable-size data,
/// and a size known at compile time. Use it in place of [`Flat`] to require
/// that every message is fixed-size; a message's bytes are the same in both.
///
/// It is the same format as [`Flat`] to the [peer check](crate::hello), so
/// a `Fixed` client can call a `Flat` server, and the reverse, and the same
/// caveat holds: use it only between peers built for the same target
/// architecture. It has no [read limits](crate::flat::ReadLimits): a
/// fixed-size message holds no lists or boxes.
pub enum Fixed {}

macro_rules! flat_format {
    ($format:ty $(, $l:ident)?) => {
        impl$(<$l: crate::flat::Limits>)? Format for $format {
            // Shared by `Flat`, whatever its limits, and `Fixed`: their bytes
            // are the same.
            const ID: FormatId = FormatId::native("flat");
            type Incoming<'a> = &'a [u8];
            type Outgoing<'a> = &'a mut Vec<u8>;
            type Error = crate::flat::FlatError;
            type Body = Vec<u8>;

            fn encode<T: Carry<Self>>(value: T) -> Result<Vec<u8>, Self::Error> {
                let mut body = Vec::new();
                T::write(value, &mut body)?;
                Ok(body)
            }

            fn decode<T: Carry<Self>>(body: Vec<u8>) -> Result<T, Self::Error> {
                T::read(&body)
            }
        }
    };
}

flat_format!(Flat<L>, L);
flat_format!(Fixed);

// Owned values only until frames can lend their bytes to a handler.
impl<L: crate::flat::Limits, T: for<'a> crate::flat::Flat<'a>> Encodes<T> for Flat<L> {
    fn write(value: T, out: &mut Vec<u8>) -> Result<(), crate::flat::FlatError> {
        *out = crate::flat::to_vec(&value)?;
        Ok(())
    }

    fn read(msg: &[u8]) -> Result<T, crate::flat::FlatError> {
        crate::flat::read_with(msg, &crate::flat::Scratch::new(), L::LIMITS)
    }
}

impl<T: crate::flat::Fixed> Encodes<T> for Fixed {
    fn write(value: T, out: &mut Vec<u8>) -> Result<(), crate::flat::FlatError> {
        *out = crate::flat::to_vec(&value)?;
        Ok(())
    }

    fn read(msg: &[u8]) -> Result<T, crate::flat::FlatError> {
        crate::flat::read(msg, &crate::flat::Scratch::new())
    }
}

/// A format for tests whose bodies are bytes, written as they are.
#[cfg(test)]
pub(crate) enum Bytes {}

#[cfg(test)]
impl Format for Bytes {
    const ID: FormatId = FormatId::portable("test-bytes");
    type Incoming<'a> = &'a [u8];
    type Outgoing<'a> = &'a mut Vec<u8>;
    type Error = std::io::Error;
    type Body = Vec<u8>;

    fn encode<T: Carry<Self>>(value: T) -> Result<Vec<u8>, std::io::Error> {
        let mut body = Vec::new();
        T::write(value, &mut body)?;
        Ok(body)
    }

    fn decode<T: Carry<Self>>(body: Vec<u8>) -> Result<T, std::io::Error> {
        T::read(&body)
    }
}

#[cfg(test)]
impl Encodes<Vec<u8>> for Bytes {
    fn write(value: Vec<u8>, out: &mut Vec<u8>) -> Result<(), std::io::Error> {
        out.extend(value);
        Ok(())
    }

    fn read(msg: &[u8]) -> Result<Vec<u8>, std::io::Error> {
        Ok(msg.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn direct_moves_values() {
        let body = Direct::encode(String::from("moved")).unwrap();
        assert_eq!(Direct::decode::<String>(body).unwrap(), "moved");
    }

    #[test]
    fn direct_refuses_another_type() {
        let body = Direct::encode(7u32).unwrap();
        let err = Direct::decode::<String>(body).unwrap_err();
        assert!(err.to_string().contains("String"), "got {err}");
    }

    /// `Carry` is in scope here (`use super::*`), and other `write` methods
    /// still resolve to their own.
    #[test]
    fn carry_shadows_no_write_methods() {
        let lock = std::sync::RwLock::new(1);
        *lock.write().unwrap() = 2;
        let mut out = Vec::new();
        std::io::Write::write_all(&mut out, b"x").unwrap();
        let mut buf = Vec::new();
        {
            use std::io::Write as _;
            assert_eq!(buf.write(b"y").unwrap(), 1);
        }
        assert_eq!(
            (*lock.read().unwrap(), out, buf),
            (2, b"x".to_vec(), b"y".to_vec())
        );
    }

    /// Values that can't leave the process, such as channels, are fine.
    #[test]
    fn direct_carries_non_data_types() {
        let (tx, rx) = std::sync::mpsc::channel::<u8>();
        let body = Direct::encode(tx).unwrap();
        let tx: std::sync::mpsc::Sender<u8> = Direct::decode(body).unwrap();
        tx.send(1).unwrap();
        assert_eq!(rx.recv().unwrap(), 1);
    }
}
