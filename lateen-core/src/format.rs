//! Wire formats: how a message is written to and read from a frame body.
//!
//! Each transport uses one [`Format`], and a service runs over it if its
//! message types [`Carry`] that format. Messages themselves name no format.

use crate::hello::FormatId;
use crate::reply::Holds;
use std::{any::Any, convert::Infallible, fmt, marker::PhantomData};

/// A way of writing messages into frame bodies and reading them back.
///
/// A transport and the server it talks to use the same format. Implement
/// [`Encodes`] for each type the format can carry.
pub trait Format: Sized + Send + Sync + 'static {
    /// What the format is on the wire. Peers check that theirs match when
    /// they connect (see [`hello`](crate::hello)).
    const ID: FormatId;

    /// A received message, as the format reads it. Values read from it may
    /// borrow from it for `'a`.
    type Incoming<'a>;

    /// Where an outgoing message is written.
    // A GAT, so a later format can write into a buffer the transport lends.
    type Outgoing<'a>;

    /// Why a message could not be written or read.
    type Error: std::error::Error + Send + Sync + 'static;

    /// One encoded message, owned: the body of a frame.
    // Each format implements `Holds` for its own body: a blanket impl over
    // the projection would overlap, to coherence, every transport's own.
    type Body: Holds<Self>;

    /// Memory that values read from a body may borrow besides the body
    /// itself, kept as long as they are.
    type Scratch: Default + Send + 'static;

    /// Writes `value` into a new body.
    fn encode<'a, T: CarryFrom<'a, Self>>(value: T) -> Result<Self::Body, Self::Error>;

    /// The message held in `body`, ready to read, using `scratch` for any
    /// memory reading it needs.
    ///
    /// Read a body once: a format that moves values, such as [`Direct`],
    /// takes the value out of it.
    fn incoming<'a>(body: &'a mut Self::Body, scratch: &'a Self::Scratch) -> Self::Incoming<'a>;

    /// Reads a `T` from `body`. It may borrow from `body` and `scratch`.
    fn read_body<'a, T: CarryFrom<'a, Self>>(
        body: &'a mut Self::Body,
        scratch: &'a Self::Scratch,
    ) -> Result<T, Self::Error> {
        T::read(Self::incoming(body, scratch))
    }

    /// Reads an owned `T` from `body`.
    fn decode<T: Carry<Self>>(mut body: Self::Body) -> Result<T, Self::Error> {
        let scratch = Self::Scratch::default();
        Self::read_body(&mut body, &scratch)
    }
}

/// A format that can carry values of type `T`, read from messages borrowed
/// for `'a`.
///
/// Implement this, rather than [`CarryFrom`], to teach a format a type:
/// `CarryFrom` follows from it. Implement it for every `'a` when `T`
/// borrows nothing from the message, and for `T`'s own lifetime when it
/// does (`Encodes<'a, Order<'a>>`).
// `CarryFrom` can't be implemented directly by a format's crate for every
// `T` (`impl<T> CarryFrom<'_, Postcard> for T` breaks the orphan rule), so
// formats implement this and `CarryFrom` is blanket-implemented over it.
pub trait Encodes<'a, T>: Format {
    /// Writes `value` to `out`.
    fn write(value: T, out: Self::Outgoing<'_>) -> Result<(), Self::Error>;

    /// Reads a value from `msg`.
    fn read(msg: Self::Incoming<'a>) -> Result<T, Self::Error>;
}

/// A type that format `F` can carry, read from a message borrowed for `'a`:
/// a method's argument, its result or its error.
///
/// Every type `F` [`Encodes`] implements this. One that borrows nothing from
/// the message implements it for every `'a`, which is [`Carry`].
pub trait CarryFrom<'a, F: Format>: Sized {
    /// Writes `value` to `out`.
    // No `self` receiver: this is implemented for nearly every type, so a
    // method would shadow other `write` methods (`RwLock::write`, say)
    // wherever `CarryFrom` is in scope.
    fn write(value: Self, out: F::Outgoing<'_>) -> Result<(), F::Error>;

    /// Reads a value from `msg`.
    fn read(msg: F::Incoming<'a>) -> Result<Self, F::Error>;
}

impl<'a, T, F: Encodes<'a, T>> CarryFrom<'a, F> for T {
    fn write(value: Self, out: F::Outgoing<'_>) -> Result<(), F::Error> {
        F::write(value, out)
    }

    fn read(msg: F::Incoming<'a>) -> Result<Self, F::Error> {
        F::read(msg)
    }
}

/// A type that format `F` can carry and that borrows nothing from the
/// message it is read from: [`CarryFrom`] for every lifetime.
///
/// A client of a portable service needs each of its types to carry the
/// transport's format: arguments with `CarryFrom`, and results and errors,
/// which are owned, with `Carry`.
pub trait Carry<F: Format>: for<'a> CarryFrom<'a, F> {}

impl<F: Format, T: for<'a> CarryFrom<'a, F>> Carry<F> for T {}

/// The format of in-process transports, which move values rather than
/// encode them. It carries any `Send + 'static` type, so it suits local
/// services (`#[rpc(local)]`) as well as portable ones, but no frame of it
/// can leave the process. Values that borrow, such as `Order<'a>`, can't be
/// moved this way.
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
    type Scratch = ();

    fn encode<'a, T: CarryFrom<'a, Self>>(value: T) -> Result<Self::Body, WrongType> {
        let mut body: Self::Body = Box::new(());
        T::write(value, &mut body)?;
        Ok(body)
    }

    fn incoming<'a>(body: &'a mut Self::Body, (): &'a ()) -> Self::Incoming<'a> {
        std::mem::replace(body, Box::new(()))
    }
}

impl Holds<Direct> for Box<dyn Any + Send> {
    fn incoming<'a>(&'a mut self, scratch: &'a ()) -> Box<dyn Any + Send> {
        Direct::incoming(self, scratch)
    }
}

impl<T: Send + 'static> Encodes<'_, T> for Direct {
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
/// that `#[derive(lateen::Flat)]` or `#[derive(lateen::Fixed)]`, along with
/// numbers, strings, lists and the other types that implement
/// [`flat::Flat`](crate::flat::Flat).
///
/// Values read can borrow from the frame they arrived in, as `Order<'a>`
/// does: strings and lists of fixed-size items point into its bytes, and
/// lists of other items are built in memory kept with it.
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
/// Values are read as copies; to borrow one in place as `&'a T`, use
/// [`Flat`].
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
            type Incoming<'a> = crate::flat::Input<'a>;
            type Outgoing<'a> = &'a mut Vec<u8>;
            type Error = crate::flat::FlatError;
            type Body = Vec<u8>;
            type Scratch = crate::flat::Scratch;

            fn encode<'a, T: CarryFrom<'a, Self>>(value: T) -> Result<Vec<u8>, Self::Error> {
                let mut body = Vec::new();
                T::write(value, &mut body)?;
                Ok(body)
            }

            fn incoming<'a>(
                body: &'a mut Vec<u8>,
                scratch: &'a crate::flat::Scratch,
            ) -> crate::flat::Input<'a> {
                crate::flat::Input::new(body, scratch)
            }
        }
    };
}

flat_format!(Flat<L>, L);
flat_format!(Fixed);

impl<L: crate::flat::Limits> Holds<Flat<L>> for Vec<u8> {
    fn incoming<'a>(&'a mut self, scratch: &'a crate::flat::Scratch) -> crate::flat::Input<'a> {
        Flat::<L>::incoming(self, scratch)
    }
}

impl Holds<Fixed> for Vec<u8> {
    fn incoming<'a>(&'a mut self, scratch: &'a crate::flat::Scratch) -> crate::flat::Input<'a> {
        Fixed::incoming(self, scratch)
    }
}

impl<'a, L: crate::flat::Limits, T: crate::flat::Flat<'a>> Encodes<'a, T> for Flat<L> {
    fn write(value: T, out: &mut Vec<u8>) -> Result<(), crate::flat::FlatError> {
        *out = crate::flat::to_vec(&value)?;
        Ok(())
    }

    fn read(msg: crate::flat::Input<'a>) -> Result<T, crate::flat::FlatError> {
        msg.read_with(L::LIMITS)
    }
}

// Owned values only: also reading `&'a T` would take a second blanket impl,
// which overlaps this one if a reference is ever `Fixed`.
impl<T: crate::flat::Fixed> Encodes<'_, T> for Fixed {
    fn write(value: T, out: &mut Vec<u8>) -> Result<(), crate::flat::FlatError> {
        *out = crate::flat::to_vec(&value)?;
        Ok(())
    }

    fn read(msg: crate::flat::Input<'_>) -> Result<T, crate::flat::FlatError> {
        msg.read_with(crate::flat::ReadLimits::DEFAULT)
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
    type Scratch = ();

    fn encode<'a, T: CarryFrom<'a, Self>>(value: T) -> Result<Vec<u8>, std::io::Error> {
        let mut body = Vec::new();
        T::write(value, &mut body)?;
        Ok(body)
    }

    fn incoming<'a>(body: &'a mut Vec<u8>, (): &'a ()) -> &'a [u8] {
        body
    }
}

#[cfg(test)]
impl Holds<Bytes> for Vec<u8> {
    fn incoming<'a>(&'a mut self, scratch: &'a ()) -> &'a [u8] {
        Bytes::incoming(self, scratch)
    }
}

#[cfg(test)]
impl Encodes<'_, Vec<u8>> for Bytes {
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
    use zerocopy::IntoBytes as _;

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

    /// `CarryFrom` is in scope here (`use super::*`), and other `write`
    /// methods still resolve to their own.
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

    /// A body that starts aligned is read where it is.
    #[test]
    fn flat_reads_an_aligned_body_in_place() {
        type F = Flat<crate::flat::DefaultLimits>;
        let mut body = F::encode(("name", &[1u64, 2][..])).unwrap();
        // Vecs come from the global allocator, which aligns them at least
        // this far on every platform tested.
        assert_eq!(body.as_ptr().addr() % crate::flat::ALIGN, 0);
        let range = body.as_ptr_range();
        let scratch = crate::flat::Scratch::new();
        let (name, ns): (&str, &[u64]) = F::read_body(&mut body, &scratch).unwrap();
        assert_eq!((name, ns), ("name", &[1, 2][..]));
        assert!(range.contains(&name.as_ptr()));
        assert!(range.contains(&ns.as_ptr().cast()));
    }

    /// A body that doesn't start aligned is copied once to memory that does,
    /// so fields that need alignment can still be borrowed.
    #[test]
    fn flat_realigns_a_misaligned_body() {
        let bytes = crate::flat::to_vec(&&[7u64, 8][..]).unwrap();
        let mut words = vec![0u128; bytes.len().div_ceil(16) + 1];
        let buf = &mut words.as_mut_bytes()[1..=bytes.len()];
        buf.copy_from_slice(&bytes);
        let scratch = crate::flat::Scratch::new();
        let input = crate::flat::Input::new(buf, &scratch);
        assert_eq!(input.bytes().as_ptr().addr() % crate::flat::ALIGN, 0);
        let ns: &[u64] = input.read_with(crate::flat::ReadLimits::DEFAULT).unwrap();
        assert_eq!(ns, &[7, 8]);
    }
}
