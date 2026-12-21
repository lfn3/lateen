//! Fixed-size types, and the reading and writing every [`Flat`] impl of one
//! shares.

use super::{Flat, FlatError, Reader, Writer};
use std::mem::{align_of, size_of};
use zerocopy::{ConvertError, Immutable, IntoBytes, KnownLayout, TryFromBytes};

/// A type with no variable-size data, whose size is known at compile time.
///
/// Derive it with `#[derive(lateen::Fixed)]`, alongside zerocopy's
/// `TryFromBytes`, `IntoBytes`, `Immutable` and `KnownLayout`, which check
/// that every byte pattern read is valid and that the type has no padding.
/// Every field must be `Fixed` too. Every fixed type is [`Flat`]: its flat
/// layout is its bytes in memory, so it can be read in place as `&T`.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not fixed-size",
    label = "not fixed-size",
    note = "fixed-size types are numbers, `bool`, `char`, `()`, arrays of them, and types that `#[derive(lateen::Fixed)]`"
)]
pub trait Fixed:
    for<'a> Flat<'a> + TryFromBytes + IntoBytes + Immutable + KnownLayout + 'static
{
    /// How many bytes the type takes.
    const SIZE: usize = size_of::<Self>();
}

fn invalid<T, A, S, V>(e: ConvertError<A, S, V>) -> FlatError {
    match e {
        ConvertError::Alignment(_) => FlatError::Misaligned(align_of::<T>()),
        ConvertError::Size(_) => FlatError::Truncated,
        ConvertError::Validity(_) => FlatError::Invalid(std::any::type_name::<T>()),
    }
}

pub fn write<T: Fixed>(value: &T, w: &mut Writer<'_>) -> Result<(), FlatError> {
    w.pad(align_of::<T>())?;
    w.put(value.as_bytes())
}

pub fn write_slice<T: Fixed>(items: &[T], w: &mut Writer<'_>) -> Result<(), FlatError> {
    // Padded as the first item would be, so an empty list has none.
    if !items.is_empty() {
        w.pad(align_of::<T>())?;
    }
    w.put(items.as_bytes())
}

/// Reads a copy, which needs no alignment.
pub fn read<T: Fixed>(r: &mut Reader<'_>) -> Result<T, FlatError> {
    r.align(align_of::<T>())?;
    T::try_read_from_bytes(r.take(size_of::<T>())?).map_err(invalid::<T, _, _, _>)
}

pub fn read_ref<'a, T: Fixed>(r: &mut Reader<'a>) -> Result<&'a T, FlatError> {
    r.align(align_of::<T>())?;
    T::try_ref_from_bytes(r.take(size_of::<T>())?).map_err(invalid::<T, _, _, _>)
}

pub fn read_slice<'a, T: Fixed>(r: &mut Reader<'a>, n: usize) -> Result<&'a [T], FlatError> {
    // An empty list has no padding, so where it ends needn't be aligned.
    if n == 0 {
        return Ok(&[]);
    }
    r.align(align_of::<T>())?;
    let len = n.checked_mul(size_of::<T>()).ok_or(FlatError::Truncated)?;
    <[T]>::try_ref_from_bytes_with_elems(r.take(len)?, n).map_err(invalid::<T, _, _, _>)
}

/// Implements [`Flat`] for a [`Fixed`] type.
macro_rules! flat_via_fixed {
    ($ty:ty) => {
        impl<'a> Flat<'a> for $ty {
            const FIXED: bool = true;

            fn write(value: &Self, w: &mut Writer<'_>) -> Result<(), FlatError> {
                write(value, w)
            }

            fn read(r: &mut Reader<'a>) -> Result<Self, FlatError> {
                read(r)
            }

            fn write_items(items: &[Self], w: &mut Writer<'_>) -> Result<(), FlatError> {
                write_slice(items, w)
            }

            fn read_items(r: &mut Reader<'a>, n: usize) -> Result<&'a [Self], FlatError>
            where
                Self: 'a,
            {
                read_slice(r, n)
            }
        }
    };
}

macro_rules! primitives {
    ($($ty:ty),* $(,)?) => {$(
        impl Fixed for $ty {}
        flat_via_fixed!($ty);
    )*};
}

// Not `usize` or `isize`, whose size depends on the machine.
primitives!(
    u8,
    u16,
    u32,
    u64,
    u128,
    i8,
    i16,
    i32,
    i64,
    i128,
    f32,
    f64,
    bool,
    char,
    ()
);

impl<T: Fixed, const N: usize> Fixed for [T; N] {}

impl<'a, T: Fixed, const N: usize> Flat<'a> for [T; N] {
    const FIXED: bool = true;

    fn write(value: &Self, w: &mut Writer<'_>) -> Result<(), FlatError> {
        write(value, w)
    }

    fn read(r: &mut Reader<'a>) -> Result<Self, FlatError> {
        read(r)
    }

    fn write_items(items: &[Self], w: &mut Writer<'_>) -> Result<(), FlatError> {
        write_slice(items, w)
    }

    fn read_items(r: &mut Reader<'a>, n: usize) -> Result<&'a [Self], FlatError>
    where
        Self: 'a,
    {
        read_slice(r, n)
    }
}

/// A fixed-size value read in place.
impl<'a, T: Fixed> Flat<'a> for &'a T {
    const FIXED: bool = true;

    fn write(value: &Self, w: &mut Writer<'_>) -> Result<(), FlatError> {
        write(*value, w)
    }

    fn read(r: &mut Reader<'a>) -> Result<Self, FlatError> {
        read_ref(r)
    }
}
