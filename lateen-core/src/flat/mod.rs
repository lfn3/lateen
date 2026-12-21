//! The flat layout: messages written as one block of bytes, and read back
//! in place.
//!
//! A type implements [`Flat`] to be written in this layout, usually with
//! `#[derive(lateen::Flat)]`. Types whose size is known at compile time, such as
//! integers and `#[derive(lateen::Fixed)]` structs, implement [`Fixed`] too, and
//! can be read in place as `&T`. Borrowed fields (`&'a str`, `&'a [T]`) point
//! into the bytes they were read from.
//!
//! # Layout
//!
//! - A [`Fixed`] value is its bytes in memory, after padding to its
//!   alignment.
//! - A struct is its fixed block, then its variable fields. The fixed block
//!   holds its [`Fixed`] fields, in declaration order. Each variable field
//!   follows, in declaration order, laid out the same way, so nested data is
//!   written depth-first.
//! - A string is its length in bytes, then its bytes.
//! - A list (`&[T]`, `Vec<T>`) is its length in items, then each item.
//! - An `Option` is a list of no items or one.
//! - An enum is the index of its variant, then the variant's fields, laid out
//!   as a struct.
//! - Lengths and variant indexes are `u32`s.
//!
//! Padding is counted from the start of the message and is always zero, so a
//! value has exactly one encoding; reading refuses padding that isn't. Values
//! are in the machine's byte order. Reading a borrowed field in place needs
//! the message to start at an address aligned for it.
//!
//! Byte order, alignment and the size of `repr(C)` enum tags all depend on
//! the target. Peers check that they agree on byte order when they connect
//! (see [`hello`](crate::hello)), but nothing checks alignment, enum tags or
//! the fields of each message, so a message read on another kind of machine
//! than wrote it can still be misread without an error. Use the flat layout
//! only between peers built for the same target architecture.
//!
//! Reading refuses values nested deeper than a limit (lists and boxes within
//! one another), and messages whose lists hold more items that take no bytes,
//! such as `()`, in all than a limit or the message's length in bytes.
//! [`ReadLimits`] holds the limits; [`read_with`] and [`Reader::with_limits`]
//! take them, and the formats take them as a type that implements [`Limits`].

#[doc(hidden)]
pub mod fixed;
mod impls;

pub use fixed::Fixed;

use std::fmt;

/// A type that can be written in the [flat layout](self) and read back,
/// borrowing from the bytes it was read from for `'a`.
///
/// Derive it with `#[derive(lateen::Flat)]`. A type with a lifetime can have
/// only one, which is `'a`.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not `Flat`",
    label = "not `Flat`",
    note = "flat types are fixed-size types, strings, lists, `Option`s, `Box`es, tuples, and types that `#[derive(lateen::Flat)]`"
)]
pub trait Flat<'a>: Sized {
    /// Whether the type sits in its parent's fixed block: true only of
    /// [`Fixed`] types and references to them.
    #[doc(hidden)]
    const FIXED: bool = false;

    /// Writes `value`.
    // No `self` receiver, so this shadows no other `write` method (`Vec`'s
    // `io::Write`, say) wherever `Flat` is in scope.
    fn write(value: &Self, w: &mut Writer<'_>) -> Result<(), FlatError>;

    /// Reads a value written by [`write`](Self::write).
    fn read(r: &mut Reader<'a>) -> Result<Self, FlatError>;

    /// Writes the items of a list, after its length.
    #[doc(hidden)]
    fn write_items(items: &[Self], w: &mut Writer<'_>) -> Result<(), FlatError> {
        items.iter().try_for_each(|item| Self::write(item, w))
    }

    /// Reads `n` items of a list, borrowed for `'a`.
    // Overridden by `Fixed` types, which borrow the items in place. Others
    // end in the reader's scratch memory, which never runs destructors.
    #[doc(hidden)]
    fn read_items(r: &mut Reader<'a>, n: usize) -> Result<&'a [Self], FlatError>
    where
        Self: 'a,
    {
        const {
            assert!(
                !std::mem::needs_drop::<Self>(),
                "a borrowed list (`&'a [T]`) can't hold items that own data; use `Vec<T>`"
            )
        };
        // Read on the heap, which frees the room a list outgrows, then moved
        // to scratch at its length: scratch can't free, so a list grown there
        // would keep every room it outgrew.
        let scratch: &'a Scratch = r.scratch;
        let items = r.read_vec(n)?;
        Ok(&*scratch.0.alloc_slice_fill_iter(items))
    }
}

/// Why a value could not be written or read in the [flat layout](self).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum FlatError {
    /// The message ended before its data did.
    Truncated,
    /// Bytes were left over after the message.
    LeftOver(usize),
    /// A borrowed field needs an address aligned to this many bytes, and the
    /// buffer does not give it.
    Misaligned(usize),
    /// The bytes are not a valid value of the named type.
    Invalid(&'static str),
    /// A string's bytes are not UTF-8.
    NotUtf8,
    /// Padding bytes are not zero.
    NonZeroPadding,
    /// A string or list is longer than a `u32` can count.
    TooLong(usize),
    /// The message's lists hold more items that take no bytes, in all, than
    /// the reader accepts: [`ReadLimits::empty_items`], or as many as the
    /// message has bytes if that is more. The count is the length of the list
    /// that went past it.
    TooMany(usize),
    /// Values are nested, as lists or boxes in one another, deeper than this
    /// limit ([`ReadLimits::depth`]).
    TooDeep(usize),
    /// The value wrote more bytes than it measured, so it doesn't fit the
    /// buffer sized for it.
    Overrun,
}

impl fmt::Display for FlatError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Truncated => f.write_str("the message ends before its data does"),
            Self::LeftOver(n) => write!(
                f,
                "{n} bytes left over, so client and server disagree on the message's type"
            ),
            Self::Misaligned(align) => write!(
                f,
                "a borrowed field needs {align}-byte alignment, which the buffer does not give"
            ),
            Self::Invalid(ty) => write!(f, "the bytes are not a valid `{ty}`"),
            Self::NotUtf8 => f.write_str("a string is not UTF-8"),
            Self::NonZeroPadding => f.write_str("padding bytes are not zero"),
            Self::TooLong(n) => write!(f, "{n} items are too many for a u32 length"),
            Self::TooMany(n) => write!(
                f,
                "a list of {n} items that take no bytes goes past the limit on such items"
            ),
            Self::TooDeep(depth) => write!(f, "values are nested more than {depth} deep"),
            Self::Overrun => f.write_str("the value wrote more bytes than it measured"),
        }
    }
}

impl std::error::Error for FlatError {}

/// Where a [`Flat`] value is written: a buffer, or nowhere, to measure it.
pub struct Writer<'b> {
    // `None` while measuring.
    out: Option<&'b mut [u8]>,
    pos: usize,
}

impl Writer<'static> {
    /// A writer that only counts the bytes written.
    pub fn measuring() -> Self {
        Self { out: None, pos: 0 }
    }
}

impl<'b> Writer<'b> {
    /// A writer into `buf`, from its start.
    pub fn new(buf: &'b mut [u8]) -> Self {
        Self {
            out: Some(buf),
            pos: 0,
        }
    }

    /// The bytes written so far, padding included.
    pub fn position(&self) -> usize {
        self.pos
    }

    /// Writes zeros up to the next multiple of `align` from the start.
    pub fn pad(&mut self, align: usize) -> Result<(), FlatError> {
        let to = self.pos.next_multiple_of(align);
        self.fill(to - self.pos, |dst| dst.fill(0))
    }

    /// Writes `bytes`.
    pub fn put(&mut self, bytes: &[u8]) -> Result<(), FlatError> {
        self.fill(bytes.len(), |dst| dst.copy_from_slice(bytes))
    }

    /// Writes the length of a string or list.
    pub fn put_len(&mut self, len: usize) -> Result<(), FlatError> {
        let len = u32::try_from(len).map_err(|_| FlatError::TooLong(len))?;
        self.pad(4)?;
        self.put(&len.to_ne_bytes())
    }

    fn fill(&mut self, n: usize, f: impl FnOnce(&mut [u8])) -> Result<(), FlatError> {
        let end = self.pos.checked_add(n).ok_or(FlatError::Overrun)?;
        if let Some(out) = &mut self.out {
            f(out.get_mut(self.pos..end).ok_or(FlatError::Overrun)?);
        }
        self.pos = end;
        Ok(())
    }
}

/// Reads [`Flat`] values from a message, in the order they were written.
pub struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
    scratch: &'a Scratch,
    limits: ReadLimits,
    depth: usize,
    // Items that take no bytes left to read, across all lists.
    empty_items: usize,
}

/// How much of an untrusted message reading accepts before refusing it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadLimits {
    /// How deep values may nest, as lists or boxes in one another.
    // Reading recurses once per level, so this bounds the stack it uses.
    pub depth: usize,
    /// How many items that take no bytes, such as `()`, a message's lists may
    /// hold in all, unless the message has more bytes than this.
    // The message's length can't bound the work of reading such items. One
    // budget per message, not per list, so many short lists can't multiply it.
    pub empty_items: usize,
}

impl ReadLimits {
    /// Nesting 128 deep, and 65,536 items that take no bytes.
    pub const DEFAULT: Self = Self {
        depth: 128,
        empty_items: 1 << 16,
    };
}

impl Default for ReadLimits {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// The [`ReadLimits`] of a format, as a type, so a transport's format can
/// carry them: `InMemoryTransport::<Flat<Deep>>`.
///
/// ```
/// use lateen_core::flat::{Limits, ReadLimits};
///
/// enum Deep {}
///
/// impl Limits for Deep {
///     const LIMITS: ReadLimits = ReadLimits {
///         depth: 1024,
///         ..ReadLimits::DEFAULT
///     };
/// }
///
/// let transport = lateen_core::InMemoryTransport::<lateen_core::Flat<Deep>>::builder().build();
/// # let _ = transport;
/// ```
pub trait Limits: Send + Sync + 'static {
    /// The limits.
    const LIMITS: ReadLimits;
}

/// The limits of [`ReadLimits::DEFAULT`], which `Flat` and `Fixed` use
/// unless given others.
pub enum DefaultLimits {}

impl Limits for DefaultLimits {
    const LIMITS: ReadLimits = ReadLimits::DEFAULT;
}

impl<'a> Reader<'a> {
    /// A reader of `buf`, which builds lists of variable-size items in
    /// `scratch`, with the [default limits](ReadLimits::DEFAULT).
    pub fn new(buf: &'a [u8], scratch: &'a Scratch) -> Self {
        Self::with_limits(buf, scratch, ReadLimits::DEFAULT)
    }

    /// A reader like [`new`](Self::new)'s, with `limits`.
    pub fn with_limits(buf: &'a [u8], scratch: &'a Scratch, limits: ReadLimits) -> Self {
        Self {
            buf,
            pos: 0,
            scratch,
            limits,
            depth: 0,
            empty_items: buf.len().max(limits.empty_items),
        }
    }

    /// Runs `read` one level deeper, refusing values nested past the limit.
    fn nested<T>(
        &mut self,
        read: impl FnOnce(&mut Self) -> Result<T, FlatError>,
    ) -> Result<T, FlatError> {
        if self.depth >= self.limits.depth {
            return Err(FlatError::TooDeep(self.limits.depth));
        }
        self.depth += 1;
        let value = read(self);
        self.depth -= 1;
        value
    }

    /// How many items of a list of `n` to reserve room for.
    // `n` is untrusted, so the room is no more bytes than are left.
    fn capacity<T>(&self, n: usize) -> usize {
        n.min(self.remaining() / size_of::<T>().max(1))
    }

    /// Reads the `n` items of a list, in a `Vec` with room for no more.
    fn read_vec<T: Flat<'a>>(&mut self, n: usize) -> Result<Vec<T>, FlatError> {
        self.nested(|r| {
            let mut items = Vec::with_capacity(r.capacity::<T>(n));
            for _ in 0..n {
                if items.len() == items.capacity() {
                    // Doubles, as `push` would, but never past `n`: room for
                    // items the list doesn't have would multiply the memory
                    // of items larger in memory than on the wire.
                    items.reserve_exact(items.len().clamp(1, n - items.len()));
                }
                let start = r.pos;
                items.push(T::read(r)?);
                r.check_item(n, start)?;
            }
            Ok(items)
        })
    }

    /// Counts an item of a list of `n`, read from `start`, against the limit
    /// on items that take no bytes if it took none.
    // Only such items escape the bound the message's length puts on the work.
    fn check_item(&mut self, n: usize, start: usize) -> Result<(), FlatError> {
        if self.pos == start {
            self.empty_items = self
                .empty_items
                .checked_sub(1)
                .ok_or(FlatError::TooMany(n))?;
        }
        Ok(())
    }

    /// The bytes not yet read.
    pub fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }

    /// Skips the padding up to the next multiple of `align` from the start,
    /// refusing it unless it is zero.
    pub fn align(&mut self, align: usize) -> Result<(), FlatError> {
        let pos = self.pos.next_multiple_of(align);
        // Zero padding keeps encodings canonical, so peers that compare or
        // hash messages by their bytes agree on which are equal.
        if self.take(pos - self.pos)?.iter().all(|&b| b == 0) {
            Ok(())
        } else {
            Err(FlatError::NonZeroPadding)
        }
    }

    /// Reads the next `n` bytes.
    pub fn take(&mut self, n: usize) -> Result<&'a [u8], FlatError> {
        let end = self.pos.checked_add(n).ok_or(FlatError::Truncated)?;
        let bytes = self.buf.get(self.pos..end).ok_or(FlatError::Truncated)?;
        self.pos = end;
        Ok(bytes)
    }

    /// Reads the length of a string or list.
    pub fn take_len(&mut self) -> Result<usize, FlatError> {
        self.align(4)?;
        let bytes = self.take(4)?;
        let len = u32::from_ne_bytes(bytes.try_into().map_err(|_| FlatError::Truncated)?);
        usize::try_from(len).map_err(|_| FlatError::TooLong(usize::MAX))
    }
}

/// Memory for the lists of variable-size items that reading builds, such as
/// a `&'a [Line<'a>]` field. Values read borrow it, so it lives as long as
/// they do. Other fields need none.
///
/// Reuse one with [`reset`](Self::reset) to keep its memory.
#[derive(Default)]
pub struct Scratch(bumpalo::Bump);

impl Scratch {
    pub fn new() -> Self {
        Self::default()
    }

    /// Frees everything read into this, keeping its memory for reuse.
    pub fn reset(&mut self) {
        self.0.reset();
    }
}

impl fmt::Debug for Scratch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scratch")
            .field("allocated", &self.0.allocated_bytes())
            .finish()
    }
}

/// The alignment a received message starts at: [`Input`] copies one that
/// doesn't to memory that does. Borrowed fields aligned to more than this
/// can only be read from a buffer that happens to be.
pub const ALIGN: usize = 16;

/// A received message in the flat layout, with the scratch memory reading it
/// uses: what the `Flat` and `Fixed` formats read values from.
#[derive(Clone, Copy)]
pub struct Input<'a> {
    bytes: &'a [u8],
    scratch: &'a Scratch,
}

impl<'a> Input<'a> {
    /// The message in `bytes`. If they don't start at a multiple of
    /// [`ALIGN`], they are copied into `scratch` to one that does.
    pub fn new(bytes: &'a [u8], scratch: &'a Scratch) -> Self {
        let bytes = if bytes.as_ptr().addr().is_multiple_of(ALIGN) {
            bytes
        } else {
            let room = scratch
                .0
                .alloc_slice_fill_copy(bytes.len() + ALIGN - 1, 0u8);
            let start = room.as_ptr().align_offset(ALIGN);
            let copy = &mut room[start..start + bytes.len()];
            copy.copy_from_slice(bytes);
            &*copy
        };
        Self { bytes, scratch }
    }

    /// The message's bytes.
    pub fn bytes(&self) -> &'a [u8] {
        self.bytes
    }

    /// Reads a `T` that takes the whole message, as [`read_with`] does.
    pub fn read_with<T: Flat<'a>>(self, limits: ReadLimits) -> Result<T, FlatError> {
        read_with(self.bytes, self.scratch, limits)
    }
}

/// How many bytes `value` takes in the flat layout.
pub fn measure<'a, T: Flat<'a>>(value: &T) -> Result<usize, FlatError> {
    let mut w = Writer::measuring();
    T::write(value, &mut w)?;
    Ok(w.position())
}

/// Writes `value` to the start of `buf`, returning how many bytes it took.
/// `buf` must be at least [`measure`] long.
pub fn write<'a, T: Flat<'a>>(value: &T, buf: &mut [u8]) -> Result<usize, FlatError> {
    let mut w = Writer::new(buf);
    T::write(value, &mut w)?;
    Ok(w.position())
}

/// Writes `value` to a new `Vec`.
pub fn to_vec<'a, T: Flat<'a>>(value: &T) -> Result<Vec<u8>, FlatError> {
    let mut buf = vec![0; measure(value)?];
    write(value, &mut buf)?;
    Ok(buf)
}

/// Reads a `T` that takes all of `buf`, building any lists of variable-size
/// items in `scratch`, with the [default limits](ReadLimits::DEFAULT).
pub fn read<'a, T: Flat<'a>>(buf: &'a [u8], scratch: &'a Scratch) -> Result<T, FlatError> {
    read_with(buf, scratch, ReadLimits::DEFAULT)
}

/// Reads a `T` as [`read`] does, refusing messages past `limits`.
pub fn read_with<'a, T: Flat<'a>>(
    buf: &'a [u8],
    scratch: &'a Scratch,
    limits: ReadLimits,
) -> Result<T, FlatError> {
    let mut r = Reader::with_limits(buf, scratch, limits);
    let value = T::read(&mut r)?;
    match r.remaining() {
        0 => Ok(value),
        n => Err(FlatError::LeftOver(n)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hegel::TestCase;
    use hegel::generators as gs;
    use std::{borrow::Cow, fmt::Debug};
    use zerocopy::IntoBytes as _;

    fn round_trip<T: for<'a> Flat<'a> + PartialEq + Debug>(value: T) {
        let bytes = to_vec(&value).unwrap();
        assert_eq!(bytes.len(), measure(&value).unwrap());
        assert_eq!(read::<T>(&bytes, &Scratch::new()).unwrap(), value);
    }

    /// `bytes` in a buffer aligned for anything, so borrowed fields can be
    /// read in place.
    fn aligned(bytes: &[u8]) -> Vec<u128> {
        let mut buf = vec![0u128; bytes.len().div_ceil(16)];
        buf.as_mut_bytes()[..bytes.len()].copy_from_slice(bytes);
        buf
    }

    #[test]
    fn owned_values_round_trip() {
        round_trip(7u8);
        round_trip(-7i64);
        round_trip(1.5f64);
        round_trip(true);
        round_trip('\u{e9}');
        round_trip(());
        round_trip([1u16, 2, 3]);
        round_trip(String::from("hello"));
        round_trip(vec![1u32, 2, 3]);
        round_trip(vec![String::from("a"), String::new()]);
        round_trip(Some(3u8));
        round_trip(None::<String>);
        round_trip((1u8, String::from("x"), 2u64));
        round_trip(Box::new(9u32));
        round_trip(vec![vec![Some(1u8)], vec![], vec![None]]);
    }

    #[hegel::test]
    fn generated_values_round_trip(tc: TestCase) {
        round_trip(tc.draw(gs::vecs(gs::text())));
        round_trip(tc.draw(gs::vecs(gs::integers::<u64>())));
        round_trip(tc.draw(gs::optional(gs::integers::<i16>())));
    }

    /// Any bytes that read as a value are the bytes that value writes, so
    /// one value has one encoding. Driven by valid encodings with one byte
    /// overwritten, which get past the length and tag checks.
    #[hegel::test(test_cases = 1000)]
    fn reads_are_canonical(tc: TestCase) {
        type Mixed = (u8, Vec<(bool, u64)>, Option<String>, char);
        let value: Mixed = (
            tc.draw(gs::integers()),
            tc.draw(gs::vecs(gs::tuples2(gs::booleans(), gs::integers())).max_size(4)),
            tc.draw(gs::optional(gs::text().max_size(8))),
            tc.draw(gs::characters()),
        );
        let mut bytes = to_vec(&value).unwrap();
        let at = tc.draw(gs::integers::<usize>().max_value(bytes.len() - 1));
        bytes[at] = tc.draw(gs::integers());
        if let Ok(read) = read::<Mixed>(&bytes, &Scratch::new()) {
            assert_eq!(to_vec(&read).unwrap(), bytes);
        }
    }

    #[test]
    fn fixed_fields_come_first() {
        let bytes = to_vec(&("ab", 1u8, 2u32)).unwrap();
        let mut expected = vec![1, 0, 0, 0];
        expected.extend(2u32.to_ne_bytes());
        expected.extend(2u32.to_ne_bytes());
        expected.extend(b"ab");
        assert_eq!(bytes, expected);
    }

    #[test]
    fn borrowed_fields_point_into_the_buffer() {
        let bytes = to_vec(&("name", &[1u32, 2, 3][..])).unwrap();
        let buf = aligned(&bytes);
        let buf = &buf.as_bytes()[..bytes.len()];
        let scratch = Scratch::new();
        let (name, ns): (&str, &[u32]) = read(buf, &scratch).unwrap();
        assert_eq!((name, ns), ("name", &[1, 2, 3][..]));
        assert!(buf.as_ptr_range().contains(&name.as_ptr()));
        assert!(buf.as_ptr_range().contains(&ns.as_ptr().cast()));

        let bytes = to_vec(&("x",)).unwrap();
        let cow: (Cow<'_, str>,) = read(&bytes, &scratch).unwrap();
        assert!(matches!(cow.0, Cow::Borrowed("x")));
    }

    #[test]
    fn lists_of_variable_items_are_read_into_scratch_memory() {
        let value: &[(&str, u8)] = &[("a", 1), ("bc", 2)];
        let bytes = to_vec(&value).unwrap();
        let scratch = Scratch::new();
        let read: &[(&str, u8)] = read(&bytes, &scratch).unwrap();
        assert_eq!(read, value);
    }

    #[test]
    fn fixed_values_read_in_place() {
        let bytes = to_vec(&7u64).unwrap();
        let buf = aligned(&bytes);
        let scratch = Scratch::new();
        let n: &u64 = read(&buf.as_bytes()[..8], &scratch).unwrap();
        assert_eq!(*n, 7);
    }

    #[test]
    fn misaligned_borrows_are_refused() {
        let bytes = to_vec(&7u64).unwrap();
        let buf = aligned(&[&[0][..], &bytes].concat());
        let unaligned = &buf.as_bytes()[1..9];
        assert_eq!(
            read::<&u64>(unaligned, &Scratch::new()),
            Err(FlatError::Misaligned(8))
        );
        // A copy needs no alignment.
        assert_eq!(read::<u64>(unaligned, &Scratch::new()), Ok(7));
    }

    /// An empty list has no padding, so it reads wherever its length ends.
    #[test]
    fn empty_lists_of_aligned_items_read_in_place() {
        let bytes = to_vec(&(1u32, &[][..] as &[u64])).unwrap();
        assert_eq!(bytes.len(), 8);
        let buf = aligned(&bytes);
        let scratch = Scratch::new();
        let read: (u32, &[u64]) = read(&buf.as_bytes()[..8], &scratch).unwrap();
        assert_eq!(read, (1, &[][..]));
    }

    #[test]
    fn bad_bytes_are_refused() {
        let scratch = Scratch::new();
        assert_eq!(
            read::<bool>(&[2], &scratch),
            Err(FlatError::Invalid("bool"))
        );
        assert_eq!(read::<u32>(&[1, 2], &scratch), Err(FlatError::Truncated));
        assert_eq!(read::<u8>(&[1, 2], &scratch), Err(FlatError::LeftOver(1)));

        let mut not_utf8 = to_vec(&"ab").unwrap();
        not_utf8[4] = 0xff;
        assert_eq!(read::<String>(&not_utf8, &scratch), Err(FlatError::NotUtf8));

        // Not reserved up front, or this would exhaust memory.
        let huge = u32::MAX.to_ne_bytes();
        assert_eq!(read::<Vec<u64>>(&huge, &scratch), Err(FlatError::Truncated));
        assert_eq!(read::<&[u64]>(&huge, &scratch), Err(FlatError::Truncated));

        let mut padded = to_vec(&(1u8, 2u32)).unwrap();
        padded[1] = 1;
        assert_eq!(
            read::<(u8, u32)>(&padded, &scratch),
            Err(FlatError::NonZeroPadding)
        );

        let mut two = to_vec(&Some(1u8)).unwrap();
        two[0] = 2;
        assert_eq!(
            read::<Option<u8>>(&two, &scratch),
            Err(FlatError::Invalid("Option"))
        );
    }

    /// The most memory `read` holds at once, scratch memory included.
    fn peak_reading(read: impl FnOnce(&Scratch)) -> usize {
        crate::peak::start();
        read(&Scratch::new());
        crate::peak::stop()
    }

    /// Untrusted bytes: a list of strings, lists or options, with some bytes
    /// overwritten and perhaps cut short, or bytes of any kind.
    fn untrusted(tc: &TestCase) -> Vec<u8> {
        // Drawn first, as Hegel otherwise keeps lists short.
        let n = tc.draw(gs::integers::<usize>().max_value(2000));
        let mut bytes = match tc.draw(gs::integers::<u8>().max_value(3)) {
            0 => to_vec(&tc.draw(gs::vecs(gs::text().max_size(4)).min_size(n).max_size(n))),
            1 => to_vec(
                &tc.draw(
                    gs::vecs(gs::vecs(gs::integers::<u16>()).max_size(4))
                        .min_size(n)
                        .max_size(n),
                ),
            ),
            2 => to_vec(
                &tc.draw(
                    gs::vecs(gs::optional(gs::tuples!(
                        gs::integers::<u8>(),
                        gs::text().max_size(4)
                    )))
                    .min_size(n)
                    .max_size(n),
                ),
            ),
            _ => Ok(tc.draw(gs::binary().min_size(n).max_size(n))),
        }
        .unwrap();
        let edits = gs::vecs(gs::tuples!(gs::integers::<usize>(), gs::integers::<u8>()));
        for (at, byte) in tc.draw(edits.max_size(4)) {
            let len = bytes.len().max(1);
            if let Some(b) = bytes.get_mut(at % len) {
                *b = byte;
            }
        }
        if tc.draw(gs::booleans()) {
            bytes.truncate(tc.draw(gs::integers::<usize>().max_value(bytes.len())));
        }
        bytes
    }

    /// Reading untrusted bytes holds memory at most a constant times their
    /// length at once, plus the scratch memory's first chunk.
    #[hegel::test(test_cases = 300)]
    fn reading_untrusted_bytes_holds_memory_linear_in_their_length(tc: TestCase) {
        // Each item read here takes at least 4 bytes, and at most 24 in
        // memory (a `String`). A borrowed list's items are held twice while
        // they move to scratch memory, whose chunks may round up to twice
        // their size. Types whose items are larger in memory than on the
        // wire, such as `Option<[u8; 1024]>`, need more.
        const HELD: usize = 16;
        const FIRST_CHUNK: usize = 1024;
        let bytes = untrusted(&tc);
        let buf = aligned(&bytes);
        let bytes = &buf.as_bytes()[..bytes.len()];
        let owned = [
            peak_reading(|s| drop(read::<Vec<String>>(bytes, s))),
            peak_reading(|s| drop(read::<Vec<Vec<u16>>>(bytes, s))),
            peak_reading(|s| drop(read::<Vec<Option<Box<(u8, String)>>>>(bytes, s))),
            peak_reading(|s| drop(read::<(String, Vec<u64>, Option<Vec<String>>)>(bytes, s))),
            peak_reading(|s| drop(read::<Box<Option<Vec<Box<u32>>>>>(bytes, s))),
        ];
        let borrowed = [
            peak_reading(|s| drop(read::<&[(&str, u64)]>(bytes, s))),
            peak_reading(|s| drop(read::<&[&[u32]]>(bytes, s))),
            peak_reading(|s| drop(read::<&[Option<&str>]>(bytes, s))),
        ];
        let most = owned.iter().chain(&borrowed).copied().max().unwrap_or(0);
        #[allow(clippy::cast_precision_loss)]
        let ratio = most as f64 / (HELD * bytes.len() + FIRST_CHUNK) as f64;
        tc.target(ratio);
        assert!(
            ratio <= 1.0,
            "{} bytes held {owned:?} owned, {borrowed:?} borrowed",
            bytes.len()
        );
    }

    thread_local! {
        static EMPTY_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    /// An item that takes no bytes and counts its reads, to measure the work
    /// of reading without timing it.
    struct Counted;

    impl<'a> Flat<'a> for Counted {
        fn write(_: &Self, _: &mut Writer<'_>) -> Result<(), FlatError> {
            Ok(())
        }

        fn read(_: &mut Reader<'a>) -> Result<Self, FlatError> {
            EMPTY_READS.with(|reads| reads.set(reads.get() + 1));
            Ok(Counted)
        }
    }

    #[hegel::test]
    fn reading_is_linear_in_the_message(tc: TestCase) {
        // Lists of lists, each inner list claiming up to twice the limit.
        let lens = tc.draw(gs::vecs(gs::integers::<u32>().max_value(2 << 16)).max_size(16));
        let mut bytes = (lens.len() as u32).to_ne_bytes().to_vec();
        for len in &lens {
            bytes.extend(len.to_ne_bytes());
        }

        EMPTY_READS.with(|reads| reads.set(0));
        let _ = read::<Vec<Vec<Counted>>>(&bytes, &Scratch::new());
        let reads = EMPTY_READS.with(|reads| reads.get());
        tc.target(reads as f64 / bytes.len() as f64);
        assert!(
            reads <= bytes.len() + ReadLimits::DEFAULT.empty_items,
            "{reads} reads of a {}-byte message",
            bytes.len()
        );
    }

    #[test]
    fn a_buffer_shorter_than_measured_is_an_overrun() {
        let mut buf = [0; 5];
        assert_eq!(write(&"long", &mut buf), Err(FlatError::Overrun));
    }

    #[test]
    fn scratch_memory_is_reusable_after_reset() {
        let bytes = to_vec(&&[("a", 1u8)][..]).unwrap();
        let mut scratch = Scratch::new();
        let _: &[(&str, u8)] = read(&bytes, &scratch).unwrap();
        scratch.reset();
        let read: &[(&str, u8)] = read(&bytes, &scratch).unwrap();
        assert_eq!(read, &[("a", 1)]);
    }
}
