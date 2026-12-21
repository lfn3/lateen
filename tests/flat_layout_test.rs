//! Properties of the flat layout over generated nested messages: round trips,
//! the layout identities the docs state, owned and borrowed twins, and
//! writing into lent buffers.
//!
//! The identities pin the layout for peers that are not this crate, and catch
//! drift between the `write_items`/`read_items` fast paths and the default
//! ones.

use hegel::TestCase;
use hegel::generators::{self as gs, Generator, PrintableGenerator};
use lateen::Format;
use lateen::flat::{self, FlatError, Scratch};
use std::{borrow::Cow, fmt::Debug};
use zerocopy::{Immutable, IntoBytes, KnownLayout, TryFromBytes};

// ── Types ─────────────────────────────────────────────────────────────────────

// Fixed types of alignments 1, 2, 8 and (with `u128`) 16, so padding shows.

#[derive(
    TryFromBytes, IntoBytes, Immutable, KnownLayout, lateen::Fixed, Clone, Copy, Debug, PartialEq,
)]
#[repr(C)]
pub struct Tick {
    pub instrument: u32,
    pub qty: u32,
    pub price: i64,
}

#[derive(
    TryFromBytes, IntoBytes, Immutable, KnownLayout, lateen::Fixed, Clone, Copy, Debug, PartialEq,
)]
#[repr(C)]
pub struct Pair {
    pub a: u16,
    pub b: u16,
}

#[derive(
    TryFromBytes, IntoBytes, Immutable, KnownLayout, lateen::Fixed, Clone, Copy, Debug, PartialEq,
)]
#[repr(u8)]
pub enum Side {
    Buy = 1,
    Sell = 2,
}

/// A message holding every kind of flat value, nested in one another.
#[derive(lateen::Flat, Clone, Debug, PartialEq)]
pub enum Node {
    Byte(u8),
    Tick(Tick),
    Pair(Pair),
    Wide(u128),
    Text(String),
    Ticks(Vec<Tick>),
    List(Vec<Node>),
    Maybe(Option<Box<Node>>),
    Boxed(Box<Node>),
    Labelled {
        tag: u16,
        child: Box<Node>,
        side: Side,
    },
    Record(Record),
}

#[derive(lateen::Flat, Clone, Debug, PartialEq)]
pub struct Record {
    pub id: u64,
    pub name: String,
    pub child: Box<Node>,
    pub flag: bool,
}

/// [`Node`] with each part swapped for one the docs say is laid out the same:
/// `Option<T>` as a `Vec<T>` of at most one, `Box<T>` as `T`, a struct as a
/// tuple, and a list of fixed items as one of boxed items, which writes and
/// reads them one at a time rather than as a block.
#[derive(lateen::Flat, Clone, Debug, PartialEq)]
pub enum Mirror {
    Byte(u8),
    Tick(Tick),
    Pair(Pair),
    Wide(u128),
    Text(String),
    Ticks(Vec<Box<Tick>>),
    List(Vec<Mirror>),
    Maybe(Vec<Mirror>),
    Boxed(Box<Box<Mirror>>),
    Labelled((u16, Box<Mirror>, Side)),
    Record((u64, String, Box<Mirror>, bool)),
}

fn mirror(node: &Node) -> Mirror {
    match node {
        Node::Byte(b) => Mirror::Byte(*b),
        Node::Tick(t) => Mirror::Tick(*t),
        Node::Pair(p) => Mirror::Pair(*p),
        Node::Wide(w) => Mirror::Wide(*w),
        Node::Text(s) => Mirror::Text(s.clone()),
        Node::Ticks(ts) => Mirror::Ticks(ts.iter().copied().map(Box::new).collect()),
        Node::List(ns) => Mirror::List(ns.iter().map(mirror).collect()),
        Node::Maybe(n) => Mirror::Maybe(n.iter().map(|n| mirror(n)).collect()),
        Node::Boxed(n) => Mirror::Boxed(Box::new(Box::new(mirror(n)))),
        Node::Labelled { tag, child, side } => {
            Mirror::Labelled((*tag, Box::new(mirror(child)), *side))
        }
        Node::Record(r) => {
            Mirror::Record((r.id, r.name.clone(), Box::new(mirror(&r.child)), r.flag))
        }
    }
}

/// The fields of a three-field tuple, as a derived struct.
#[derive(lateen::Flat, Clone, Debug, PartialEq)]
pub struct Three<A, B, C> {
    pub a: A,
    pub b: B,
    pub c: C,
}

/// A message that borrows from its bytes, and its owned twin.
#[derive(lateen::Flat, Clone, Debug, PartialEq)]
pub struct Order<'a> {
    pub id: u64,
    pub customer: &'a str,
    pub ticks: &'a [Tick],
    pub lines: &'a [Line<'a>],
    pub wide: &'a u128,
    pub tags: Cow<'a, [u16]>,
    pub note: Cow<'a, str>,
}

#[derive(lateen::Flat, Clone, Debug, PartialEq)]
pub struct Line<'a> {
    pub sku: &'a str,
    pub notes: Option<&'a str>,
    pub pairs: &'a [Pair],
}

#[derive(lateen::Flat, Clone, Debug, PartialEq)]
pub struct OwnedOrder {
    pub id: u64,
    pub customer: String,
    pub ticks: Vec<Tick>,
    pub lines: Vec<OwnedLine>,
    pub wide: u128,
    pub tags: Vec<u16>,
    pub note: String,
}

#[derive(lateen::Flat, Clone, Debug, PartialEq)]
pub struct OwnedLine {
    pub sku: String,
    pub notes: Option<String>,
    pub pairs: Vec<Pair>,
}

impl OwnedOrder {
    /// The order, borrowing from this one, given room for its lines.
    fn borrow<'a>(&'a self, lines: &'a mut Vec<Line<'a>>) -> Order<'a> {
        lines.extend(self.lines.iter().map(|l| Line {
            sku: &l.sku,
            notes: l.notes.as_deref(),
            pairs: &l.pairs,
        }));
        Order {
            id: self.id,
            customer: &self.customer,
            ticks: &self.ticks,
            lines,
            wide: &self.wide,
            tags: Cow::Borrowed(&self.tags),
            note: Cow::Borrowed(&self.note),
        }
    }

    fn matches(&self, order: &Order<'_>) -> bool {
        self.id == order.id
            && self.customer == order.customer
            && self.ticks == order.ticks
            && self.lines.len() == order.lines.len()
            && self
                .lines
                .iter()
                .zip(order.lines)
                .all(|(o, b)| o.sku == b.sku && o.notes.as_deref() == b.notes && o.pairs == b.pairs)
            && self.wide == *order.wide
            && self.tags == *order.tags
            && self.note == order.note
    }
}

// ── Generators ────────────────────────────────────────────────────────────────

fn ticks() -> impl PrintableGenerator<Tick> {
    gs::tuples!(
        gs::integers::<u32>(),
        gs::integers::<u32>(),
        gs::integers::<i64>()
    )
    .map(|(instrument, qty, price)| Tick {
        instrument,
        qty,
        price,
    })
}

fn pairs() -> impl PrintableGenerator<Pair> {
    gs::tuples!(gs::integers::<u16>(), gs::integers::<u16>()).map(|(a, b)| Pair { a, b })
}

fn sides() -> impl PrintableGenerator<Side> {
    gs::sampled_from(vec![Side::Buy, Side::Sell])
}

fn nodes() -> impl PrintableGenerator<Node> {
    let leaves = hegel::one_of!(
        gs::integers::<u8>().map(Node::Byte),
        ticks().map(Node::Tick),
        pairs().map(Node::Pair),
        gs::integers::<u128>().map(Node::Wide),
        gs::text().max_size(8).map(Node::Text),
        gs::vecs(ticks()).max_size(3).map(Node::Ticks),
        gs::just(Node::List(vec![])),
        gs::just(Node::Maybe(None)),
    );
    gs::recursive(leaves, |sub| {
        hegel::one_of!(
            gs::vecs(sub.clone()).max_size(4).map(Node::List),
            sub.clone().map(|n| Node::Maybe(Some(Box::new(n)))),
            sub.clone().map(|n| Node::Boxed(Box::new(n))),
            gs::tuples!(gs::integers::<u16>(), sub.clone(), sides()).map(|(tag, child, side)| {
                Node::Labelled {
                    tag,
                    child: Box::new(child),
                    side,
                }
            }),
            gs::tuples!(
                gs::integers::<u64>(),
                gs::text().max_size(8),
                sub,
                gs::booleans()
            )
            .map(|(id, name, child, flag)| {
                Node::Record(Record {
                    id,
                    name,
                    child: Box::new(child),
                    flag,
                })
            }),
        )
    })
    .max_leaves(24)
}

fn owned_orders() -> impl PrintableGenerator<OwnedOrder> {
    let lines = gs::tuples!(
        gs::text().max_size(8),
        gs::optional(gs::text().max_size(8)),
        gs::vecs(pairs()).max_size(3)
    )
    .map(|(sku, notes, pairs)| OwnedLine { sku, notes, pairs });
    gs::tuples!(
        gs::tuples!(gs::integers::<u64>(), gs::text().max_size(8)),
        gs::vecs(ticks()).max_size(3),
        gs::vecs(lines).max_size(3),
        gs::integers::<u128>(),
        gs::vecs(gs::integers::<u16>()).max_size(5),
        gs::text().max_size(8)
    )
    .map(
        |((id, customer), ticks, lines, wide, tags, note)| OwnedOrder {
            id,
            customer,
            ticks,
            lines,
            wide,
            tags,
            note,
        },
    )
}

// ── Helpers ───────────────────────────────────────────────────────────────────

/// Room for `len` bytes at `offset` into a buffer aligned for anything.
fn backing(offset: usize, len: usize) -> Vec<u128> {
    vec![0u128; (offset + len).div_ceil(16)]
}

/// `bytes` copied to an address aligned for anything.
fn aligned(bytes: &[u8]) -> Vec<u128> {
    let mut buf = backing(0, bytes.len());
    buf.as_mut_bytes()[..bytes.len()].copy_from_slice(bytes);
    buf
}

fn to_vec<'a, T: flat::Flat<'a>>(value: &T) -> Vec<u8> {
    flat::to_vec(value).unwrap()
}

fn read<'a, T: flat::Flat<'a>>(bytes: &'a [u8], scratch: &'a Scratch) -> T {
    flat::read(bytes, scratch).unwrap()
}

fn within(buf: &[u8], p: *const u8) -> bool {
    buf.as_ptr_range().contains(&p)
}

// ── Round trip and measure ────────────────────────────────────────────────────

#[hegel::test]
fn nested_messages_round_trip(tc: TestCase) {
    let node = tc.draw(nodes());
    let bytes = to_vec(&node);
    assert_eq!(flat::measure(&node), Ok(bytes.len()));
    assert_eq!(read::<Node>(&bytes, &Scratch::new()), node);

    let m = mirror(&node);
    let bytes = to_vec(&m);
    assert_eq!(flat::measure(&m), Ok(bytes.len()));
    assert_eq!(read::<Mirror>(&bytes, &Scratch::new()), m);
}

// ── Layout identities ─────────────────────────────────────────────────────────

/// Every identity at once, at every depth: a message and its mirror have the
/// same bytes, and each reads the other's.
#[hegel::test]
fn a_mirrored_message_has_the_same_bytes(tc: TestCase) {
    let node = tc.draw(nodes());
    let m = mirror(&node);
    let bytes = to_vec(&node);
    assert_eq!(to_vec(&m), bytes);
    let scratch = Scratch::new();
    assert_eq!(read::<Mirror>(&bytes, &scratch), m);
    assert_eq!(read::<Node>(&bytes, &scratch), node);
}

#[hegel::test]
fn an_option_is_a_list_of_at_most_one(tc: TestCase) {
    let node = tc.draw(gs::optional(nodes()));
    let list: Vec<Node> = node.iter().cloned().collect();
    let bytes = to_vec(&node);
    assert_eq!(to_vec(&list), bytes);
    assert_eq!(read::<Vec<Node>>(&bytes, &Scratch::new()), list);

    // A longer list is no `Option`.
    let more = tc.draw(gs::vecs(nodes()).min_size(2).max_size(3));
    assert_eq!(
        flat::read::<Option<Node>>(&to_vec(&more), &Scratch::new()),
        Err(FlatError::Invalid("Option"))
    );
}

#[hegel::test]
fn a_box_is_its_value(tc: TestCase) {
    let node = tc.draw(nodes());
    let bytes = to_vec(&node);
    assert_eq!(to_vec(&Box::new(node.clone())), bytes);
    assert_eq!(to_vec(&Box::new(Box::new(node.clone()))), bytes);
    assert_eq!(*read::<Box<Node>>(&bytes, &Scratch::new()), node);
}

/// A tuple and a struct with the same fields, in the same order, have the
/// same bytes, wherever the fixed fields fall.
fn tuple_is_struct<A, B, C>(a: A, b: B, c: C)
where
    A: for<'a> flat::Flat<'a> + Clone + Debug + PartialEq,
    B: for<'a> flat::Flat<'a> + Clone + Debug + PartialEq,
    C: for<'a> flat::Flat<'a> + Clone + Debug + PartialEq,
{
    let tuple = (a.clone(), b.clone(), c.clone());
    let fields = Three { a, b, c };
    let bytes = to_vec(&tuple);
    assert_eq!(to_vec(&fields), bytes);
    assert_eq!(read::<Three<A, B, C>>(&bytes, &Scratch::new()), fields);
}

#[hegel::test]
fn a_tuple_is_a_struct(tc: TestCase) {
    tuple_is_struct(
        tc.draw(nodes()),
        tc.draw(gs::integers::<u8>()),
        tc.draw(ticks()),
    );
    tuple_is_struct(
        tc.draw(gs::integers::<u128>()),
        tc.draw(gs::text().max_size(8)),
        tc.draw(gs::vecs(pairs()).max_size(3)),
    );
    tuple_is_struct(
        tc.draw(gs::optional(nodes())),
        tc.draw(sides()),
        tc.draw(gs::integers::<u16>()),
    );
}

/// A variant is its index, then its fields as a tuple.
fn as_index_and_fields(node: &Node) -> Vec<u8> {
    match node.clone() {
        Node::Byte(b) => to_vec(&(0u32, b)),
        Node::Tick(t) => to_vec(&(1u32, t)),
        Node::Pair(p) => to_vec(&(2u32, p)),
        Node::Wide(w) => to_vec(&(3u32, w)),
        Node::Text(s) => to_vec(&(4u32, s)),
        Node::Ticks(ts) => to_vec(&(5u32, ts)),
        Node::List(ns) => to_vec(&(6u32, ns)),
        Node::Maybe(n) => to_vec(&(7u32, n)),
        Node::Boxed(n) => to_vec(&(8u32, n)),
        Node::Labelled { tag, child, side } => to_vec(&(9u32, tag, child, side)),
        Node::Record(r) => to_vec(&(10u32, r)),
    }
}

#[hegel::test]
fn a_variant_is_its_index_then_its_fields(tc: TestCase) {
    let node = tc.draw(nodes());
    assert_eq!(as_index_and_fields(&node), to_vec(&node));
}

/// The `Flat` and `Fixed` formats give a fixed type the same bytes, and each
/// reads the other's.
fn formats_agree<T>(value: T)
where
    T: flat::Fixed
        + lateen::Carry<lateen::Flat>
        + lateen::Carry<lateen::Fixed>
        + Copy
        + Debug
        + PartialEq,
{
    let bytes = <lateen::Flat>::encode(value).unwrap();
    assert_eq!(lateen::Fixed::encode(value).unwrap(), bytes);
    assert_eq!(bytes, to_vec(&value));
    assert_eq!(bytes.len(), <T as flat::Fixed>::SIZE);
    assert_eq!(lateen::Fixed::decode::<T>(bytes.clone()).unwrap(), value);
    assert_eq!(<lateen::Flat>::decode::<T>(bytes).unwrap(), value);
}

#[hegel::test]
fn flat_and_fixed_formats_agree_on_fixed_types(tc: TestCase) {
    formats_agree(tc.draw(ticks()));
    formats_agree(tc.draw(pairs()));
    formats_agree(tc.draw(sides()));
    formats_agree(tc.draw(gs::integers::<u128>()));
    formats_agree(tc.draw(gs::characters()));
    formats_agree(tc.draw(gs::arrays::<_, _, 3>(pairs())));
    formats_agree(tc.draw(gs::arrays::<_, _, 2>(ticks())));
}

// ── Owned and borrowed twins ──────────────────────────────────────────────────

#[hegel::test]
fn strings_have_borrowed_twins(tc: TestCase) {
    let s = tc.draw(gs::text());
    let bytes = to_vec(&s);
    assert_eq!(to_vec(&s.as_str()), bytes);
    assert_eq!(to_vec(&Cow::Borrowed(s.as_str())), bytes);
    assert_eq!(to_vec(&Cow::<str>::Owned(s.clone())), bytes);

    let scratch = Scratch::new();
    let borrowed: &str = read(&bytes, &scratch);
    assert_eq!(borrowed, s);
    assert!(s.is_empty() || within(&bytes, borrowed.as_ptr()));
    let cow: Cow<'_, str> = read(&bytes, &scratch);
    assert!(matches!(cow, Cow::Borrowed(c) if c == s));
    assert_eq!(read::<String>(&bytes, &scratch), s);
}

/// A list of fixed items reads in place as `&[T]` and `Cow<[T]>`, and every
/// form of it writes the same bytes.
fn list_twins<T: flat::Fixed + Clone + Debug + PartialEq>(items: Vec<T>) {
    let bytes = to_vec(&items);
    assert_eq!(to_vec(&items.as_slice()), bytes);
    assert_eq!(to_vec(&Cow::Borrowed(items.as_slice())), bytes);
    assert_eq!(to_vec(&Cow::<[T]>::Owned(items.clone())), bytes);
    let boxed: Vec<Box<T>> = items.iter().cloned().map(Box::new).collect();
    assert_eq!(to_vec(&boxed), bytes);

    let buf = aligned(&bytes);
    let buf = &buf.as_bytes()[..bytes.len()];
    let scratch = Scratch::new();
    let borrowed: &[T] = read(buf, &scratch);
    assert_eq!(borrowed, items.as_slice());
    assert!(borrowed.is_empty() || within(buf, borrowed.as_ptr().cast()));
    let cow: Cow<'_, [T]> = read(buf, &scratch);
    assert!(matches!(cow, Cow::Borrowed(c) if c == items.as_slice()));
    assert_eq!(read::<Vec<T>>(buf, &scratch), items);
    let boxed_read: Vec<Box<T>> = read(buf, &scratch);
    assert_eq!(boxed_read, boxed);
}

#[hegel::test]
fn lists_have_borrowed_twins(tc: TestCase) {
    list_twins(tc.draw(gs::vecs(gs::integers::<u8>())));
    list_twins(tc.draw(gs::vecs(gs::integers::<u16>())));
    list_twins(tc.draw(gs::vecs(gs::integers::<i64>())));
    list_twins(tc.draw(gs::vecs(gs::integers::<u128>())));
    list_twins(tc.draw(gs::vecs(gs::booleans())));
    list_twins(tc.draw(gs::vecs(gs::characters())));
    list_twins(tc.draw(gs::vecs(ticks())));
    list_twins(tc.draw(gs::vecs(pairs())));
    list_twins(tc.draw(gs::vecs(sides())));
    list_twins(tc.draw(gs::vecs(gs::arrays::<_, _, 3>(gs::integers::<u8>()))));
}

/// A fixed value reads in place as `&T`, and `&T` writes its bytes.
fn value_twins<T: flat::Fixed + Debug + PartialEq>(value: T) {
    let bytes = to_vec(&value);
    assert_eq!(to_vec(&&value), bytes);
    let buf = aligned(&bytes);
    let buf = &buf.as_bytes()[..bytes.len()];
    let scratch = Scratch::new();
    let borrowed: &T = read(buf, &scratch);
    assert_eq!(*borrowed, value);
    assert!(size_of::<T>() == 0 || within(buf, std::ptr::from_ref(borrowed).cast()));
    assert_eq!(read::<T>(buf, &scratch), value);
}

#[hegel::test]
fn fixed_values_have_borrowed_twins(tc: TestCase) {
    value_twins(tc.draw(gs::integers::<u32>()));
    value_twins(tc.draw(gs::integers::<i128>()));
    value_twins(tc.draw(ticks()));
    value_twins(tc.draw(pairs()));
    value_twins(tc.draw(sides()));
    value_twins(tc.draw(gs::arrays::<_, _, 4>(gs::integers::<u16>())));
}

/// Lists of variable-size items, read borrowed into scratch memory.
#[hegel::test]
fn lists_of_variable_items_have_borrowed_twins(tc: TestCase) {
    let owned = tc.draw(gs::vecs(gs::tuples!(
        gs::text().max_size(8),
        gs::integers::<u64>(),
        gs::optional(gs::text().max_size(8))
    )));
    let borrowed: Vec<(&str, u64, Option<&str>)> = owned
        .iter()
        .map(|(s, n, o)| (s.as_str(), *n, o.as_deref()))
        .collect();
    let bytes = to_vec(&owned);
    assert_eq!(to_vec(&borrowed.as_slice()), bytes);

    let scratch = Scratch::new();
    let read_borrowed: &[(&str, u64, Option<&str>)] = read(&bytes, &scratch);
    assert_eq!(read_borrowed, borrowed.as_slice());
    let read_owned: Vec<(String, u64, Option<String>)> = read(&bytes, &scratch);
    assert_eq!(read_owned, owned);
}

#[hegel::test]
fn derived_messages_have_borrowed_twins(tc: TestCase) {
    let owned = tc.draw(owned_orders());
    let mut lines = Vec::new();
    let borrowed = owned.borrow(&mut lines);
    let bytes = to_vec(&owned);
    assert_eq!(to_vec(&borrowed), bytes);

    let buf = aligned(&bytes);
    let buf = &buf.as_bytes()[..bytes.len()];
    let scratch = Scratch::new();
    let read_borrowed: Order<'_> = read(buf, &scratch);
    assert!(owned.matches(&read_borrowed), "{read_borrowed:?}");
    assert!(within(buf, std::ptr::from_ref(read_borrowed.wide).cast()));
    assert!(matches!(read_borrowed.tags, Cow::Borrowed(_)));
    assert_eq!(read::<OwnedOrder>(&to_vec(&read_borrowed), &scratch), owned);
}

// ── Loans ─────────────────────────────────────────────────────────────────────

/// Writing into a lent buffer of any length overruns exactly when it is
/// shorter than measured, and otherwise writes the message's bytes and
/// nothing past them.
#[hegel::test]
fn writes_fit_any_lent_buffer(tc: TestCase) {
    let node = tc.draw(nodes());
    let bytes = to_vec(&node);
    let len = tc.draw(gs::integers::<usize>().max_value(bytes.len() + 32));
    let fill = tc.draw(gs::integers::<u8>());
    let mut buf = vec![fill; len];
    let wrote = flat::write(&node, &mut buf);
    if len < bytes.len() {
        assert_eq!(wrote, Err(FlatError::Overrun));
    } else {
        assert_eq!(wrote, Ok(bytes.len()));
        assert_eq!(buf[..bytes.len()], bytes);
        assert!(buf[bytes.len()..].iter().all(|&b| b == fill));
    }
}

/// A borrowed message reads in place from any offset aligned to its
/// alignment. At other offsets it reads the same, or is refused as
/// misaligned; owned messages read the same from any offset.
#[hegel::test]
fn messages_read_in_place_from_aligned_offsets(tc: TestCase) {
    // `u128` is the most-aligned field.
    const ALIGN: usize = align_of::<u128>();
    let owned = tc.draw(owned_orders());
    let bytes = to_vec(&owned);
    let offset = tc.draw(gs::integers::<usize>().max_value(4 * ALIGN));
    let mut buf = backing(offset, bytes.len());
    let buf = &mut buf.as_mut_bytes()[offset..offset + bytes.len()];
    buf.copy_from_slice(&bytes);
    let buf = &*buf;
    let scratch = Scratch::new();

    match flat::read::<Order<'_>>(buf, &scratch) {
        Ok(order) => {
            assert!(owned.matches(&order), "{order:?}");
            assert!(within(buf, order.customer.as_ptr()) || order.customer.is_empty());
        }
        Err(FlatError::Misaligned(align)) => {
            assert_ne!(offset % align, 0, "refused at offset {offset}");
        }
        Err(e) => panic!("{e:?} at offset {offset}"),
    }
    if offset.is_multiple_of(ALIGN) {
        assert!(flat::read::<Order<'_>>(buf, &scratch).is_ok());
    }
    assert_eq!(read::<OwnedOrder>(buf, &scratch), owned);

    let node = tc.draw(nodes());
    let bytes = to_vec(&node);
    let mut buf = backing(offset, bytes.len());
    let buf = &mut buf.as_mut_bytes()[offset..offset + bytes.len()];
    buf.copy_from_slice(&bytes);
    assert_eq!(read::<Node>(buf, &scratch), node);
}
