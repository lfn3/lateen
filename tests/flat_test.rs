//! `#[derive(lateen::Flat)]` and `#[derive(lateen::Fixed)]` types, and services
//! that send them with the `Flat` and `Fixed` formats.

use hegel::TestCase;
use hegel::generators as gs;
use lateen::flat::{self, FlatError, ReadLimits, Scratch};
use lateen::{CallError, Fixed, Flat, InMemoryTransport, Transport, rpc};
use std::{
    borrow::Cow,
    collections::HashMap,
    sync::{Arc, Mutex},
};
use zerocopy::{Immutable, IntoBytes, KnownLayout, TryFromBytes};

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
#[repr(u8)]
pub enum Side {
    Buy = 1,
    Sell = 2,
}

#[derive(
    TryFromBytes, IntoBytes, Immutable, KnownLayout, lateen::Fixed, Clone, Copy, Debug, PartialEq,
)]
#[repr(C)]
pub struct Quote(pub Tick, pub [u8; 4], pub Side, pub [u8; 3]);

/// Generic fixed types are fixed when their parameters are.
#[derive(
    TryFromBytes, IntoBytes, Immutable, KnownLayout, lateen::Fixed, Clone, Copy, Debug, PartialEq,
)]
#[repr(C)]
pub struct Pair<T> {
    pub a: T,
    pub b: T,
}

#[derive(lateen::Flat, Clone, Debug, PartialEq)]
pub struct Line<'a> {
    pub sku: &'a str,
    pub notes: Option<&'a str>,
}

#[derive(lateen::Flat, Clone, Debug, PartialEq)]
pub struct Order<'a> {
    pub id: u64,
    pub customer: &'a str,
    pub ticks: &'a [Tick],
    pub lines: &'a [Line<'a>],
    pub side: Side,
    pub tags: Cow<'a, [u16]>,
}

#[derive(lateen::Flat, Clone, Debug, PartialEq)]
pub enum Shape {
    Empty,
    Circle(u32),
    Poly {
        name: String,
        points: Vec<(i32, i32)>,
    },
}

fn order_bytes() -> Vec<u8> {
    let ticks = [
        Tick {
            instrument: 1,
            qty: 2,
            price: -3,
        },
        Tick {
            instrument: 4,
            qty: 5,
            price: 6,
        },
    ];
    let lines = [
        Line {
            sku: "apple",
            notes: None,
        },
        Line {
            sku: "pear",
            notes: Some("ripe"),
        },
    ];
    let order = Order {
        id: 42,
        customer: "ferris",
        ticks: &ticks,
        lines: &lines,
        side: Side::Sell,
        tags: Cow::Owned(vec![7, 8]),
    };
    flat::to_vec(&order).unwrap()
}

/// `bytes` copied to an address aligned for anything.
fn aligned(bytes: &[u8]) -> Vec<u128> {
    let mut buf = vec![0u128; bytes.len().div_ceil(16)];
    buf.as_mut_bytes()[..bytes.len()].copy_from_slice(bytes);
    buf
}

fn as_bytes(buf: &[u128], len: usize) -> &[u8] {
    &buf.as_bytes()[..len]
}

#[test]
fn borrowed_messages_read_in_place() {
    let bytes = order_bytes();
    let buf = aligned(&bytes);
    let buf = as_bytes(&buf, bytes.len());
    let scratch = Scratch::new();
    let order: Order<'_> = flat::read(buf, &scratch).unwrap();

    assert_eq!(order.id, 42);
    assert_eq!(order.customer, "ferris");
    assert_eq!(
        order.ticks[1],
        Tick {
            instrument: 4,
            qty: 5,
            price: 6
        }
    );
    assert_eq!(
        order.lines[1],
        Line {
            sku: "pear",
            notes: Some("ripe")
        }
    );
    assert_eq!(order.side, Side::Sell);
    assert_eq!(&*order.tags, &[7, 8]);

    let within = |p: *const u8| buf.as_ptr_range().contains(&p);
    assert!(within(order.customer.as_ptr()));
    assert!(within(order.ticks.as_ptr().cast()));
    assert!(within(order.lines[1].sku.as_ptr()));
    assert!(matches!(order.tags, Cow::Borrowed(_)));
}

#[test]
fn a_fixed_type_is_its_bytes() {
    let tick = Tick {
        instrument: 1,
        qty: 2,
        price: 3,
    };
    let mut expected = Vec::new();
    expected.extend(1u32.to_ne_bytes());
    expected.extend(2u32.to_ne_bytes());
    expected.extend(3i64.to_ne_bytes());
    assert_eq!(flat::to_vec(&tick).unwrap(), expected);
    assert_eq!(<Tick as lateen::flat::Fixed>::SIZE, 16);

    let buf = aligned(&expected);
    let scratch = Scratch::new();
    let read: &Tick = flat::read(as_bytes(&buf, 16), &scratch).unwrap();
    assert_eq!(*read, tick);
}

#[test]
fn fixed_values_are_checked() {
    let scratch = Scratch::new();
    assert_eq!(flat::read::<Side>(&[2], &scratch), Ok(Side::Sell));
    let err = flat::read::<Side>(&[9], &scratch).unwrap_err();
    assert!(
        matches!(err, FlatError::Invalid(ty) if ty.ends_with("Side")),
        "got {err:?}"
    );

    let quote = Quote(
        Tick {
            instrument: 1,
            qty: 1,
            price: 1,
        },
        [0; 4],
        Side::Buy,
        [0; 3],
    );
    let mut bytes = flat::to_vec(&quote).unwrap();
    assert_eq!(flat::read::<Quote>(&bytes, &scratch), Ok(quote));
    bytes[20] = 0;
    assert!(matches!(
        flat::read::<Quote>(&bytes, &scratch),
        Err(FlatError::Invalid(_))
    ));
}

#[test]
fn generic_fixed_types_round_trip() {
    let pairs = [Pair { a: 1u16, b: 2 }, Pair { a: 3, b: 4 }];
    let bytes = flat::to_vec(&&pairs[..]).unwrap();
    let buf = aligned(&bytes);
    let scratch = Scratch::new();
    let read: &[Pair<u16>] = flat::read(as_bytes(&buf, bytes.len()), &scratch).unwrap();
    assert_eq!(read, pairs);
    assert_eq!(<Pair<Tick> as lateen::flat::Fixed>::SIZE, 32);
}

#[test]
fn enums_round_trip() {
    let scratch = Scratch::new();
    for shape in [
        Shape::Empty,
        Shape::Circle(3),
        Shape::Poly {
            name: "tri".into(),
            points: vec![(0, 0), (1, 0), (0, -1)],
        },
    ] {
        let bytes = flat::to_vec(&shape).unwrap();
        assert_eq!(flat::read::<Shape>(&bytes, &scratch), Ok(shape));
    }
    let unknown = 3u32.to_ne_bytes();
    assert_eq!(
        flat::read::<Shape>(&unknown, &scratch),
        Err(FlatError::Invalid("Shape"))
    );
}

/// Every prefix of a message is refused, never misread or panicked over.
#[test]
fn truncated_messages_are_refused() {
    let bytes = order_bytes();
    let scratch = Scratch::new();
    for len in 0..bytes.len() {
        let buf = aligned(&bytes[..len]);
        assert!(flat::read::<Order<'_>>(as_bytes(&buf, len), &scratch).is_err());
    }
}

#[hegel::test]
fn generated_shapes_round_trip(tc: TestCase) {
    let name = tc.draw(gs::text());
    let points = tc.draw(gs::vecs(gs::tuples!(
        gs::integers::<i32>(),
        gs::integers::<i32>()
    )));
    let shape = Shape::Poly { name, points };
    let bytes = flat::to_vec(&shape).unwrap();
    assert_eq!(flat::read::<Shape>(&bytes, &Scratch::new()), Ok(shape));
}

/// An enum with no variants derives `Flat` too, as an error that can't occur.
#[derive(lateen::Flat, Debug, PartialEq)]
pub enum Never {}

#[test]
fn an_empty_enum_reads_no_value() {
    assert_eq!(
        flat::read::<Never>(&0u32.to_ne_bytes(), &Scratch::new()),
        Err(FlatError::Invalid("Never"))
    );
}

#[derive(lateen::Flat, Debug, PartialEq)]
pub enum List {
    Nil,
    Cons(u32, Box<List>),
}

/// A `List` of `depth` items, written by hand: building one deep enough to
/// matter would overflow the stack writing or dropping it.
fn list_bytes(depth: usize) -> Vec<u8> {
    let mut bytes = Vec::new();
    for item in 0..depth {
        bytes.extend(1u32.to_ne_bytes());
        bytes.extend(u32::try_from(item).unwrap().to_ne_bytes());
    }
    bytes.extend(0u32.to_ne_bytes());
    bytes
}

#[test]
fn deeply_nested_messages_are_refused() {
    let scratch = Scratch::new();
    assert!(flat::read::<List>(&list_bytes(100), &scratch).is_ok());
    assert_eq!(
        flat::read::<List>(&list_bytes(200_000), &scratch),
        Err(FlatError::TooDeep(128))
    );
}

#[test]
fn lists_reserve_no_more_than_the_message_holds() {
    // Each item is 64 KiB in memory but 4 bytes as `None`.
    let mut bytes = u32::MAX.to_ne_bytes().to_vec();
    bytes.extend([0; 16]);
    let read = flat::read::<Vec<Option<[u8; 65536]>>>(&bytes, &Scratch::new());
    assert_eq!(read, Err(FlatError::Truncated));
}

#[test]
fn long_lists_of_items_that_take_no_bytes_are_refused() {
    let scratch = Scratch::new();
    let bytes = flat::to_vec(&vec![(); 10]).unwrap();
    assert_eq!(flat::read::<Vec<()>>(&bytes, &scratch), Ok(vec![(); 10]));

    let huge = u32::MAX.to_ne_bytes();
    assert_eq!(
        flat::read::<Vec<()>>(&huge, &scratch),
        Err(FlatError::TooMany(u32::MAX as usize))
    );
    assert_eq!(
        flat::read::<&[((),)]>(&huge, &scratch),
        Err(FlatError::TooMany(u32::MAX as usize))
    );
}

#[test]
fn reads_take_other_limits() {
    let scratch = Scratch::new();
    let deep = ReadLimits {
        depth: 300,
        ..ReadLimits::DEFAULT
    };
    assert!(flat::read_with::<List>(&list_bytes(250), &scratch, deep).is_ok());
    assert_eq!(
        flat::read_with::<List>(&list_bytes(301), &scratch, deep),
        Err(FlatError::TooDeep(300))
    );

    let few = ReadLimits {
        empty_items: 5,
        ..ReadLimits::DEFAULT
    };
    let bytes = flat::to_vec(&vec![(); 10]).unwrap();
    assert_eq!(
        flat::read_with::<Vec<()>>(&bytes, &scratch, few),
        Err(FlatError::TooMany(10))
    );
}

#[rpc]
pub trait Lists {
    async fn length(&self, list: List) -> u32;
}

struct Measure;

impl Lists for Measure {
    async fn length(&self, mut list: List) -> u32 {
        let mut length = 0;
        while let List::Cons(_, next) = list {
            length += 1;
            list = *next;
        }
        length
    }
}

/// Limits that allow deeper messages than the defaults.
enum Deep {}

impl flat::Limits for Deep {
    const LIMITS: ReadLimits = ReadLimits {
        depth: 1024,
        ..ReadLimits::DEFAULT
    };
}

fn list(length: u32) -> List {
    (0..length).fold(List::Nil, |next, item| List::Cons(item, Box::new(next)))
}

#[tokio::test]
async fn a_transport_takes_its_limits_from_its_format() {
    let deep = InMemoryTransport::<Flat<Deep>>::builder()
        .register(ListsDispatcher::new(Measure))
        .build();
    assert_eq!(ListsClient::new(deep).length(list(200)).await.unwrap(), 200);

    let default = InMemoryTransport::<Flat>::builder()
        .register(ListsDispatcher::new(Measure))
        .build();
    assert!(matches!(
        ListsClient::new(default).length(list(200)).await,
        Err(CallError::Protocol(_))
    ));
}

// ── Services ──────────────────────────────────────────────────────────────────

#[derive(lateen::Flat, Clone, Debug, PartialEq)]
pub struct NewOrder {
    pub customer: String,
    pub ticks: Vec<Tick>,
    pub notes: Option<String>,
}

#[derive(lateen::Flat, Debug, PartialEq)]
pub enum Rejected {
    NoTicks,
    Banned(String),
}

#[rpc]
pub trait Book {
    async fn place(&self, order: NewOrder) -> Result<u64, Rejected>;
    async fn last(&self, instrument: u32) -> Option<Tick>;
    async fn count(&self) -> u32;
}

#[derive(Default)]
struct Ledger {
    last: Mutex<HashMap<u32, Tick>>,
    placed: Mutex<u64>,
}

impl Book for Ledger {
    async fn place(&self, order: NewOrder) -> Result<u64, Rejected> {
        if order.customer == "mallory" {
            return Err(Rejected::Banned(order.customer));
        }
        let Some(last) = order.ticks.last() else {
            return Err(Rejected::NoTicks);
        };
        self.last.lock().unwrap().insert(last.instrument, *last);
        let mut placed = self.placed.lock().unwrap();
        *placed += 1;
        Ok(*placed)
    }

    async fn last(&self, instrument: u32) -> Option<Tick> {
        self.last.lock().unwrap().get(&instrument).copied()
    }

    async fn count(&self) -> u32 {
        u32::try_from(*self.placed.lock().unwrap()).unwrap()
    }
}

async fn exercise_book<T: Transport<Format = Flat>>(client: BookClient<T>) {
    let tick = Tick {
        instrument: 7,
        qty: 1,
        price: 100,
    };
    let order = NewOrder {
        customer: "alice".into(),
        ticks: vec![tick],
        notes: Some("asap".into()),
    };
    assert_eq!(client.place(order.clone()).await.unwrap(), 1);
    assert_eq!(client.last(7).await.unwrap(), Some(tick));
    assert_eq!(client.last(8).await.unwrap(), None);

    let banned = NewOrder {
        customer: "mallory".into(),
        ..order
    };
    assert!(matches!(
        client.place(banned).await,
        Err(CallError::Service(Rejected::Banned(name))) if name == "mallory"
    ));
    let empty = NewOrder {
        customer: "bob".into(),
        ticks: vec![],
        notes: None,
    };
    assert!(matches!(
        client.place(empty).await,
        Err(CallError::Service(Rejected::NoTicks))
    ));
    assert_eq!(client.count().await.unwrap(), 1);
}

#[tokio::test]
async fn flat_messages_in_memory() {
    let transport = InMemoryTransport::<Flat>::builder()
        .register(BookDispatcher::new(Ledger::default()))
        .build();
    exercise_book(BookClient::new(transport)).await;
}

#[cfg(feature = "tcp")]
#[tokio::test]
async fn flat_messages_over_tcp() {
    let server = lateen::Server::<Flat>::new().register(BookDispatcher::new(Ledger::default()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { server.serve_listener(listener).await.unwrap() });
    let transport = lateen::TcpTransport::<Flat>::connect(addr).await.unwrap();
    exercise_book(BookClient::new(transport)).await;
}

/// A service whose messages are all fixed-size, so it runs with `Fixed`.
#[rpc]
pub trait Ticker {
    async fn publish(&self, tick: Tick);
    async fn total(&self, side: Side) -> Result<i64, Side>;
}

#[derive(Default)]
struct Totals(Arc<Mutex<i64>>);

impl Ticker for Totals {
    async fn publish(&self, tick: Tick) {
        *self.0.lock().unwrap() += tick.price * i64::from(tick.qty);
    }

    async fn total(&self, side: Side) -> Result<i64, Side> {
        match side {
            Side::Buy => Ok(*self.0.lock().unwrap()),
            Side::Sell => Err(side),
        }
    }
}

async fn exercise_ticker<T: Transport>(client: TickerClient<T>)
where
    Tick: lateen::Carry<T::Format>,
    Side: lateen::Carry<T::Format>,
    i64: lateen::Carry<T::Format>,
    (): lateen::Carry<T::Format>,
{
    client
        .publish(Tick {
            instrument: 1,
            qty: 2,
            price: 3,
        })
        .await
        .unwrap();
    client
        .publish(Tick {
            instrument: 1,
            qty: 1,
            price: 4,
        })
        .await
        .unwrap();
    assert_eq!(client.total(Side::Buy).await.unwrap(), 10);
    assert!(matches!(
        client.total(Side::Sell).await,
        Err(CallError::Service(Side::Sell))
    ));
}

#[tokio::test]
async fn fixed_messages_in_memory() {
    let transport = InMemoryTransport::<Fixed>::builder()
        .register(TickerDispatcher::new(Totals::default()))
        .build();
    exercise_ticker(TickerClient::new(transport)).await;
}

#[cfg(feature = "tcp")]
#[tokio::test]
async fn fixed_messages_over_tcp() {
    let server = lateen::Server::<Fixed>::new().register(TickerDispatcher::new(Totals::default()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { server.serve_listener(listener).await.unwrap() });
    let transport = lateen::TcpTransport::<Fixed>::connect(addr).await.unwrap();
    exercise_ticker(TickerClient::new(transport)).await;
}

/// Fixed messages are flat too, so a fixed-only service runs with `Flat`.
#[tokio::test]
async fn fixed_messages_with_the_flat_format() {
    let transport = InMemoryTransport::<Flat>::builder()
        .register(TickerDispatcher::new(Totals::default()))
        .build();
    exercise_ticker(TickerClient::new(transport)).await;
}
