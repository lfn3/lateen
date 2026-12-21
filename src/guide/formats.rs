//! The formats a transport can carry messages in, and reading arguments and
//! replies where they arrive rather than from a copy.
//!
//! A transport is given its format when it is made, as in
//! `TcpTransport::<Postcard>`, and a server likewise, as in
//! `Server::<Postcard>`. Nothing about a format appears on a service or its
//! messages: the same trait runs over any transport whose format carries its
//! types, and the compiler checks that it does when you call a method.
//!
//! | Format | Carries | Feature |
//! | --- | --- | --- |
//! | `Postcard` | any type that implements serde's `Serialize` and `Deserialize` | `serde` (default) |
//! | `Flat` | types that `#[derive(lateen::Flat)]` or `#[derive(lateen::Fixed)]`, numbers, strings, lists, `Option`s and tuples | always |
//! | `Fixed` | types that `#[derive(lateen::Fixed)]`, numbers, `bool`, `char`, and arrays of them | always |
//! | `Direct` | any `Send + 'static` type, moved rather than encoded; in-process only | always |
//!
//! A type is carried by format `F` if it implements `Carry<F>`, or
//! `CarryFrom<'a, F>` if it borrows from the message for `'a`; both follow
//! from the format implementing `Encodes<'a, T>`. Code generic over the
//! transport names the service it calls, as in `T: Calls<KvStoreRequest>`, and
//! leaves the format to the transport.
//!
//! `Flat` writes each message as one block of bytes: its fixed-size fields,
//! then its strings and lists. `Fixed` carries only messages with no
//! variable-size data, whose bytes are just their fields; use it to require
//! that every message is fixed-size. A fixed-size message is flat too, so a
//! service whose messages are all fixed-size runs with either, and a `Fixed`
//! client can call a `Flat` server. Both are in the machine's byte order and
//! alignment, and peers check only the byte order: use them between peers
//! built for the same target architecture.
//!
//! ## Reading arguments in place
//!
//! An argument can borrow from the frame it arrives in, so the handler reads
//! it where it lies rather than from a copy. Here `customer` points into the
//! frame, as do the ticks, which the handler can hold across `.await`. Owned
//! fields (`String`, `Vec<Tick>`) work too, and a client can build the
//! argument from values it only borrows.
//!
//! ```rust
//! use lateen::{Flat, InMemoryTransport};
//! use zerocopy::{Immutable, IntoBytes, KnownLayout, TryFromBytes};
//!
//! #[derive(TryFromBytes, IntoBytes, Immutable, KnownLayout, lateen::Fixed, Clone, Copy)]
//! #[repr(C)]
//! pub struct Tick {
//!     pub instrument: u32,
//!     pub qty: u32,
//!     pub price: i64,
//! }
//!
//! #[derive(lateen::Flat)]
//! pub struct Order<'a> {
//!     pub customer: &'a str,
//!     pub ticks: &'a [Tick],
//! }
//!
//! #[lateen::rpc]
//! pub trait Orders {
//!     async fn place(&self, order: Order<'_>) -> u64;
//! }
//!
//! struct Count;
//!
//! impl Orders for Count {
//!     async fn place(&self, order: Order<'_>) -> u64 {
//!         tokio::task::yield_now().await;
//!         order.ticks.iter().map(|tick| u64::from(tick.qty)).sum()
//!     }
//! }
//!
//! #[tokio::main]
//! async fn main() {
//!     let transport = InMemoryTransport::<Flat>::builder()
//!         .register(OrdersDispatcher::new(Count))
//!         .build();
//!     let client = OrdersClient::new(transport);
//!
//!     let tick = Tick { instrument: 1, qty: 3, price: 100 };
//!     let order = Order { customer: "ferris", ticks: &[tick, tick] };
//!     assert_eq!(client.place(order).await.unwrap(), 6);
//! }
//! ```
//!
//! A `Fixed` type also derives the four
//! [zerocopy](https://docs.rs/zerocopy) traits above, which check that it can
//! be read from any bytes safely, so depend on `zerocopy` with its `derive`
//! feature. They need `#[repr(C)]` on a struct, and a primitive representation
//! such as `#[repr(u8)]` on an enum, and refuse a type with padding: add
//! explicit padding fields where the compiler would put it. The `flat` module
//! describes the layout. `Fixed` reads copies; to borrow a fixed-size value in
//! place, as `&'a Tick`, use `Flat`. `Postcard` borrows what serde borrows,
//! such as a `&'a str` field.
//!
//! `Direct` moves values, so it can't carry an argument or a result that
//! borrows: a service with one runs only over formats that encode.
//!
//! ## Reading replies in place
//!
//! A result can borrow too: on the server from the handler or its argument,
//! and on the client from the reply it arrives in. Awaiting a call copies its
//! result out, so a borrowed result is read in place instead:
//! `in_place().await` returns a `Received`, which holds the reply and lends
//! the result from `get` for as long as it lives. A `Received` can be held
//! across `.await` and sent to another task. Here the client reads the
//! customer and the item names from the reply, and the handler sends a view
//! of its own data.
//!
//! ```rust
//! use lateen::{Flat, InMemoryTransport};
//!
//! #[derive(lateen::Flat)]
//! pub struct Order<'a> {
//!     pub id: u64,
//!     pub customer: &'a str,
//!     pub items: &'a [&'a str],
//! }
//!
//! #[lateen::rpc]
//! pub trait Orders {
//!     async fn latest(&self) -> Order<'_>;
//!     async fn count(&self) -> u64;
//! }
//!
//! struct Book {
//!     customer: String,
//!     items: Vec<&'static str>,
//! }
//!
//! impl Orders for Book {
//!     async fn latest(&self) -> Order<'_> {
//!         Order { id: 7, customer: &self.customer, items: &self.items }
//!     }
//!
//!     async fn count(&self) -> u64 {
//!         1
//!     }
//! }
//!
//! #[tokio::main]
//! async fn main() {
//!     let book = Book { customer: "ferris".into(), items: vec!["apple", "pear"] };
//!     let transport = InMemoryTransport::<Flat>::builder()
//!         .register(OrdersDispatcher::new(book))
//!         .build();
//!     let client = OrdersClient::new(transport);
//!
//!     let latest = client.latest().in_place().await.unwrap();
//!     tokio::task::yield_now().await;
//!     let order = latest.get();
//!     assert_eq!((order.id, order.customer), (7, "ferris"));
//!     assert_eq!(order.items, ["apple", "pear"]);
//!
//!     assert_eq!(client.count().await.unwrap(), 1);
//! }
//! ```
//!
//! A `Result<Order<'_>, E>` reads the same way, with `in_place` returning the
//! error; the error itself is owned. Any call can be read in place: the
//! `Received` holds whatever reply the transport returned, anything that
//! implements `ReadReply`. Over `DirectTransport` that is the moved result,
//! and a sender that returns its response as a value returns an `Owned`.
//! `Flat` lends strings and lists of fixed-size items from the reply; a list
//! whose items borrow, such as `&[&str]`, or a reply whose bytes arrive
//! misaligned, is read into memory the `Received` owns. `Postcard` lends what
//! serde borrows.
