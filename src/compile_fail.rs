//! Code that must not compile.
//!
//! A field of a `Fixed` type must be fixed-size:
//!
//! ```compile_fail,E0277
//! use zerocopy::{Immutable, IntoBytes, KnownLayout, TryFromBytes};
//!
//! #[derive(TryFromBytes, IntoBytes, Immutable, KnownLayout, lateen::Fixed)]
//! #[repr(C)]
//! pub struct Named {
//!     pub id: u32,
//!     pub name: String,
//! }
//! ```
//!
//! A `Fixed` type derives zerocopy's traits:
//!
//! ```compile_fail,E0277
//! #[derive(lateen::Fixed)]
//! #[repr(C)]
//! pub struct Plain {
//!     pub id: u32,
//! }
//! ```
//!
//! and has a layout every build agrees on, which zerocopy alone doesn't
//! require:
//!
//! ```compile_fail
//! use zerocopy::{Immutable, IntoBytes, KnownLayout, TryFromBytes};
//!
//! #[derive(TryFromBytes, IntoBytes, Immutable, KnownLayout, lateen::Fixed)]
//! pub struct Unordered {
//!     pub id: u32,
//!     pub qty: u32,
//! }
//! ```
//!
//! and no padding:
//!
//! ```compile_fail,E0277
//! use zerocopy::{Immutable, IntoBytes, KnownLayout, TryFromBytes};
//!
//! #[derive(TryFromBytes, IntoBytes, Immutable, KnownLayout, lateen::Fixed)]
//! #[repr(C)]
//! pub struct Padded {
//!     pub flag: u8,
//!     pub id: u32,
//! }
//! ```
//!
//! A `Fixed` type can't borrow:
//!
//! ```compile_fail
//! use zerocopy::{Immutable, IntoBytes, KnownLayout, TryFromBytes};
//!
//! #[derive(TryFromBytes, IntoBytes, Immutable, KnownLayout, lateen::Fixed)]
//! #[repr(C)]
//! pub struct Borrows<'a> {
//!     pub id: &'a u32,
//! }
//! ```
//!
//! A `Flat` type's fields are `Flat`:
//!
//! ```compile_fail,E0277
//! #[derive(lateen::Flat)]
//! pub struct Timed {
//!     pub at: std::time::Instant,
//! }
//! ```
//!
//! A `Flat` type has at most one lifetime:
//!
//! ```compile_fail
//! #[derive(lateen::Flat)]
//! pub struct Pair<'a, 'b> {
//!     pub a: &'a str,
//!     pub b: &'b str,
//! }
//! ```
//!
//! A borrowed list can't hold items that own data:
//!
//! ```compile_fail,E0080
//! let scratch = lateen::flat::Scratch::new();
//! let _ = lateen::flat::read::<&[String]>(&[0; 4], &scratch);
//! ```
//!
//! A transport with the `Fixed` format refuses a service whose messages are
//! not fixed-size:
//!
//! ```compile_fail,E0277
//! #[lateen::rpc]
//! pub trait Greeter {
//!     async fn greet(&self, name: String) -> String;
//! }
//!
//! fn greet(transport: lateen::InMemoryTransport<lateen::Fixed>) {
//!     let _ = GreeterClient::new(transport).greet("ferris".into());
//! }
//! ```
//!
//! A local service's arguments are moved to its handler, so they can't
//! borrow:
//!
//! ```compile_fail
//! #[lateen::rpc(local)]
//! pub trait Notes {
//!     async fn note(&self, text: &str);
//! }
//! ```
//!
//! and the `Direct` format, which moves values, can't carry a portable
//! service's borrowed arguments:
//!
//! ```compile_fail
//! #[lateen::rpc]
//! pub trait Notes {
//!     async fn note(&self, text: &str);
//! }
//!
//! fn note(transport: lateen::DirectTransport) {
//!     let _ = NotesClient::new(transport).note("hello");
//! }
//! ```
//!
//! A reply read in place borrows from its `Received`, so it can't outlive
//! the guard:
//!
//! ```compile_fail,E0505
//! #[derive(lateen::Flat)]
//! pub struct Order<'a> {
//!     pub id: u64,
//!     pub customer: &'a str,
//! }
//!
//! #[lateen::rpc]
//! pub trait Book {
//!     async fn order(&self, id: u64) -> Order<'_>;
//! }
//!
//! async fn customer(client: BookClient<lateen::InMemoryTransport<lateen::Flat>>) {
//!     let guard = client.order(1).in_place().await.unwrap();
//!     let customer = guard.get().customer;
//!     drop(guard);
//!     println!("{customer}");
//! }
//! ```
//!
//! and is read-only:
//!
//! ```compile_fail,E0594
//! #[derive(lateen::Flat)]
//! pub struct Order<'a> {
//!     pub id: u64,
//!     pub customer: &'a str,
//! }
//!
//! #[lateen::rpc]
//! pub trait Book {
//!     async fn order(&self, id: u64) -> Order<'_>;
//! }
//!
//! async fn renumber(client: BookClient<lateen::InMemoryTransport<lateen::Flat>>) {
//!     let guard = client.order(1).in_place().await.unwrap();
//!     guard.get().id = 2;
//! }
//! ```
//!
//! A borrowed reply's lifetime can only shorten, as a `Received` lends it
//! for less than the reply lives: a type that can't, such as a `Cell` of a
//! borrow, is refused.
//!
//! ```compile_fail
//! #[lateen::rpc]
//! pub trait Cells {
//!     async fn cell(&self) -> std::cell::Cell<&str>;
//! }
//! ```
//!
//! A `Received` is shared between threads only if its reply can be:
//!
//! ```compile_fail,E0277
//! #[lateen::rpc(local)]
//! pub trait Counter {
//!     async fn count(&self) -> std::cell::Cell<u32>;
//! }
//!
//! fn shared<T: Sync>(_: &T) {}
//!
//! async fn count(client: CounterClient<lateen::DirectTransport>) {
//!     let guard = client.count().in_place().await.unwrap();
//!     shared(&guard);
//! }
//! ```
//!
//! A borrowed reply is read in place, not awaited, which would copy it out:
//!
//! ```compile_fail,E0277
//! #[derive(lateen::Flat)]
//! pub struct Order<'a> {
//!     pub id: u64,
//!     pub customer: &'a str,
//! }
//!
//! #[lateen::rpc]
//! pub trait Book {
//!     async fn order(&self, id: u64) -> Order<'_>;
//! }
//!
//! async fn order(client: BookClient<lateen::InMemoryTransport<lateen::Flat>>) {
//!     let _ = client.order(1).await;
//! }
//! ```
//!
//! A local service's replies are moved to the caller, so they can't borrow:
//!
//! ```compile_fail
//! #[lateen::rpc(local)]
//! pub trait Notes {
//!     async fn note(&self) -> &str;
//! }
//! ```
//!
//! and the `Direct` format can't carry a portable service's borrowed
//! replies:
//!
//! ```compile_fail
//! #[derive(lateen::Flat)]
//! pub struct Order<'a> {
//!     pub id: u64,
//!     pub customer: &'a str,
//! }
//!
//! #[lateen::rpc]
//! pub trait Book {
//!     async fn order(&self, id: u64) -> Order<'_>;
//! }
//!
//! fn order(transport: lateen::DirectTransport) {
//!     let _ = BookClient::new(transport).order(1).in_place();
//! }
//! ```
//!
//! A method's error is read owned, so it can't borrow:
//!
//! ```compile_fail
//! #[lateen::rpc]
//! pub trait Notes {
//!     async fn note(&self) -> Result<u32, &str>;
//! }
//! ```
//!
//! A handler implements the service's supertraits:
//!
//! ```compile_fail,E0277
//! #[lateen::rpc]
//! pub trait Notes: Clone {
//!     async fn note(&self, text: String);
//! }
//!
//! struct Unclonable;
//!
//! impl Notes for Unclonable {
//!     async fn note(&self, _text: String) {}
//! }
//! ```
//!
//! A service can't be generic:
//!
//! ```compile_fail
//! #[lateen::rpc]
//! pub trait Store<T> {
//!     async fn get(&self) -> T;
//! }
//! ```
