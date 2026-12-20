//! Code that must not compile.
//!
//! A field of a `Fixed` type must be fixed-size:
//!
//! ```compile_fail,E0277
//! use zerocopy::{Immutable, IntoBytes, KnownLayout, TryFromBytes};
//!
//! #[derive(TryFromBytes, IntoBytes, Immutable, KnownLayout, rpc::Fixed)]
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
//! #[derive(rpc::Fixed)]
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
//! #[derive(TryFromBytes, IntoBytes, Immutable, KnownLayout, rpc::Fixed)]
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
//! #[derive(TryFromBytes, IntoBytes, Immutable, KnownLayout, rpc::Fixed)]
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
//! #[derive(TryFromBytes, IntoBytes, Immutable, KnownLayout, rpc::Fixed)]
//! #[repr(C)]
//! pub struct Borrows<'a> {
//!     pub id: &'a u32,
//! }
//! ```
//!
//! A `Flat` type's fields are `Flat`:
//!
//! ```compile_fail,E0277
//! #[derive(rpc::Flat)]
//! pub struct Timed {
//!     pub at: std::time::Instant,
//! }
//! ```
//!
//! A `Flat` type has at most one lifetime:
//!
//! ```compile_fail
//! #[derive(rpc::Flat)]
//! pub struct Pair<'a, 'b> {
//!     pub a: &'a str,
//!     pub b: &'b str,
//! }
//! ```
//!
//! A borrowed list can't hold items that own data:
//!
//! ```compile_fail,E0080
//! let scratch = rpc::flat::Scratch::new();
//! let _ = rpc::flat::read::<&[String]>(&[0; 4], &scratch);
//! ```
//!
//! A transport with the `Fixed` format refuses a service whose messages are
//! not fixed-size:
//!
//! ```compile_fail,E0277
//! #[rpc::rpc]
//! pub trait Greeter {
//!     async fn greet(&self, name: String) -> String;
//! }
//!
//! fn greet(transport: rpc::InMemoryTransport<rpc::Fixed>) {
//!     let _ = GreeterClient::new(transport).greet("ferris".into());
//! }
//! ```
//!
//! A local service's arguments are moved to its handler, so they can't
//! borrow:
//!
//! ```compile_fail
//! #[rpc::rpc(local)]
//! pub trait Notes {
//!     async fn note(&self, text: &str);
//! }
//! ```
//!
//! and the `Direct` format, which moves values, can't carry a portable
//! service's borrowed arguments:
//!
//! ```compile_fail
//! #[rpc::rpc]
//! pub trait Notes {
//!     async fn note(&self, text: &str);
//! }
//!
//! fn note(transport: rpc::DirectTransport) {
//!     let _ = NotesClient::new(transport).note("hello");
//! }
//! ```
