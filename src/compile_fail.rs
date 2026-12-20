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
//!
//! A dispatcher answers each request through the `ReplyTo` it carries, which
//! takes only its own method's reply:
//!
//! ```compile_fail,E0308
//! #[rpc::rpc]
//! pub trait Greeter {
//!     async fn greet(&self, name: String) -> String;
//!     async fn count(&self) -> u32;
//! }
//!
//! pub struct Confused;
//!
//! impl rpc::ServiceDispatcher for Confused {
//!     type Request<'a> = GreeterRequest;
//!
//!     fn dispatch<'a>(
//!         &'a self,
//!         req: GreeterRequest,
//!     ) -> rpc::BoxFuture<'a, rpc::Reply<'a, GreeterRequest>> {
//!         let reply: rpc::Reply<'a, GreeterRequest> = Box::pin(async move {
//!             match req {
//!                 // `count`'s reply, to `greet`.
//!                 GreeterRequest::Greet(_, reply) => reply.send(Ok(1u32)),
//!                 GreeterRequest::Count(reply) => reply.send(Ok(1)),
//!             }
//!         });
//!         Box::pin(std::future::ready(reply))
//!     }
//! }
//! ```
//!
//! and can't reply without it, with any of the service's replies:
//!
//! ```compile_fail,E0308
//! #[rpc::rpc]
//! pub trait Greeter {
//!     async fn greet(&self, name: String) -> String;
//!     async fn count(&self) -> u32;
//! }
//!
//! pub struct Confused;
//!
//! impl rpc::ServiceDispatcher for Confused {
//!     type Request<'a> = GreeterRequest;
//!
//!     fn dispatch<'a>(
//!         &'a self,
//!         _req: GreeterRequest,
//!     ) -> rpc::BoxFuture<'a, rpc::Reply<'a, GreeterRequest>> {
//!         let reply: rpc::Reply<'a, GreeterRequest> =
//!             Box::pin(async move { GreeterResponse::Count(Ok(1)) });
//!         Box::pin(std::future::ready(reply))
//!     }
//! }
//! ```
//!
//! nor make one for a request it does not hold:
//!
//! ```compile_fail,E0624
//! #[rpc::rpc]
//! pub trait Greeter {
//!     async fn count(&self) -> u32;
//! }
//!
//! let _ = rpc::ReplyTo::<greeter::Count>::new();
//! ```
//!
//! A `Call` is to one method, so it takes that method's argument:
//!
//! ```compile_fail,E0308
//! #[rpc::rpc]
//! pub trait Greeter {
//!     async fn greet(&self, name: String) -> String;
//!     async fn count(&self) -> u32;
//! }
//!
//! fn call(transport: &rpc::InMemoryTransport<rpc::Postcard>) {
//!     let _ = rpc::Call::<_, greeter::Count>::new(transport, "ferris".to_string());
//! }
//! ```
//!
//! and returns that method's reply:
//!
//! ```compile_fail,E0308
//! #[rpc::rpc]
//! pub trait Greeter {
//!     async fn greet(&self, name: String) -> String;
//!     async fn count(&self) -> u32;
//! }
//!
//! async fn call(transport: rpc::InMemoryTransport<rpc::Postcard>) {
//!     let _: u32 = rpc::Call::<_, greeter::Greet>::new(&transport, "ferris".into())
//!         .await
//!         .unwrap();
//! }
//! ```
