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
//! A dispatcher answers each request through the `ReplyTo` it carries, which
//! takes only its own method's reply:
//!
//! ```compile_fail,E0308
//! #[lateen::rpc]
//! pub trait Greeter {
//!     async fn greet(&self, name: String) -> String;
//!     async fn count(&self) -> u32;
//! }
//!
//! pub struct Confused;
//!
//! impl lateen::ServiceDispatcher for Confused {
//!     type Request<'a> = GreeterRequest;
//!
//!     fn dispatch<'a>(
//!         &'a self,
//!         req: GreeterRequest,
//!     ) -> lateen::BoxFuture<'a, lateen::Reply<'a, GreeterRequest>> {
//!         let reply: lateen::Reply<'a, GreeterRequest> = Box::pin(async move {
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
//! #[lateen::rpc]
//! pub trait Greeter {
//!     async fn greet(&self, name: String) -> String;
//!     async fn count(&self) -> u32;
//! }
//!
//! pub struct Confused;
//!
//! impl lateen::ServiceDispatcher for Confused {
//!     type Request<'a> = GreeterRequest;
//!
//!     fn dispatch<'a>(
//!         &'a self,
//!         _req: GreeterRequest,
//!     ) -> lateen::BoxFuture<'a, lateen::Reply<'a, GreeterRequest>> {
//!         let reply: lateen::Reply<'a, GreeterRequest> =
//!             Box::pin(async move { GreeterResponse::Count(Ok(1)) });
//!         Box::pin(std::future::ready(reply))
//!     }
//! }
//! ```
//!
//! nor make one for a request it does not hold:
//!
//! ```compile_fail,E0624
//! #[lateen::rpc]
//! pub trait Greeter {
//!     async fn count(&self) -> u32;
//! }
//!
//! let _ = lateen::ReplyTo::<greeter_methods::Count>::new();
//! ```
//!
//! A `Call` is to one method, so it takes that method's argument:
//!
//! ```compile_fail,E0308
//! #[lateen::rpc]
//! pub trait Greeter {
//!     async fn greet(&self, name: String) -> String;
//!     async fn count(&self) -> u32;
//! }
//!
//! fn call(transport: &lateen::InMemoryTransport<lateen::Postcard>) {
//!     let _ = lateen::Call::<_, greeter_methods::Count>::new(transport, "ferris".to_string());
//! }
//! ```
//!
//! and returns that method's reply:
//!
//! ```compile_fail,E0308
//! #[lateen::rpc]
//! pub trait Greeter {
//!     async fn greet(&self, name: String) -> String;
//!     async fn count(&self) -> u32;
//! }
//!
//! async fn call(transport: lateen::InMemoryTransport<lateen::Postcard>) {
//!     let _: u32 = lateen::Call::<_, greeter_methods::Greet>::new(&transport, "ferris".into())
//!         .await
//!         .unwrap();
//! }
//! ```
//!
//! A reply is read as the reply to the method that was called:
//!
//! ```compile_fail,E0308
//! #[lateen::rpc]
//! pub trait Greeter {
//!     async fn greet(&self, name: String) -> String;
//!     async fn count(&self) -> u32;
//! }
//!
//! fn read(reply: lateen::EncodedReply<greeter_methods::Count, lateen::Postcard>) {
//!     let _ = lateen::Received::<greeter_methods::Greet, lateen::Postcard>::new(reply);
//! }
//! ```
