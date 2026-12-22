//! Code that must not compile.
//!
//! First, the setup the cases share, compiling, so that each case below
//! fails only for the line it is about:
//!
//! ```rust
//! use lateen::Owned;
//! use lateen_actor::{Actor, Context, Handled, MailboxConfig};
//!
//! #[lateen::rpc(local)]
//! pub trait Counter {
//!     async fn add(&self, n: u64) -> u64;
//! }
//!
//! #[lateen::rpc]
//! pub trait KvStore {
//!     async fn get(&self, key: String) -> Option<String>;
//! }
//!
//! struct Tally(u64);
//!
//! impl Actor<CounterRequest> for Tally {
//!     type Reply = Owned<CounterResponse>;
//!
//!     fn handle(
//!         &mut self,
//!         req: CounterRequest,
//!         cx: &mut Context<Self, CounterRequest>,
//!     ) -> Handled<Self::Reply> {
//!         let CounterRequest::Add(n) = req;
//!         self.0 += n;
//!         cx.reply(CounterResponse::Add(self.0))
//!     }
//! }
//!
//! let (counter_ref, _driver) = MailboxConfig::default().build(Tally(0));
//! let _ = CounterClient::new(counter_ref);
//! ```
//!
//! An actor reference is a transport for its own service alone, so a client
//! for another service doesn't take it:
//!
//! ```compile_fail,E0277
//! # use lateen::Owned;
//! # use lateen_actor::{Actor, Context, Handled, MailboxConfig};
//! # #[lateen::rpc(local)]
//! # pub trait Counter {
//! #     async fn add(&self, n: u64) -> u64;
//! # }
//! # #[lateen::rpc]
//! # pub trait KvStore {
//! #     async fn get(&self, key: String) -> Option<String>;
//! # }
//! # struct Tally(u64);
//! # impl Actor<CounterRequest> for Tally {
//! #     type Reply = Owned<CounterResponse>;
//! #     fn handle(
//! #         &mut self,
//! #         req: CounterRequest,
//! #         cx: &mut Context<Self, CounterRequest>,
//! #     ) -> Handled<Self::Reply> {
//! #         let CounterRequest::Add(n) = req;
//! #         self.0 += n;
//! #         cx.reply(CounterResponse::Add(self.0))
//! #     }
//! # }
//! let (counter_ref, _driver) = MailboxConfig::default().build(Tally(0));
//! let _ = KvStoreClient::new(counter_ref);
//! ```
//!
//! nor does a sender that wraps it, such as `cancel_on`:
//!
//! ```compile_fail,E0277
//! # use lateen::{Owned, Shutdown, TransportExt};
//! # use lateen_actor::{Actor, Context, Handled, MailboxConfig};
//! # #[lateen::rpc(local)]
//! # pub trait Counter {
//! #     async fn add(&self, n: u64) -> u64;
//! # }
//! # #[lateen::rpc]
//! # pub trait KvStore {
//! #     async fn get(&self, key: String) -> Option<String>;
//! # }
//! # struct Tally(u64);
//! # impl Actor<CounterRequest> for Tally {
//! #     type Reply = Owned<CounterResponse>;
//! #     fn handle(
//! #         &mut self,
//! #         req: CounterRequest,
//! #         cx: &mut Context<Self, CounterRequest>,
//! #     ) -> Handled<Self::Reply> {
//! #         let CounterRequest::Add(n) = req;
//! #         self.0 += n;
//! #         cx.reply(CounterResponse::Add(self.0))
//! #     }
//! # }
//! let (counter_ref, _driver) = MailboxConfig::default().build(Tally(0));
//! let _ = KvStoreClient::new(counter_ref.cancel_on(Shutdown::new()));
//! ```
//!
//! An actor's handlers don't wait: `handle` is synchronous, so awaiting in it
//! is an error.
//!
//! ```compile_fail,E0728
//! # use lateen::Owned;
//! # use lateen_actor::{Actor, Context, Handled};
//! # #[lateen::rpc(local)]
//! # pub trait Counter {
//! #     async fn add(&self, n: u64) -> u64;
//! # }
//! # struct Tally(u64);
//! impl Actor<CounterRequest> for Tally {
//!     type Reply = Owned<CounterResponse>;
//!
//!     fn handle(
//!         &mut self,
//!         req: CounterRequest,
//!         cx: &mut Context<Self, CounterRequest>,
//!     ) -> Handled<Self::Reply> {
//!         let CounterRequest::Add(n) = req;
//!         std::future::ready(()).await;
//!         self.0 += n;
//!         cx.reply(CounterResponse::Add(self.0))
//!     }
//! }
//! ```
