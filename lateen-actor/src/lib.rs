//! Actors on [`lateen`]: each owns its state, handles its requests one at a
//! time through `&mut self`, and is called through its service's generated
//! client like any other service.
//!
//! - An [`Actor`] serves one `#[rpc]` service. Its `handle` matches on the
//!   service's request enum and returns the reply.
//! - [`MailboxConfig::build`] gives the actor a bounded mailbox, and returns
//!   its [`ActorRef`] and the future that runs it. Nothing is spawned: run
//!   the future on any executor, or use [`spawn`] on tokio.
//! - An [`ActorRef<S>`](ActorRef) is a transport for service `S` alone, so
//!   `XxxClient::new(actor_ref)` compiles only for the actor's own service.
//!   Requests move into the mailbox as they are, with nothing encoded.
//! - A tell returns once it is queued, so actors that tell each other, or
//!   themselves, don't wait on each other. A full mailbox makes its senders
//!   wait.
//! - [`ActorRef::mailbox`] is a [`ServiceDispatcher`](lateen::ServiceDispatcher),
//!   so a server can deliver requests from other processes to the same
//!   actor.
//! - A [`Shutdown`](lateen::Shutdown) stops actors as it stops transports
//!   and servers, including actors that hold each other's references.
//!
//! # Example
//!
//! ```rust
//! use lateen::Owned;
//! use lateen_actor::{Actor, Context, Handled, MailboxConfig};
//!
//! #[lateen::rpc(local)]
//! pub trait Counter {
//!     async fn add(&self, n: u64) -> u64;
//!     async fn get(&self) -> u64;
//! }
//!
//! #[derive(Default)]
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
//!         match req {
//!             CounterRequest::Add(n) => {
//!                 self.0 += n;
//!                 cx.reply(CounterResponse::Add(self.0))
//!             }
//!             CounterRequest::Get => cx.reply(CounterResponse::Get(self.0)),
//!         }
//!     }
//! }
//!
//! # #[tokio::main]
//! # async fn main() {
//! // An `ActorRef<CounterRequest>`, and the future that runs the actor.
//! let (counter, driver) = MailboxConfig::default().build(Tally::default());
//! tokio::spawn(driver);
//!
//! let client = CounterClient::new(counter);
//! client.add(2).fire_and_forget().await.unwrap();
//! client.add(3).await.unwrap();
//! assert_eq!(client.get().await.unwrap(), 5);
//! # }
//! ```
//!
//! See `design/actors.md` in the repository for the design, and what is
//! still to come.

// No `unsafe` here: replies that borrow are read in place by lateen's own
// `Received`.
#![forbid(unsafe_code)]

mod actor;
#[cfg(doctest)]
mod compile_fail;
mod driver;
mod reference;

pub use actor::{Actor, Answer, Batch, Context, Handled};
#[cfg(feature = "tokio")]
pub use driver::spawn;
pub use driver::{DEFAULT_MAX_BATCH, DEFAULT_MAX_OUTGOING, DEFAULT_QUEUE_LEN, MailboxConfig};
pub use reference::{ActorRef, Mailbox, WeakActorRef};
