//! The [`Actor`] trait and what its handlers are given: a [`Context`], and
//! the requests of one wake-up as a [`Batch`].

use crate::reference::{Letter, ReplySender, WeakActorRef};
use lateen::{
    BoxFuture, CallError, Owned, OwnedResponse, ReadReply, Response, ServiceRequest, Tell,
    Transport, TransportError,
};
use std::{
    collections::VecDeque,
    fmt,
    task::{self, Poll},
};

/// An actor serving service `S`: it owns its state, and handles one request
/// at a time through `&mut self`.
///
/// Handlers are synchronous. An actor never waits while it holds its state,
/// so no other actor can be left waiting on it while it does. Requests it
/// sends go out after its handler returns, through its [`Context`].
///
/// `handle` matches on the service's request enum, `XxxRequest`, which
/// `#[rpc]` generates. Run an actor with
/// [`MailboxConfig::build`](crate::MailboxConfig::build), and call it
/// through its [`ActorRef`](crate::ActorRef) with the service's generated
/// client.
///
/// # Example
///
/// ```rust
/// use lateen::Owned;
/// use lateen_actor::{Actor, Context, Handled, MailboxConfig};
///
/// #[lateen::rpc(local)]
/// pub trait Counter {
///     async fn add(&self, n: u64) -> u64;
/// }
///
/// #[derive(Default)]
/// struct Tally(u64);
///
/// impl Actor<CounterRequest> for Tally {
///     type Reply = Owned<CounterResponse>;
///
///     fn handle(
///         &mut self,
///         req: CounterRequest,
///         cx: &mut Context<Self, CounterRequest>,
///     ) -> Handled<Self::Reply> {
///         match req {
///             CounterRequest::Add(n) => {
///                 self.0 += n;
///                 cx.reply(CounterResponse::Add(self.0))
///             }
///         }
///     }
/// }
///
/// # #[tokio::main]
/// # async fn main() {
/// let (counter, driver) = MailboxConfig::default().build(Tally::default());
/// tokio::spawn(driver);
///
/// let client = CounterClient::new(counter);
/// client.add(2).fire_and_forget().await.unwrap();
/// assert_eq!(client.add(3).await.unwrap(), 5);
/// # }
/// ```
pub trait Actor<S: ServiceRequest + 'static>: Send + Sized + 'static {
    /// What a call's reply comes back in. For a service whose results
    /// borrow nothing, that is [`Owned`]`<XxxResponse>`, the response moved
    /// back, and [`Context::reply`] makes one.
    type Reply: ReadReply<S>;

    /// Handles one request.
    ///
    /// The reply returned goes to the caller, or is dropped if the request
    /// was a tell.
    fn handle(&mut self, req: S, cx: &mut Context<Self, S>) -> Handled<Self::Reply>;

    /// Handles every request taken from the mailbox in one wake-up: as many
    /// as were waiting, up to
    /// [`MailboxConfig::max_batch`](crate::MailboxConfig::max_batch). The
    /// batch is whatever is ready; the actor never waits for more.
    ///
    /// By default this passes each to [`handle`](Self::handle) in turn.
    /// Override it to work across the batch, such as by writing once for
    /// all of it, then answering each request. Requests left in the batch
    /// when it returns are passed to `handle`.
    fn handle_batch(&mut self, batch: &mut Batch<'_, Self, S>) {
        while let Some((req, answer)) = batch.pop() {
            let handled = self.handle(req, batch.cx());
            answer.send(handled);
        }
    }
}

/// A handler's reply to one request.
///
/// Make one with [`Handled::reply`], or [`Context::reply`] for an
/// [`Owned`] reply.
#[must_use = "a request is answered by returning its reply"]
pub struct Handled<H> {
    // A struct, not the reply itself, so that a reply made later (such as
    // when another actor answers) can be a `Handled` too.
    reply: H,
}

impl<H> Handled<H> {
    /// Replies with `reply`.
    pub fn reply(reply: H) -> Self {
        Self { reply }
    }
}

impl<H> fmt::Debug for Handled<H> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Handled").finish_non_exhaustive()
    }
}

/// Where the reply to one request goes: to the caller that waits for it, or
/// nowhere, for a tell.
///
/// [`Batch::pop`] gives one with each request. Send the request's reply
/// through it; one dropped unsent fails the call with
/// [`CallError::Protocol`].
pub struct Answer<H> {
    reply: Option<ReplySender<H>>,
    service: &'static str,
    method: &'static str,
}

impl<H> Answer<H> {
    /// Sends the reply to the caller, if one is waiting.
    pub fn send(mut self, handled: Handled<H>) {
        if let Some(reply) = self.reply.take() {
            // Err if the caller stopped waiting, which is theirs to do.
            let _ = reply.send(Ok(handled.reply));
        }
    }

    /// Whether the request was a tell, whose reply goes nowhere.
    pub fn is_tell(&self) -> bool {
        self.reply.is_none()
    }

    /// The name of the method the request called.
    pub fn method(&self) -> &'static str {
        self.method
    }
}

impl<H> Drop for Answer<H> {
    fn drop(&mut self) {
        let Some(reply) = self.reply.take() else {
            return;
        };
        let (service, method) = (self.service, self.method);
        // Dropped while unwinding: the handler panicked with the request in
        // hand. The message is the one a server gives a panicking handler.
        let msg = if std::thread::panicking() {
            format!("handler panicked: {service}.{method}")
        } else {
            format!("the actor did not answer {service}.{method}")
        };
        let _ = reply.send(Err(CallError::Protocol(msg)));
    }
}

impl<H> fmt::Debug for Answer<H> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Answer")
            .field("method", &format_args!("{}.{}", self.service, self.method))
            .field("tell", &self.is_tell())
            .finish()
    }
}

/// The requests taken from an actor's mailbox in one wake-up, for
/// [`Actor::handle_batch`].
pub struct Batch<'b, A: Actor<S>, S: ServiceRequest + 'static> {
    letters: &'b mut VecDeque<Letter<S, A::Reply>>,
    cx: &'b mut Context<A, S>,
}

impl<'b, A: Actor<S>, S: ServiceRequest + 'static> Batch<'b, A, S> {
    pub(crate) fn new(
        letters: &'b mut VecDeque<Letter<S, A::Reply>>,
        cx: &'b mut Context<A, S>,
    ) -> Self {
        Self { letters, cx }
    }

    /// Takes the next request, in the order they arrived, with where its
    /// reply goes.
    pub fn pop(&mut self) -> Option<(S, Answer<A::Reply>)> {
        let Letter { req, reply } = self.letters.pop_front()?;
        let answer = Answer {
            reply,
            service: S::SERVICE,
            method: req.method(),
        };
        Some((req, answer))
    }

    /// How many requests are left.
    pub fn len(&self) -> usize {
        self.letters.len()
    }

    /// Whether every request has been taken.
    pub fn is_empty(&self) -> bool {
        self.letters.is_empty()
    }

    /// The actor's context, for the requests it sends.
    pub fn cx(&mut self) -> &mut Context<A, S> {
        self.cx
    }
}

impl<A: Actor<S>, S: ServiceRequest + 'static> fmt::Debug for Batch<'_, A, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Batch")
            .field("len", &self.len())
            .finish_non_exhaustive()
    }
}

/// What an actor's handlers reach beyond their own state: a reference to
/// the actor, and the requests it sends.
///
/// A tell sent through the context goes out after the handler returns, on
/// the actor's task, while the actor goes on taking requests: a handler
/// never waits on another actor, or on itself. Tells go out one at a time,
/// in the order they were sent, so each recipient gets them in that order.
/// While too many are waiting to go out
/// ([`MailboxConfig::max_outgoing`](crate::MailboxConfig::max_outgoing)),
/// the actor takes no more requests, so a recipient that falls behind slows
/// its senders.
///
/// A tell to this actor itself, with [`tell_self`](Self::tell_self), never
/// goes out: it waits for a later batch beside the mailbox.
pub struct Context<A: Actor<S>, S: ServiceRequest + 'static> {
    myself: WeakActorRef<S, A::Reply>,
    // Sent one at a time, from the front.
    outgoing: VecDeque<BoxFuture<'static, ()>>,
    // Told by this actor to itself, for a later batch.
    to_self: VecDeque<S>,
}

impl<A: Actor<S>, S: ServiceRequest + 'static> Context<A, S> {
    pub(crate) fn new(myself: WeakActorRef<S, A::Reply>) -> Self {
        Self {
            myself,
            outgoing: VecDeque::new(),
            to_self: VecDeque::new(),
        }
    }

    /// A reference to this actor. It is weak, so an actor that keeps it
    /// doesn't keep itself running.
    ///
    /// To tell this actor something from one of its handlers, use
    /// [`tell_self`](Self::tell_self), not [`tell`](Self::tell) with this
    /// reference: a tell through the mailbox may wait for room that only
    /// this actor, which is waiting for it to go out, can make.
    pub fn myself(&self) -> &WeakActorRef<S, A::Reply> {
        &self.myself
    }

    /// Tells `to` `req` once this handler has returned: to any sender of
    /// `R`'s tells, such as another actor's reference, or a transport.
    ///
    /// A tell that fails, such as one to an actor that has stopped, is
    /// dropped.
    pub fn tell<T, R>(&mut self, to: &T, req: R)
    where
        T: Transport<Tell<R>, Response = (), Error = TransportError>,
        R: Send + 'static,
    {
        let to = to.clone();
        self.outgoing.push_back(Box::pin(async move {
            let _ = to.call(Tell(req)).await;
        }));
    }

    /// Tells this actor `req`, to handle in a later batch.
    ///
    /// It doesn't go through the mailbox, so it never waits for room, and
    /// an actor can tell itself any number of times from one handler. Each
    /// batch takes up to half its requests from these, the oldest first, and
    /// the rest from the mailbox, so neither keeps the other waiting. With
    /// an odd [`max_batch`](crate::MailboxConfig::max_batch) the two take
    /// turns at the odd place, so batches of one alternate.
    ///
    /// It is dropped, as a failed [`tell`](Self::tell) is, if the mailbox
    /// would refuse it: once the actor is shutting down or stopping, or no
    /// [`ActorRef`](crate::ActorRef) to it is left.
    pub fn tell_self(&mut self, req: S) {
        if self.myself.accepts() {
            self.to_self.push_back(req);
        }
    }

    /// How many tells are waiting to go out.
    pub fn outgoing(&self) -> usize {
        self.outgoing.len()
    }

    /// Sends what is waiting to go out, in order, until one has to wait.
    pub(crate) fn poll_outgoing(&mut self, task: &mut task::Context<'_>) {
        while let Some(next) = self.outgoing.front_mut() {
            match next.as_mut().poll(task) {
                Poll::Ready(()) => {
                    self.outgoing.pop_front();
                }
                Poll::Pending => break,
            }
        }
    }

    /// The oldest request this actor told itself, if any is waiting.
    pub(crate) fn take_from_self(&mut self) -> Option<S> {
        self.to_self.pop_front()
    }

    /// How many requests this actor has told itself and not yet taken.
    pub(crate) fn waiting_on_self(&self) -> usize {
        self.to_self.len()
    }

    /// Drops what is waiting to go out, and what this actor told itself.
    pub(crate) fn clear_outgoing(&mut self) {
        self.outgoing.clear();
        self.to_self.clear();
    }
}

impl<A, S> Context<A, S>
where
    S: OwnedResponse + 'static,
    A: Actor<S, Reply = Owned<S::Owned>>,
{
    /// Replies with `response`, moved back to the caller as it is.
    pub fn reply(&self, response: Response<'_, S>) -> Handled<A::Reply> {
        Handled::reply(Owned::new::<S>(response))
    }
}

impl<A: Actor<S>, S: ServiceRequest + 'static> fmt::Debug for Context<A, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Context")
            .field("outgoing", &self.outgoing.len())
            .field("to_self", &self.to_self.len())
            .finish_non_exhaustive()
    }
}
