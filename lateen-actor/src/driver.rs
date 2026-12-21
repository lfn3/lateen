//! Running an actor: [`MailboxConfig`], and the driver future that owns the
//! actor and feeds it its mailbox.

use crate::{
    actor::{Actor, Batch, Context},
    reference::{ActorRef, Letter, ReplySender, Shared, WeakActorRef},
};
use futures_util::{FutureExt, StreamExt};
use lateen::{BoxFuture, CallError, InFlight, ServiceRequest, Shutdown, TransportError, queue};
use std::{
    collections::VecDeque,
    future::{Future, poll_fn},
    panic::{self, AssertUnwindSafe},
    sync::Arc,
    task::{self, Poll},
};

/// The default for [`MailboxConfig::queue_len`].
pub const DEFAULT_QUEUE_LEN: usize = 1024;

/// The default for [`MailboxConfig::max_batch`].
pub const DEFAULT_MAX_BATCH: usize = 64;

/// The default for [`MailboxConfig::max_outgoing`].
pub const DEFAULT_MAX_OUTGOING: usize = 1024;

/// How an actor's mailbox is set up, and how it shuts down. Start an actor
/// with [`build`](Self::build).
#[derive(Clone, Debug)]
pub struct MailboxConfig {
    queue_len: usize,
    max_batch: usize,
    max_outgoing: usize,
    shutdown: Option<(Shutdown, InFlight)>,
}

impl Default for MailboxConfig {
    fn default() -> Self {
        Self {
            queue_len: DEFAULT_QUEUE_LEN,
            max_batch: DEFAULT_MAX_BATCH,
            max_outgoing: DEFAULT_MAX_OUTGOING,
            shutdown: None,
        }
    }
}

impl MailboxConfig {
    /// Sets how many requests the mailbox holds, at least one. Once it is
    /// full, a sender waits for room. Defaults to [`DEFAULT_QUEUE_LEN`].
    pub fn queue_len(mut self, len: usize) -> Self {
        self.queue_len = len;
        self
    }

    /// Sets the most requests handed to
    /// [`Actor::handle_batch`] in one wake-up, at least one. Defaults to
    /// [`DEFAULT_MAX_BATCH`].
    pub fn max_batch(mut self, len: usize) -> Self {
        self.max_batch = len;
        self
    }

    /// Sets how many tells the actor's handlers can have waiting to go out
    /// (see [`Context`]) before it stops taking requests, at least one.
    /// Defaults to [`DEFAULT_MAX_OUTGOING`].
    pub fn max_outgoing(mut self, len: usize) -> Self {
        self.max_outgoing = len;
        self
    }

    /// Stops the actor when `shutdown` is triggered, whoever still holds a
    /// reference to it, settling the requests in its mailbox as `in_flight`
    /// says.
    ///
    /// Once it is triggered, new requests, and senders waiting for room, are
    /// refused with [`TransportError::ShuttingDown`]. The actor handles what
    /// is already in its mailbox, and sends what its handlers sent, until
    /// `in_flight` says to stop: at once for [`InFlight::Cancel`], at its
    /// deadline for [`InFlight::Grace`], and never for
    /// [`InFlight::Continue`]. Calls still in the mailbox then fail with
    /// `ShuttingDown`, since they did not run, and unsent tells are dropped.
    /// The actor is then dropped, and with it the references it holds, so
    /// actors that hold each other's references stop too.
    pub fn shutdown(mut self, shutdown: Shutdown, in_flight: InFlight) -> Self {
        self.shutdown = Some((shutdown, in_flight));
        self
    }

    /// Creates the actor's reference and the future that runs it, without
    /// spawning anything.
    ///
    /// The driver owns the actor, and runs all of it on whichever task polls
    /// it: spawn it, or poll it alongside the senders. It completes once
    /// every [`ActorRef`] to the actor has been dropped and its mailbox is
    /// empty, once it has shut down (see [`shutdown`](Self::shutdown)), or
    /// once a handler panics, and drops the actor as it does. Until it is
    /// polled, requests wait in the mailbox; once it completes or is
    /// dropped, they fail with [`TransportError::ConnectionClosed`], or
    /// `ShuttingDown` after a shutdown.
    ///
    /// A handler that panics fails the call it was handling with
    /// [`CallError::Protocol`], as a server does, and stops the actor, since
    /// its state may be half-changed: the calls still in its mailbox fail
    /// with `ConnectionClosed`.
    pub fn build<S, A>(self, actor: A) -> (ActorRef<S, A::Reply>, impl Future<Output = ()> + Send)
    where
        S: ServiceRequest + 'static,
        A: Actor<S>,
    {
        let (queue, mail) = queue::bounded(self.queue_len);
        let shared = Arc::new(Shared {
            queue,
            shutdown: self.shutdown.as_ref().map(|(shutdown, _)| shutdown.clone()),
        });
        let driver = Driver {
            actor: Some(actor),
            cx: Context::new(WeakActorRef::new(Arc::downgrade(&shared))),
            mail: Some(mail),
            batch: VecDeque::new(),
            max_batch: self.max_batch.max(1),
            max_outgoing: self.max_outgoing.max(1),
            self_first: true,
            phase: Phase::Running(self.shutdown.map(|(shutdown, in_flight)| {
                let triggered: BoxFuture<'static, ()> = Box::pin(shutdown.triggered());
                (triggered, in_flight)
            })),
        };
        (ActorRef::new(shared), drive(driver))
    }
}

/// Starts `actor` on the current tokio runtime, and returns its reference:
/// [`MailboxConfig::build`], with its driver spawned.
///
/// # Panics
///
/// If called outside a tokio runtime, as `tokio::spawn` does.
#[cfg(feature = "tokio")]
pub fn spawn<S, A>(actor: A, config: MailboxConfig) -> ActorRef<S, A::Reply>
where
    S: ServiceRequest + 'static,
    A: Actor<S>,
{
    let (actor, driver) = config.build(actor);
    tokio::spawn(driver);
    actor
}

/// Where the driver is in stopping.
enum Phase {
    /// Taking requests, until the shutdown, if any, is triggered.
    Running(Option<(BoxFuture<'static, ()>, InFlight)>),
    /// Triggered: the mailbox is closed, and the actor has until the
    /// deadline to handle what is in it.
    Draining(BoxFuture<'static, ()>),
    /// Done: the actor has been dropped.
    Stopped,
}

/// Owns the actor and feeds it its mailbox.
struct Driver<A: Actor<S>, S: ServiceRequest + 'static> {
    // `None` once stopped.
    actor: Option<A>,
    cx: Context<A, S>,
    // `None` once the mailbox has closed and run dry.
    mail: Option<queue::Receiver<Letter<S, A::Reply>>>,
    // Taken from the mailbox for the next `handle_batch`; kept to reuse its
    // memory.
    batch: VecDeque<Letter<S, A::Reply>>,
    max_batch: usize,
    max_outgoing: usize,
    // Whether the actor's own queue gets the odd place in the next batch:
    // they take turns, so with batches of one neither keeps the other
    // waiting.
    self_first: bool,
    phase: Phase,
}

/// Runs `driver` until the actor stops.
async fn drive<A: Actor<S>, S: ServiceRequest + 'static>(mut driver: Driver<A, S>) {
    poll_fn(|task| driver.poll(task)).await;
}

impl<A: Actor<S>, S: ServiceRequest + 'static> Driver<A, S> {
    fn poll(&mut self, task: &mut task::Context<'_>) -> Poll<()> {
        self.advance(task);
        if matches!(self.phase, Phase::Stopped) {
            return Poll::Ready(());
        }

        self.cx.poll_outgoing(task);
        let mut taken = 0;
        // While too many tells wait to go out, take nothing more, so a
        // recipient that falls behind slows the senders feeding this actor.
        if self.cx.outgoing() < self.max_outgoing {
            taken = self.take(task);
            if !self.batch.is_empty() && !self.handle_batch() {
                self.stop(|| TransportError::ConnectionClosed);
                return Poll::Ready(());
            }
            // Send what the handlers sent, so a tell that needn't wait goes
            // now.
            self.cx.poll_outgoing(task);
        }

        if self.mail.is_none() && self.cx.outgoing() == 0 && self.cx.waiting_on_self() == 0 {
            self.stop(|| TransportError::ConnectionClosed);
            return Poll::Ready(());
        }
        // The mailbox may hold more, or the actor told itself more, and
        // nothing else will wake us for either. While too many tells wait to
        // go out, the first of them to go wakes us instead. Yielding between
        // batches keeps a busy actor from holding its thread.
        let open = self.cx.outgoing() < self.max_outgoing;
        if taken == self.max_batch || (open && self.cx.waiting_on_self() > 0) {
            task.waker().wake_by_ref();
        }
        Poll::Pending
    }

    /// Moves on as far as the shutdown trigger and deadline allow.
    fn advance(&mut self, task: &mut task::Context<'_>) {
        if let Phase::Running(Some((triggered, in_flight))) = &mut self.phase
            && triggered.poll_unpin(task).is_ready()
        {
            let deadline = in_flight.until_cancelled();
            if let Some(mail) = &mut self.mail {
                mail.close();
            }
            self.phase = Phase::Draining(deadline);
        }
        // In the same pass as the trigger, so `InFlight::Cancel` cancels at
        // once.
        if let Phase::Draining(deadline) = &mut self.phase
            && deadline.poll_unpin(task).is_ready()
        {
            self.stop(|| TransportError::ShuttingDown);
        }
    }

    /// Takes a batch: up to half of it from what the actor told itself, the
    /// rest from the mailbox, freeing each letter's place, and then from
    /// what the actor told itself again if the mailbox had too few. Returns
    /// how many it took.
    ///
    /// For an odd `max_batch`, the two sides take turns to get the odd
    /// place, so with batches of one they alternate.
    fn take(&mut self, task: &mut task::Context<'_>) -> usize {
        let start = self.batch.len();
        let share = (self.max_batch + usize::from(self.self_first)) / 2;
        self.self_first = !self.self_first;
        self.take_from_self(share);
        while self.batch.len() < self.max_batch
            && let Some(mail) = &mut self.mail
        {
            match mail.poll_next_unpin(task) {
                Poll::Ready(Some(letter)) => self.batch.push_back(letter),
                Poll::Ready(None) => self.mail = None,
                Poll::Pending => break,
            }
        }
        self.take_from_self(self.max_batch);
        self.batch.len() - start
    }

    /// Takes what the actor told itself until the batch holds `up_to`.
    fn take_from_self(&mut self, up_to: usize) {
        while self.batch.len() < up_to
            && let Some(req) = self.cx.take_from_self()
        {
            self.batch.push_back(Letter { req, reply: None });
        }
    }

    /// Hands the batch to the actor. Returns false if a handler panicked.
    fn handle_batch(&mut self) -> bool {
        let Some(actor) = &mut self.actor else {
            return true;
        };
        let mut batch = Batch::new(&mut self.batch, &mut self.cx);
        panic::catch_unwind(AssertUnwindSafe(|| {
            actor.handle_batch(&mut batch);
            // Whatever `handle_batch` left, one at a time.
            while let Some((req, answer)) = batch.pop() {
                let handled = actor.handle(req, batch.cx());
                answer.send(handled);
            }
        }))
        .is_ok()
    }

    /// Stops the actor: closes the mailbox, fails the calls left in it with
    /// `error()`, drops the tells waiting to go out, and drops the actor.
    fn stop(&mut self, error: fn() -> TransportError) {
        let fail = |reply: Option<ReplySender<A::Reply>>| {
            if let Some(reply) = reply {
                let _ = reply.send(Err(CallError::Transport(error())));
            }
        };
        for letter in self.batch.drain(..) {
            fail(letter.reply);
        }
        if let Some(mut mail) = self.mail.take() {
            // Closed first, so this ends once the letters queued are taken.
            mail.close();
            while let Some(letter) = mail.try_recv() {
                fail(letter.reply);
            }
        }
        self.cx.clear_outgoing();
        // Dropped inside `catch_unwind`: a panic from the actor's destructor
        // must not reach whoever polls the driver.
        let actor = self.actor.take();
        let _ = panic::catch_unwind(AssertUnwindSafe(move || drop(actor)));
        self.phase = Phase::Stopped;
    }
}
