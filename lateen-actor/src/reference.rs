//! The sending side of a mailbox: [`ActorRef`], [`WeakActorRef`] and
//! [`Mailbox`], and the bounded queue they share with the actor's driver.

use async_lock::{Semaphore, SemaphoreGuardArc};
use futures_channel::{
    mpsc::UnboundedSender,
    oneshot::{self, Receiver},
};
use lateen::{
    BoxFuture, CallError, Flush, Owned, OwnedResponse, ReadReply, Reply, ServiceDispatcher,
    ServiceRequest, Shutdown, Tell, Transport, TransportError,
};
use std::{
    fmt,
    sync::{Arc, Weak},
};

/// Where the actor sends a call's reply: the reply the actor chose, or why
/// there is none.
pub(crate) type ReplySender<H> = oneshot::Sender<Result<H, CallError<!>>>;

/// A request taken from the mailbox: the request, and where its reply goes,
/// `None` for a tell.
pub(crate) struct Letter<S, H> {
    pub(crate) req: S,
    pub(crate) reply: Option<ReplySender<H>>,
}

/// A letter in the mailbox, holding its place until the actor takes it.
pub(crate) struct Queued<S, H> {
    pub(crate) letter: Letter<S, H>,
    pub(crate) _room: SemaphoreGuardArc,
}

/// What every reference to one actor shares.
pub(crate) struct Shared<S, H> {
    // Unbounded: `room` bounds it. A sender takes its place before sending,
    // and the driver frees it as it takes the letter, as `DirectTransport`
    // does.
    pub(crate) queue: UnboundedSender<Queued<S, H>>,
    pub(crate) room: Arc<Semaphore>,
    // Checked by senders, so a request made after the trigger is refused
    // even before the driver has seen it.
    pub(crate) shutdown: Option<Shutdown>,
}

// More permits than senders can be waiting for: adding them wakes every one.
const WAKE_EVERY_SENDER: usize = usize::MAX >> 2;

impl<S, H> Shared<S, H> {
    fn is_shutting_down(&self) -> bool {
        self.shutdown.as_ref().is_some_and(Shutdown::is_triggered)
    }

    /// Why a request found the mailbox closed: shutting down, or the actor
    /// has stopped.
    fn refusal(&self) -> TransportError {
        if self.is_shutting_down() {
            TransportError::ShuttingDown
        } else {
            TransportError::ConnectionClosed
        }
    }

    /// Closes the mailbox: later requests are refused, and senders waiting
    /// for room wake to find it closed. Letters already queued stay for the
    /// driver.
    pub(crate) fn close(&self) {
        self.queue.close_channel();
        self.room.add_permits(WAKE_EVERY_SENDER);
    }

    /// Puts `letter` in the mailbox once there is room for it.
    async fn enqueue(&self, letter: Letter<S, H>) -> Result<(), TransportError> {
        if self.queue.is_closed() || self.is_shutting_down() {
            return Err(self.refusal());
        }
        let room = self.room.acquire_arc().await;
        // Closing frees places to wake the senders waiting for one.
        if self.queue.is_closed() || self.is_shutting_down() {
            return Err(self.refusal());
        }
        // Fails only if the mailbox closed since the check above, so the
        // letter was not queued and will not be handled.
        self.queue
            .unbounded_send(Queued {
                letter,
                _room: room,
            })
            .map_err(|_| self.refusal())
    }

    /// Queues `req` as a call, returning where its reply will arrive.
    async fn call(&self, req: S) -> Result<Receiver<Result<H, CallError<!>>>, TransportError> {
        let (reply, receiver) = oneshot::channel();
        self.enqueue(Letter {
            req,
            reply: Some(reply),
        })
        .await?;
        Ok(receiver)
    }
}

/// The reply to a call queued with [`Shared::call`].
async fn reply<H>(receiver: Receiver<Result<H, CallError<!>>>) -> Result<H, CallError<!>> {
    // The actor dropped the reply unsent: it stopped before handling it.
    receiver
        .await
        .unwrap_or(Err(CallError::Transport(TransportError::ConnectionClosed)))
}

/// A reference to one actor: a transport for its service `S` alone.
///
/// It implements [`Transport<S>`], [`Transport<Tell<S>>`](Transport) and
/// [`Flush`], so the generated client for `S` takes it, and a client for any
/// other service does not compile. A request moves into the actor's mailbox
/// as it is: nothing is encoded, routed by name or downcast.
///
/// - A call waits for the actor to handle it, and returns the reply the
///   actor gave, an `H`. For a service whose results borrow nothing that is
///   [`Owned`], the response moved back.
/// - A tell returns once it is in the mailbox, without waiting for the actor
///   to handle it, so an actor can tell itself, or an actor that tells it
///   back, without waiting on itself.
/// - Both wait while the mailbox is full, so a busy actor slows its senders
///   rather than piling up their requests.
///
/// The requests from one task arrive in the order it sent them. Clones share
/// one mailbox. A reference keeps the actor running (see
/// [`MailboxConfig::build`](crate::MailboxConfig::build)); a
/// [`WeakActorRef`] doesn't.
///
/// A request the actor refuses fails with [`TransportError::ShuttingDown`]
/// once its shutdown is triggered, and with
/// [`TransportError::ConnectionClosed`] once it has stopped for any other
/// reason, such as a panic.
pub struct ActorRef<S, H = Owned<<S as OwnedResponse>::Owned>> {
    shared: Arc<Shared<S, H>>,
}

impl<S, H> ActorRef<S, H> {
    pub(crate) fn new(shared: Arc<Shared<S, H>>) -> Self {
        Self { shared }
    }

    /// A reference that does not keep the actor running.
    pub fn downgrade(&self) -> WeakActorRef<S, H> {
        WeakActorRef {
            shared: Arc::downgrade(&self.shared),
        }
    }

    /// The actor's mailbox as a [`ServiceDispatcher`], for a server to
    /// deliver requests to. It holds a reference, so it keeps the actor
    /// running as long as the server holds it.
    pub fn mailbox(&self) -> Mailbox<S, H> {
        Mailbox {
            actor: self.clone(),
        }
    }
}

impl<S, H> Clone for ActorRef<S, H> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<S, H> fmt::Debug for ActorRef<S, H> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ActorRef")
            .field("closed", &self.shared.queue.is_closed())
            .finish_non_exhaustive()
    }
}

impl<S, H> Transport<S> for ActorRef<S, H>
where
    S: ServiceRequest + 'static,
    H: ReadReply<S>,
{
    type Response = H;
    type Error = CallError<!>;

    /// Queues `req` once there is room, and waits for the actor's reply.
    ///
    /// Dropping the call stops the wait, but not the request: once queued,
    /// the actor handles it whoever is waiting.
    async fn call(&self, req: S) -> Result<H, CallError<!>> {
        let receiver = self.shared.call(req).await?;
        reply(receiver).await
    }
}

// Disjoint from the impl above: `S` and `Tell<S>` can't be the same type.
impl<S, H> Transport<Tell<S>> for ActorRef<S, H>
where
    S: ServiceRequest + 'static,
    H: ReadReply<S>,
{
    type Response = ();
    type Error = TransportError;

    /// Returns once there is room and the request is queued, without waiting
    /// for the actor to handle it.
    async fn call(&self, Tell(req): Tell<S>) -> Result<(), TransportError> {
        self.shared.enqueue(Letter { req, reply: None }).await
    }
}

impl<S, H> Flush for ActorRef<S, H>
where
    S: ServiceRequest + 'static,
    H: ReadReply<S>,
{
    /// A request is delivered once it is queued, so this returns at once.
    async fn flush(&self) -> Result<(), TransportError> {
        Ok(())
    }
}

/// An [`ActorRef`] that does not keep the actor running, for an actor to
/// hold a reference to itself, or to an actor that holds one to it.
///
/// Once every `ActorRef` to the actor has been dropped, its requests fail
/// with [`TransportError::ConnectionClosed`].
pub struct WeakActorRef<S, H = Owned<<S as OwnedResponse>::Owned>> {
    shared: Weak<Shared<S, H>>,
}

impl<S, H> WeakActorRef<S, H> {
    pub(crate) fn new(shared: Weak<Shared<S, H>>) -> Self {
        Self { shared }
    }

    /// The reference, if any `ActorRef` to the actor is still alive.
    pub fn upgrade(&self) -> Option<ActorRef<S, H>> {
        self.shared.upgrade().map(ActorRef::new)
    }
}

impl<S, H> Clone for WeakActorRef<S, H> {
    fn clone(&self) -> Self {
        Self {
            shared: Weak::clone(&self.shared),
        }
    }
}

impl<S, H> fmt::Debug for WeakActorRef<S, H> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WeakActorRef").finish_non_exhaustive()
    }
}

impl<S, H, R> Transport<R> for WeakActorRef<S, H>
where
    S: Send + 'static,
    H: Send + 'static,
    R: Send,
    ActorRef<S, H>: Transport<R, Error: From<TransportError>>,
{
    type Response = <ActorRef<S, H> as Transport<R>>::Response;
    type Error = <ActorRef<S, H> as Transport<R>>::Error;

    async fn call(&self, req: R) -> Result<Self::Response, Self::Error> {
        let actor = self.upgrade().ok_or(TransportError::ConnectionClosed)?;
        actor.call(req).await
    }
}

impl<S, H> Flush for WeakActorRef<S, H>
where
    S: Send + 'static,
    H: Send + 'static,
{
    async fn flush(&self) -> Result<(), TransportError> {
        Ok(())
    }
}

/// An actor's mailbox as a [`ServiceDispatcher`]: a server, such as the TCP
/// `Server`, delivers requests to the actor through it.
///
/// Admitting a request puts it in the mailbox, waiting while the mailbox is
/// full, so the actor's pressure reaches the connection that sent it, and a
/// connection's requests reach the actor in the order they were sent. The
/// reply then waits for the actor to handle it. Make one with
/// [`ActorRef::mailbox`].
///
/// A dispatcher has no way to refuse a request, so one that reaches a
/// stopped actor panics, and the server answers it with
/// [`CallError::Protocol`]. Stop the server with the same
/// [`Shutdown`] as the actor to refuse requests before they reach it.
///
/// It serves an actor whose replies are [`Owned`], which can be handed to
/// the server as the response itself.
pub struct Mailbox<S, H = Owned<<S as OwnedResponse>::Owned>> {
    actor: ActorRef<S, H>,
}

impl<S, H> Clone for Mailbox<S, H> {
    fn clone(&self) -> Self {
        Self {
            actor: self.actor.clone(),
        }
    }
}

impl<S, H> fmt::Debug for Mailbox<S, H> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Mailbox").field(&self.actor).finish()
    }
}

impl<S, V> ServiceDispatcher for Mailbox<S, Owned<V>>
where
    S: OwnedResponse<Owned = V> + 'static,
    V: Send + 'static,
{
    type Request<'a> = S;

    // Admitting yields the future that waits for the reply: the two steps
    // of `ServiceDispatcher::dispatch`.
    #[allow(clippy::async_yields_async)]
    fn dispatch<'a>(&'a self, req: S) -> BoxFuture<'a, Reply<'a, S>> {
        Box::pin(async move {
            let method = req.method();
            let receiver = match self.actor.shared.call(req).await {
                Ok(receiver) => receiver,
                Err(e) => panic!("{}'s actor refused {method}: {e}", S::SERVICE),
            };
            let reply: Reply<'a, S> = Box::pin(async move {
                let mut owned = match reply(receiver).await {
                    Ok(owned) => owned,
                    Err(e) => panic!("{}'s actor did not answer {method}: {e}", S::SERVICE),
                };
                match ReadReply::<S>::read(&mut owned) {
                    // Both return their argument: this turns the response read
                    // from `owned` into one that outlives it.
                    Ok(response) => S::lend(S::own(response)),
                    Err(e) => panic!("{}'s actor gave an unreadable reply: {e}", S::SERVICE),
                }
            });
            reply
        })
    }
}
