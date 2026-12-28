use crate::{
    BoxFuture, CallError, Dispatchers, EncodedReply, Format, Shutdown, Shutdownable,
    TransportError, WireResponse, codec,
    dispatch::shut_down_all,
    local::Local,
    transport::{CarryRequest, Flush, ReadRequest, ServiceDispatcher, Tell, Transport},
};
use futures_util::future::{FutureExt, Shared};
use std::sync::{Arc, Mutex, PoisonError};

/// An in-process [`Transport`] that dispatches calls directly to registered
/// handlers without any networking.
///
/// Ideal for unit tests: no ports, no sockets, no spawned servers needed.
/// Requests and replies still go through format `F`, so with the format
/// a server uses, tests exercise the same encoding as production. With
/// [`Direct`](crate::Direct), values are moved rather than encoded, which
/// also serves local services.
///
/// Sending a [`Tell`] runs its handler before it returns, so a handler that
/// sends to a service waiting on it never returns. Between services of one
/// process, use [`DirectTransport`](crate::DirectTransport). As on a server's
/// connection, the requests to one service are admitted one at a time, and
/// clones share one connection. A handler's panic reaches the caller.
///
/// Every handler runs on its caller's task, so on shutdown (see
/// [`InMemoryBuilder::shutdown`] and [`Shutdownable`]) the requests in
/// flight finish, or are dropped, with their callers.
///
/// # Example
/// ```rust
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/greeter.rs"));
/// use lateen_core::{Direct, InMemoryTransport};
///
/// # fn main() {
/// let transport = InMemoryTransport::<Direct>::builder()
///     .register(Greeter)
///     .build();
/// # }
/// ```
pub struct InMemoryTransport<F: Format> {
    local: Arc<Local<F>>,
    // Its own, so shutting it down leaves alone the `Shutdown` it was given.
    shutdown: Shutdown,
    closing: Arc<Mutex<Option<Closing>>>,
}

/// Takes the dispatchers away and shuts their services down. Made once, by
/// whoever closes first, and kept here, so if that caller drops it partway
/// the next one carries on with the dispatchers it had taken.
type Closing = Shared<BoxFuture<'static, ()>>;

impl<F: Format> Clone for InMemoryTransport<F> {
    fn clone(&self) -> Self {
        Self {
            local: Arc::clone(&self.local),
            shutdown: self.shutdown.clone(),
            closing: Arc::clone(&self.closing),
        }
    }
}

/// Builder for [`InMemoryTransport`].
pub struct InMemoryBuilder<F: Format> {
    dispatchers: Dispatchers<F>,
    shutdown: Option<Shutdown>,
}

impl<F: Format> Default for InMemoryBuilder<F> {
    fn default() -> Self {
        Self {
            dispatchers: Dispatchers::new(),
            shutdown: None,
        }
    }
}

impl<F: Format> InMemoryBuilder<F> {
    pub fn register<D: ServiceDispatcher>(mut self, dispatcher: D) -> Self
    where
        for<'a> D::Request<'a>: ReadRequest<'a, F>,
    {
        self.dispatchers = self.dispatchers.register(dispatcher);
        self
    }

    /// Shuts the transport down when `shutdown` is triggered, whoever still
    /// holds it.
    ///
    /// The transport has no driver, so its first request after the trigger
    /// carries it out, as [`Shutdownable::shutdown`] does: it takes each
    /// service's dispatcher away, once the admission in progress for it has
    /// finished, and shuts the service down (see
    /// [`ServiceDispatcher::shutdown`]). Then it is refused, as are all later
    /// requests, with [`TransportError::ShuttingDown`]. A dispatcher, and
    /// the handler it holds, is dropped once its shutdown and the requests
    /// it is running have finished.
    ///
    /// Later requests are refused without waiting for that, so a service's
    /// shutdown can make requests of this transport. If the request carrying
    /// it out is dropped first, the next request, or `Shutdownable::shutdown`,
    /// carries on where it stopped.
    ///
    /// The transport listens to a [child](Shutdown::child) of `shutdown`, so
    /// shutting it down through `Shutdownable` leaves `shutdown` alone.
    pub fn shutdown(mut self, shutdown: Shutdown) -> Self {
        self.shutdown = Some(shutdown);
        self
    }

    pub fn build(self) -> InMemoryTransport<F> {
        InMemoryTransport {
            local: Arc::new(self.dispatchers.into()),
            closing: Arc::default(),
            shutdown: self
                .shutdown
                .as_ref()
                .map_or_else(Shutdown::new, Shutdown::child),
        }
    }
}

impl<F: Format> From<Dispatchers<F>> for InMemoryTransport<F> {
    fn from(dispatchers: Dispatchers<F>) -> Self {
        InMemoryBuilder {
            dispatchers,
            shutdown: None,
        }
        .build()
    }
}

impl<F: Format> InMemoryTransport<F> {
    pub fn builder() -> InMemoryBuilder<F> {
        InMemoryBuilder::default()
    }

    /// Once the shutdown is triggered, carries out the closing if no one else
    /// is, and returns `true`, for the request about to be admitted to be
    /// refused.
    async fn close_if_triggered(&self) -> bool {
        if !self.shutdown.is_triggered() {
            return false;
        }
        let (closing, carried) = self.closing();
        // Not awaited while another carries it out, so a request made by a
        // service's shutdown is refused rather than waiting for itself.
        if !carried {
            closing.await;
        }
        true
    }

    /// The closing, and whether anyone else is carrying it out. Made on the
    /// first call. Its dispatchers are taken once, so each service is shut
    /// down once.
    fn closing(&self) -> (Closing, bool) {
        let mut closing = self.closing.lock().unwrap_or_else(PoisonError::into_inner);
        let closing = closing.get_or_insert_with(|| {
            let local = Arc::clone(&self.local);
            let close: BoxFuture<'static, ()> =
                Box::pin(async move { shut_down_all(local.close().await).await });
            close.shared()
        });
        // One copy is kept here; any other is someone awaiting it. Done once
        // `None`.
        let carried = closing.strong_count().is_none_or(|n| n > 1);
        (closing.clone(), carried)
    }

    /// Takes the dispatchers away, if no one has, and shuts their services
    /// down, completing once they have.
    fn close(&self) -> Closing {
        self.closing().0
    }
}

/// Refuses later requests, then takes each service's dispatcher away, once
/// the admission in progress for it has finished, and shuts the service down
/// (see [`ServiceDispatcher::shutdown`]). Completes once every service has
/// been shut down, whether by this or by a request made after the trigger.
///
/// Calls already admitted run on their callers' tasks, so this doesn't wait
/// for them.
impl<F: Format> Shutdownable for InMemoryTransport<F> {
    fn shutdown(&self) -> impl Future<Output = ()> + Send {
        self.shutdown.trigger();
        self.close()
    }
}

impl<F: Format, R: CarryRequest<F>> Transport<R> for InMemoryTransport<F> {
    type Response = EncodedReply<F>;
    type Error = CallError<!>;

    async fn call(&self, req: R) -> Result<EncodedReply<F>, CallError<!>> {
        // Encoding both ways, though both ends are here, keeps tests honest
        // about what would cross the wire. Unguarded, so a handler's panic
        // fails the test that made the call.
        let method = req.method_index();
        let body = codec::encode_request(req)?;
        if self.close_if_triggered().await {
            return Err(CallError::Transport(TransportError::ShuttingDown));
        }
        let wire = match self.local.admit_unguarded(R::SERVICE, method, body).await {
            Ok(reply) => reply.await,
            Err(refusal) => refusal,
        };
        EncodedReply::from_wire(method, wire)
    }
}

impl<F: Format, R: CarryRequest<F>> Transport<Tell<R>> for InMemoryTransport<F> {
    type Response = ();
    type Error = TransportError;

    /// Runs the handler before returning, so fire-and-forget calls from one
    /// task run in order. One the server would drop, to an unknown service or
    /// method, is dropped here too.
    async fn call(&self, Tell(req): Tell<R>) -> Result<(), TransportError> {
        let method = req.method_index();
        let body = codec::encode_request(req)?;
        if self.close_if_triggered().await {
            return Err(TransportError::ShuttingDown);
        }
        match self.local.admit_unguarded(R::SERVICE, method, body).await {
            Ok(reply) => {
                reply.await;
            }
            Err(WireResponse::ShuttingDown) => return Err(TransportError::ShuttingDown),
            Err(_dropped) => {}
        }
        Ok(())
    }
}

impl<F: Format> Flush for InMemoryTransport<F> {
    /// Nothing is queued, so this returns at once.
    async fn flush(&self) -> Result<(), TransportError> {
        Ok(())
    }
}
