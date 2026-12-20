use crate::{
    CallError, Dispatchers, Format, Shutdown, TransportError, WireResponse, codec,
    local::Local,
    transport::{CarryRequest, Flush, ReadRequest, ServiceDispatcher, Tell, Transport},
};
use std::sync::Arc;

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
/// [`InMemoryBuilder::shutdown`]) the requests in flight finish, or are
/// dropped, with their callers.
///
/// # Example
/// ```rust
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/greeter.rs"));
/// use rpc_core::{Direct, InMemoryTransport};
///
/// # fn main() {
/// let transport = InMemoryTransport::<Direct>::builder()
///     .register(Greeter)
///     .build();
/// # }
/// ```
pub struct InMemoryTransport<F: Format> {
    local: Arc<Local<F>>,
    shutdown: Option<Shutdown>,
}

impl<F: Format> Clone for InMemoryTransport<F> {
    fn clone(&self) -> Self {
        Self {
            local: Arc::clone(&self.local),
            shutdown: self.shutdown.clone(),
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
    /// carries it out: it takes each service's dispatcher away, once the
    /// admission in progress for it has finished, and is refused, as are
    /// all later requests, with [`TransportError::ShuttingDown`]. A
    /// dispatcher, and the handler it holds, is dropped once the requests it
    /// is running have finished.
    pub fn shutdown(mut self, shutdown: Shutdown) -> Self {
        self.shutdown = Some(shutdown);
        self
    }

    pub fn build(self) -> InMemoryTransport<F> {
        InMemoryTransport {
            local: Arc::new(self.dispatchers.into()),
            shutdown: self.shutdown,
        }
    }
}

impl<F: Format> From<Dispatchers<F>> for InMemoryTransport<F> {
    fn from(dispatchers: Dispatchers<F>) -> Self {
        Self {
            local: Arc::new(dispatchers.into()),
            shutdown: None,
        }
    }
}

impl<F: Format> InMemoryTransport<F> {
    pub fn builder() -> InMemoryBuilder<F> {
        InMemoryBuilder::default()
    }

    /// Takes the dispatchers away once the shutdown is triggered, so the
    /// request about to be admitted is refused.
    async fn close_if_triggered(&self) {
        if self.shutdown.as_ref().is_some_and(Shutdown::is_triggered) {
            self.local.close().await;
        }
    }
}

impl<F: Format, R: CarryRequest<F>> Transport<R> for InMemoryTransport<F> {
    type Response = R::Response;
    type Error = CallError<!>;

    async fn call(&self, req: R) -> Result<R::Response, CallError<!>> {
        // Encoding both ways, though both ends are here, keeps tests honest
        // about what would cross the wire. Unguarded, so a handler's panic
        // fails the test that made the call.
        let method = req.method_index();
        let body = codec::encode_request(req)?;
        self.close_if_triggered().await;
        let wire = match self.local.admit_unguarded(R::SERVICE, method, body).await {
            Ok(reply) => reply.await,
            Err(refusal) => refusal,
        };
        codec::decode_reply::<F, R>(method, wire)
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
        let body = req
            .write_request()
            .map_err(|e| TransportError::Serialization(Box::new(e)))?;
        self.close_if_triggered().await;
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
