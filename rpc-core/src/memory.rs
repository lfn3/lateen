use crate::{
    Body, CallError, Dispatchers, EncodedReply, Format, TransportError, codec,
    local::Local,
    transport::{CarryRequest, ReadRequest, ServiceDispatcher, Transport},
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
/// A fire-and-forget request runs its handler before
/// [`fire_and_forget`](Transport::fire_and_forget) returns, so a handler that
/// sends to a service waiting on it never returns. Between services of one
/// process, use [`DirectTransport`](crate::DirectTransport). As on a server's
/// connection, the requests to one service are admitted one at a time, and
/// clones share one connection. A handler's panic reaches the caller.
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
}

impl<F: Format> Clone for InMemoryTransport<F> {
    fn clone(&self) -> Self {
        Self {
            local: Arc::clone(&self.local),
        }
    }
}

/// Builder for [`InMemoryTransport`].
pub struct InMemoryBuilder<F: Format> {
    dispatchers: Dispatchers<F>,
}

impl<F: Format> Default for InMemoryBuilder<F> {
    fn default() -> Self {
        Self {
            dispatchers: Dispatchers::new(),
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

    pub fn build(self) -> InMemoryTransport<F> {
        self.dispatchers.into()
    }
}

impl<F: Format> From<Dispatchers<F>> for InMemoryTransport<F> {
    fn from(dispatchers: Dispatchers<F>) -> Self {
        Self {
            local: Arc::new(dispatchers.into()),
        }
    }
}

impl<F: Format> InMemoryTransport<F> {
    pub fn builder() -> InMemoryBuilder<F> {
        InMemoryBuilder::default()
    }
}

impl<F: Format> Transport for InMemoryTransport<F> {
    type Format = F;
    type Held = Body<F>;

    async fn call<R: CarryRequest<F>>(&self, req: R) -> Result<EncodedReply<F>, CallError<!>> {
        // Encoding both ways, though both ends are here, keeps tests honest
        // about what would cross the wire. Unguarded, so a handler's panic
        // fails the test that made the call.
        let method = req.method_index();
        let body = codec::encode_request(req)?;
        let wire = match self.local.admit_unguarded(R::SERVICE, method, body).await {
            Ok(reply) => reply.await,
            Err(refusal) => refusal,
        };
        EncodedReply::from_wire(method, wire)
    }

    /// Runs the handler before returning, so fire-and-forget calls from one
    /// task run in order. One the server would drop, to an unknown service or
    /// method, is dropped here too.
    async fn fire_and_forget<R: CarryRequest<F>>(&self, req: R) -> Result<(), TransportError> {
        let method = req.method_index();
        let body = req
            .write_request()
            .map_err(|e| TransportError::Serialization(Box::new(e)))?;
        if let Ok(reply) = self.local.admit_unguarded(R::SERVICE, method, body).await {
            reply.await;
        }
        Ok(())
    }

    /// Nothing is queued, so this returns at once.
    async fn flush(&self) -> Result<(), TransportError> {
        Ok(())
    }
}
