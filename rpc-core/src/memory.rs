use crate::{
    CallError, Dispatchers, Format, TransportError, codec,
    transport::{CarryRequest, ServiceDispatcher, Transport},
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
/// process, use [`DirectTransport`](crate::DirectTransport).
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
    dispatchers: Arc<Dispatchers<F>>,
}

impl<F: Format> Clone for InMemoryTransport<F> {
    fn clone(&self) -> Self {
        Self {
            dispatchers: Arc::clone(&self.dispatchers),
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
        D::Request: CarryRequest<F>,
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
            dispatchers: Arc::new(dispatchers),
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

    async fn call<R: CarryRequest<F>>(&self, req: R) -> Result<R::Response, CallError<!>> {
        // Answer an unknown service the way the TCP server does, so callers see
        // `CallError::Protocol` on either transport.
        let Some(dispatcher) = self.dispatchers.get(R::SERVICE) else {
            return Err(CallError::Protocol(format!(
                "unknown service: {}",
                R::SERVICE
            )));
        };
        // Encoding both ways, though both ends are here, keeps tests honest
        // about what would cross the wire. Not `Dispatchers::admit`, so a
        // handler's panic reaches the caller.
        let method = req.method_index();
        let body = codec::encode_request(req)?;
        let wire = match dispatcher.dispatch(method, body) {
            Ok(decoded) => decoded.admit.await.await,
            Err(refusal) => refusal,
        };
        codec::decode_reply::<F, R>(method, wire)
    }

    /// Runs the handler before returning, so fire-and-forget calls from one
    /// task run in order. One the server would drop, to an unknown service or
    /// method, is dropped here too.
    async fn fire_and_forget<R: CarryRequest<F>>(&self, req: R) -> Result<(), TransportError> {
        let method = req.method_index();
        let body = req
            .write_request()
            .map_err(|e| TransportError::Serialization(Box::new(e)))?;
        if let Some(Ok(decoded)) = self
            .dispatchers
            .get(R::SERVICE)
            .map(|dispatcher| dispatcher.dispatch(method, body))
        {
            decoded.admit.await.await;
        }
        Ok(())
    }

    /// Nothing is queued, so this returns at once.
    async fn flush(&self) -> Result<(), TransportError> {
        Ok(())
    }
}
