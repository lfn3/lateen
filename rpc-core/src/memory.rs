use crate::{
    CallError, Dispatchers, TransportError, codec,
    transport::{ServiceDispatcher, ServiceRequest, Transport},
};
use std::sync::Arc;

/// An in-process [`Transport`] that dispatches calls directly to registered
/// handlers without any networking.
///
/// Ideal for unit tests: no ports, no sockets, no spawned servers needed.
///
/// # Example
/// ```rust,ignore
/// let transport = InMemoryTransport::builder()
///     .register(PingServiceDispatcher::new(MyHandler))
///     .build();
/// let client = PingServiceClient::new(transport);
/// ```
#[derive(Clone)]
pub struct InMemoryTransport {
    dispatchers: Arc<Dispatchers>,
}

/// Builder for [`InMemoryTransport`].
#[derive(Default)]
pub struct InMemoryBuilder {
    dispatchers: Dispatchers,
}

impl InMemoryBuilder {
    pub fn register<D: ServiceDispatcher>(mut self, dispatcher: D) -> Self {
        self.dispatchers = self.dispatchers.register(dispatcher);
        self
    }

    pub fn build(self) -> InMemoryTransport {
        self.dispatchers.into()
    }
}

impl From<Dispatchers> for InMemoryTransport {
    fn from(dispatchers: Dispatchers) -> Self {
        Self {
            dispatchers: Arc::new(dispatchers),
        }
    }
}

impl InMemoryTransport {
    pub fn builder() -> InMemoryBuilder {
        InMemoryBuilder::default()
    }
}

impl Transport for InMemoryTransport {
    async fn call<R: ServiceRequest>(&self, req: R) -> Result<R::Response, CallError<!>> {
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
        let payload = codec::encode_request(&req)?;
        let wire = match dispatcher.dispatch(&payload) {
            Ok(decoded) => decoded.admit.await.await,
            Err(refusal) => refusal,
        };
        codec::decode_reply(wire)
    }

    /// Runs the handler before returning, so fire-and-forget calls from one
    /// task run in order. One the server would drop, to an unknown service or
    /// method, is dropped here too.
    async fn fire_and_forget<R: ServiceRequest>(&self, req: R) -> Result<(), TransportError> {
        let payload = postcard::to_allocvec(&req)?;
        if let Some(Ok(decoded)) = self
            .dispatchers
            .get(R::SERVICE)
            .map(|dispatcher| dispatcher.dispatch(&payload))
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
