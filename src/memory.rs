use crate::{
    WireResponse,
    error::TransportError,
    transport::{ServiceDispatcher, Transport},
};
use std::{collections::HashMap, sync::Arc};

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
    dispatchers: Arc<HashMap<String, Box<dyn ServiceDispatcher>>>,
}

/// Builder for [`InMemoryTransport`].
#[derive(Default)]
pub struct InMemoryBuilder {
    dispatchers: HashMap<String, Box<dyn ServiceDispatcher>>,
}

impl InMemoryBuilder {
    pub fn register<D: ServiceDispatcher>(mut self, dispatcher: D) -> Self {
        self.dispatchers
            .insert(dispatcher.service_name().to_string(), Box::new(dispatcher));
        self
    }

    pub fn build(self) -> InMemoryTransport {
        InMemoryTransport {
            dispatchers: Arc::new(self.dispatchers),
        }
    }
}

impl InMemoryTransport {
    pub fn builder() -> InMemoryBuilder {
        InMemoryBuilder::default()
    }
}

impl Transport for InMemoryTransport {
    fn call(
        &self,
        service: &'static str,
        method: &'static str,
        payload: Vec<u8>,
    ) -> impl std::future::Future<Output = Result<WireResponse, TransportError>> + Send + '_ {
        async move {
            let dispatcher = self
                .dispatchers
                .get(service)
                .ok_or_else(|| TransportError::UnknownService(service.to_string()))?;
            Ok(dispatcher.dispatch(method, &payload).await)
        }
    }
}
