use crate::{
    CallError, Direct, TransportError,
    dispatch::CatchUnwind,
    transport::{CarryRequest, Reply, ServiceDispatcher, ServiceRequest, Transport},
};
use std::{
    any::{Any, TypeId},
    collections::HashMap,
    panic::{self, AssertUnwindSafe},
    sync::Arc,
};
use tokio::sync::Mutex;

/// An in-process [`Transport`] that moves requests and replies to their
/// handlers without encoding them, and queues fire-and-forget requests
/// rather than running them.
///
/// It serves local services (`#[rpc(local)]`) and portable ones alike, over
/// the [`Direct`] format. Use it in production, between tasks of one
/// process; to test a service with the encoding a server uses, use
/// [`InMemoryTransport`](crate::InMemoryTransport) instead.
///
/// A fire-and-forget request returns once its service has admitted it, and
/// its handler runs in a task spawned onto the current tokio runtime. So a
/// handler can send to itself, or to a service that sends back to it,
/// without waiting for itself. The requests to one service are admitted one
/// at a time, in the order they were sent (see
/// [`ServiceDispatcher::dispatch`]); clones share one queue per service.
///
/// A call runs its handler on the caller's task, and dropping the call
/// cancels it. If the handler panics, the call fails with
/// [`CallError::Protocol`], as it would over TCP.
///
/// # Example
/// ```rust
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/greeter.rs"));
/// use rpc_core::{DirectTransport, Transport};
///
/// # #[tokio::main]
/// # async fn main() {
/// let transport = DirectTransport::builder().register(Greeter).build();
/// let Ok(GreeterResponse::Greet(reply)) =
///     transport.call(GreeterRequest::Greet("ferris".into())).await
/// else {
///     panic!("the call failed");
/// };
/// assert_eq!(reply, "hello, ferris");
/// # }
/// ```
#[derive(Clone)]
pub struct DirectTransport {
    // Keyed by request type, each a `Service` of that type.
    services: Arc<HashMap<TypeId, Box<dyn Any + Send + Sync>>>,
}

/// Builder for [`DirectTransport`].
#[derive(Default)]
pub struct DirectBuilder {
    services: HashMap<TypeId, Box<dyn Any + Send + Sync>>,
}

impl DirectBuilder {
    /// Adds `dispatcher`, replacing any already registered for its request
    /// type.
    pub fn register<D: ServiceDispatcher>(mut self, dispatcher: D) -> Self
    where
        D::Request: CarryRequest<Direct>,
    {
        let service = Service::<D::Request> {
            dispatcher: Box::new(dispatcher),
            admitting: Mutex::new(()),
        };
        self.services
            .insert(TypeId::of::<D::Request>(), Box::new(service));
        self
    }

    pub fn build(self) -> DirectTransport {
        DirectTransport {
            services: Arc::new(self.services),
        }
    }
}

impl DirectTransport {
    pub fn builder() -> DirectBuilder {
        DirectBuilder::default()
    }

    fn service<R: ServiceRequest>(&self) -> Option<&Service<R>> {
        self.services.get(&TypeId::of::<R>())?.downcast_ref()
    }
}

/// One registered dispatcher, with the lock that admits its requests in turn.
struct Service<R: ServiceRequest> {
    dispatcher: Box<dyn ServiceDispatcher<Request = R>>,
    // Fair, so requests are admitted in the order they reach it.
    admitting: Mutex<()>,
}

impl<R: ServiceRequest> Service<R> {
    /// Admits `req` once the requests before it have been, returning the
    /// future that runs it, or `None` if the dispatcher panicked.
    async fn admit(&self, req: R) -> Option<Reply<R>> {
        let _turn = self.admitting.lock().await;
        let admit = panic::catch_unwind(AssertUnwindSafe(|| self.dispatcher.dispatch(req))).ok()?;
        CatchUnwind(Some(admit)).await.ok()
    }
}

fn panicked<R: ServiceRequest>(method: &str) -> CallError<!> {
    CallError::Protocol(format!("handler panicked: {}.{method}", R::SERVICE))
}

impl Transport for DirectTransport {
    type Format = Direct;

    async fn call<R: CarryRequest<Direct>>(&self, req: R) -> Result<R::Response, CallError<!>> {
        // As the TCP server answers one, so callers see the same error.
        let Some(service) = self.service::<R>() else {
            return Err(CallError::Protocol(format!(
                "unknown service: {}",
                R::SERVICE
            )));
        };
        let method = req.method();
        let reply = service
            .admit(req)
            .await
            .ok_or_else(|| panicked::<R>(method))?;
        CatchUnwind(Some(reply))
            .await
            .map_err(|_panic| panicked::<R>(method))
    }

    /// Returns once the request is admitted. One to a service that is not
    /// registered is dropped, as a server drops one it cannot route.
    async fn fire_and_forget<R: CarryRequest<Direct>>(&self, req: R) -> Result<(), TransportError> {
        let Some(service) = self.service::<R>() else {
            return Ok(());
        };
        if let Some(reply) = service.admit(req).await {
            // Spawned rather than awaited, so the sender never waits on the
            // handler, which may be waiting on the sender. Tokio reports a
            // panic in it; the reply is dropped, so it need not be `Send`.
            tokio::spawn(async move {
                drop(reply.await);
            });
        }
        Ok(())
    }

    /// Requests are sent once admitted, so this returns at once.
    async fn flush(&self) -> Result<(), TransportError> {
        Ok(())
    }
}
