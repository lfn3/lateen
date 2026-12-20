use crate::{
    BoxFuture, CallError, Direct, TransportError,
    dispatch::CatchUnwind,
    transport::{CarryRequest, Reply, ServiceDispatcher, ServiceRequest, Transport},
};
use futures_channel::mpsc::{self, UnboundedReceiver, UnboundedSender};
use futures_util::{StreamExt, lock::Mutex, stream::FuturesUnordered};
use std::{
    any::{Any, TypeId},
    collections::HashMap,
    future::{Future, poll_fn},
    panic::{self, AssertUnwindSafe},
    sync::Arc,
    task::Poll,
};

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
/// its handler runs on the transport's driver (see
/// [`DirectBuilder::build`]). So a handler can send to itself, or to a
/// service that sends back to it, without waiting for itself. The requests
/// to one service are admitted one at a time (see
/// [`ServiceDispatcher::dispatch`]), so those from one task are admitted in
/// the order it sent them; clones share one queue per service.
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
/// let (transport, driver) = DirectTransport::builder().register(Greeter).build();
/// tokio::spawn(driver);
///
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
    inner: Arc<Inner>,
}

struct Inner {
    // Keyed by request type, each a `Service` of that type.
    services: HashMap<TypeId, Box<dyn Any + Send + Sync>>,
    // Fire-and-forget requests admitted and waiting to run on the driver.
    runs: UnboundedSender<BoxFuture<'static, ()>>,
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

    /// Creates the transport and the future that drives it, without
    /// spawning anything.
    ///
    /// The driver runs the handlers of fire-and-forget requests, all on
    /// whichever task polls it: spawn it, or poll it alongside the senders.
    /// It completes once every clone of the transport has been dropped and
    /// the handlers it was running have finished. Once it completes or is
    /// dropped, fire-and-forget requests fail with
    /// [`TransportError::ConnectionClosed`]; calls don't need it.
    pub fn build(self) -> (DirectTransport, impl Future<Output = ()> + Send + 'static) {
        let (runs, queued) = mpsc::unbounded();
        let transport = DirectTransport {
            inner: Arc::new(Inner {
                services: self.services,
                runs,
            }),
        };
        (transport, drive(queued))
    }
}

impl DirectTransport {
    pub fn builder() -> DirectBuilder {
        DirectBuilder::default()
    }

    fn service<R: ServiceRequest>(&self) -> Option<&Service<R>> {
        self.inner.services.get(&TypeId::of::<R>())?.downcast_ref()
    }
}

/// Runs each queued handler to completion, concurrently, until the queue
/// closes and none is left.
async fn drive(mut queued: UnboundedReceiver<BoxFuture<'static, ()>>) {
    let mut running = FuturesUnordered::new();
    let mut open = true;
    poll_fn(|cx| {
        // Take everything queued before running any, so a burst runs together.
        while open {
            match queued.poll_next_unpin(cx) {
                Poll::Ready(Some(run)) => running.push(run),
                Poll::Ready(None) => open = false,
                Poll::Pending => break,
            }
        }
        while let Poll::Ready(Some(())) = running.poll_next_unpin(cx) {}
        if open || !running.is_empty() {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    })
    .await;
}

/// One registered dispatcher, with the lock that admits its requests in turn.
struct Service<R: ServiceRequest> {
    dispatcher: Box<dyn ServiceDispatcher<Request = R>>,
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
        if self.inner.runs.is_closed() {
            return Err(TransportError::ConnectionClosed);
        }
        let Some(service) = self.service::<R>() else {
            return Ok(());
        };
        if let Some(reply) = service.admit(req).await {
            // Caught, so one handler's panic can't stop the driver running
            // the others. The reply is dropped, so it need not be `Send`.
            let run = Box::pin(async move {
                let _ = CatchUnwind(Some(reply)).await;
            });
            // Fails only if the driver has just gone, as checked above.
            let _ = self.inner.runs.unbounded_send(run);
        }
        Ok(())
    }

    /// Requests are sent once admitted, so this returns at once.
    async fn flush(&self) -> Result<(), TransportError> {
        Ok(())
    }
}
