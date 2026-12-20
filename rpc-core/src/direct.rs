use crate::{
    BoxFuture, CallError, Direct, Dispatchers, TransportError, codec,
    local::Local,
    transport::{CarryRequest, ReadRequest, ServiceDispatcher, Transport},
};
use futures_channel::mpsc::{self, UnboundedReceiver, UnboundedSender};
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::{
    future::{Future, poll_fn},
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
/// cancels it. Its errors are those a TCP server gives: a panicking handler,
/// say, fails the call with [`CallError::Protocol`].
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
    local: Local<Direct>,
    // Fire-and-forget requests admitted and waiting to run on the driver.
    runs: UnboundedSender<BoxFuture<'static, ()>>,
}

/// Builder for [`DirectTransport`].
#[derive(Default)]
pub struct DirectBuilder {
    dispatchers: Dispatchers<Direct>,
}

impl DirectBuilder {
    /// Adds `dispatcher`, replacing any already registered for its service.
    pub fn register<D: ServiceDispatcher>(mut self, dispatcher: D) -> Self
    where
        for<'a> D::Request<'a>: ReadRequest<'a, Direct>,
    {
        self.dispatchers = self.dispatchers.register(dispatcher);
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
                local: self.dispatchers.into(),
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

impl Transport for DirectTransport {
    type Format = Direct;

    async fn call<R: CarryRequest<Direct>>(&self, req: R) -> Result<R::Response, CallError<!>> {
        // `Direct` moves the value into its body, so this costs no encoding.
        let method = req.method_index();
        let body = codec::encode_request(req)?;
        let wire = self.inner.local.admit(R::SERVICE, method, body).await.await;
        codec::decode_reply::<Direct, R>(method, wire)
    }

    /// Returns once the request is admitted. One the server would drop, to an
    /// unknown service or method, is dropped here too.
    async fn fire_and_forget<R: CarryRequest<Direct>>(&self, req: R) -> Result<(), TransportError> {
        if self.inner.runs.is_closed() {
            return Err(TransportError::ConnectionClosed);
        }
        let method = req.method_index();
        let body = req
            .write_request()
            .map_err(|e| TransportError::Serialization(Box::new(e)))?;
        // Admitting catches a handler's panic, so one can't stop the driver
        // running the others.
        let reply = self.inner.local.admit(R::SERVICE, method, body).await;
        // Fails only if the driver has just gone, as checked above.
        let _ = self.inner.runs.unbounded_send(Box::pin(async move {
            reply.await;
        }));
        Ok(())
    }

    /// Requests are sent once admitted, so this returns at once.
    async fn flush(&self) -> Result<(), TransportError> {
        Ok(())
    }
}
