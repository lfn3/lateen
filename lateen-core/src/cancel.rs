//! Stopping requests in flight when a [`Shutdown`] is triggered.

use crate::{BoxFuture, Flush, Shutdown, Shutdownable, Transport, TransportError};
use std::{
    future::{Future, poll_fn},
    pin::pin,
    task::Poll,
};

/// A transport whose requests stop when its [`Shutdown`] is triggered.
///
/// A request in flight then fails with [`TransportError::ConnectionClosed`],
/// since it may have run, and one sent afterwards with
/// [`TransportError::ShuttingDown`].
///
/// Use it where the task that waits for a request outlives the shutdown. On
/// [`DirectTransport`](crate::DirectTransport) and
/// [`InMemoryTransport`](crate::InMemoryTransport) a call's handler runs on
/// the caller's task, so it stops with that task, and most callers need no
/// wrapper: this one stops the handler with the wait. A request that
/// finishes without waiting costs nothing more; one that waits listens for
/// the trigger.
///
/// Make one with [`TransportExt::cancel_on`](crate::TransportExt::cancel_on). It
/// wraps a sender for one service as readily as a transport for many.
///
/// It listens to a [child](Shutdown::child) of the `Shutdown` it is given, so
/// shutting it down through [`Shutdownable`] stops its own requests, and
/// shuts down the transport it wraps, but leaves that `Shutdown` alone.
///
/// # Example
/// ```rust
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/greeter.rs"));
/// use lateen_core::{CallError, DirectTransport, Shutdown, Transport, TransportError, TransportExt};
///
/// # #[tokio::main]
/// # async fn main() {
/// let shutdown = Shutdown::new();
/// let (transport, driver) = DirectTransport::builder().register(Greeter).build();
/// tokio::spawn(driver);
/// let transport = transport.cancel_on(shutdown.clone());
///
/// shutdown.trigger();
/// let refused = transport.call(GreeterRequest::Greet("ferris".into())).await;
/// assert!(matches!(
///     refused,
///     Err(CallError::Transport(TransportError::ShuttingDown))
/// ));
/// # }
/// ```
#[derive(Clone)]
pub struct CancelOn<T> {
    transport: T,
    shutdown: Shutdown,
}

impl<T> CancelOn<T> {
    pub fn new(transport: T, shutdown: Shutdown) -> Self {
        Self {
            transport,
            shutdown: shutdown.child(),
        }
    }

    /// The transport this wraps.
    pub fn get_ref(&self) -> &T {
        &self.transport
    }
}

impl<T, R> Transport<R> for CancelOn<T>
where
    T: Transport<R>,
    T::Error: From<TransportError>,
    R: Send,
{
    type Response = T::Response;
    type Error = T::Error;

    async fn call(&self, req: R) -> Result<T::Response, T::Error> {
        if self.shutdown.is_triggered() {
            return Err(TransportError::ShuttingDown.into());
        }
        until_triggered(self.transport.call(req), &self.shutdown)
            .await
            .unwrap_or(Err(TransportError::ConnectionClosed.into()))
    }
}

impl<T: Flush> Flush for CancelOn<T> {
    async fn flush(&self) -> Result<(), TransportError> {
        until_triggered(self.transport.flush(), &self.shutdown)
            .await
            .unwrap_or(Err(TransportError::ConnectionClosed))
    }
}

/// Stops the requests through this wrapper, as its `Shutdown` being
/// triggered does, then shuts down the transport it wraps.
impl<T: Shutdownable> Shutdownable for CancelOn<T> {
    fn shutdown(&self) -> impl Future<Output = ()> + Send {
        self.shutdown.trigger();
        self.transport.shutdown()
    }
}

/// Runs `work` until it finishes, or `None` once `shutdown` is triggered.
async fn until_triggered<W: Future>(work: W, shutdown: &Shutdown) -> Option<W::Output> {
    let mut work = pin!(work);
    // Made only once `work` has to wait, so work that doesn't costs nothing.
    let mut triggered: Option<BoxFuture<'static, ()>> = None;
    poll_fn(|cx| {
        if let Poll::Ready(done) = work.as_mut().poll(cx) {
            return Poll::Ready(Some(done));
        }
        triggered
            .get_or_insert_with(|| Box::pin(shutdown.triggered()))
            .as_mut()
            .poll(cx)
            .map(|()| None)
    })
    .await
}
