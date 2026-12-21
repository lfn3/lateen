//! Stopping requests in flight when a [`Shutdown`] is triggered.

use crate::{
    BoxFuture, CallError, EncodedReply, Shutdown, Transport, TransportError, method::CarryMethod,
};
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
/// Make one with [`Transport::cancel_on`].
///
/// # Example
/// ```rust
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/greeter.rs"));
/// use lateen_core::{CallError, DirectTransport, Shutdown, Transport, TransportError};
///
/// # #[tokio::main]
/// # async fn main() {
/// let shutdown = Shutdown::new();
/// let (transport, driver) = DirectTransport::builder().register(Greeter).build();
/// tokio::spawn(driver);
/// let transport = transport.cancel_on(shutdown.clone());
///
/// shutdown.trigger();
/// let refused = transport.call::<Greet>("ferris".into()).await;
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
            shutdown,
        }
    }

    /// The transport this wraps.
    pub fn get_ref(&self) -> &T {
        &self.transport
    }
}

impl<T: Transport> Transport for CancelOn<T> {
    type Format = T::Format;
    type Held = T::Held;

    async fn call<'a, M: CarryMethod<Self::Format>>(
        &self,
        arg: M::Arg<'a>,
    ) -> Result<EncodedReply<M, T::Format, T::Held>, CallError<!>> {
        if self.shutdown.is_triggered() {
            return Err(CallError::Transport(TransportError::ShuttingDown));
        }
        until_triggered(self.transport.call::<M>(arg), &self.shutdown)
            .await
            .unwrap_or(Err(CallError::Transport(TransportError::ConnectionClosed)))
    }

    async fn fire_and_forget<'a, M: CarryMethod<Self::Format>>(
        &self,
        arg: M::Arg<'a>,
    ) -> Result<(), TransportError> {
        if self.shutdown.is_triggered() {
            return Err(TransportError::ShuttingDown);
        }
        until_triggered(self.transport.fire_and_forget::<M>(arg), &self.shutdown)
            .await
            .unwrap_or(Err(TransportError::ConnectionClosed))
    }

    async fn flush(&self) -> Result<(), TransportError> {
        until_triggered(self.transport.flush(), &self.shutdown)
            .await
            .unwrap_or(Err(TransportError::ConnectionClosed))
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
