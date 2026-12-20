use crate::BoxFuture;
use futures_channel::oneshot;
use futures_util::future::{FutureExt, Shared};
use std::{
    fmt,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
};

/// Starts a graceful shutdown of every server and transport given it. Clones
/// share one trigger.
///
/// To shut down on a signal, trigger it from wherever you wait for the
/// signal:
///
/// ```rust,no_run
/// # async fn f() -> std::io::Result<()> {
/// let shutdown = rpc_core::Shutdown::new();
/// // Give `shutdown` to the server and start it, then:
/// tokio::signal::ctrl_c().await?;
/// shutdown.trigger();
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct Shutdown(Arc<Inner>);

#[derive(Debug)]
struct Inner {
    /// Taken by the first trigger.
    trigger: Mutex<Option<oneshot::Sender<()>>>,
    triggered: Shared<oneshot::Receiver<()>>,
    // Set by the first trigger, so checking needs no lock.
    is_triggered: AtomicBool,
}

impl Default for Shutdown {
    fn default() -> Self {
        Self::new()
    }
}

impl Shutdown {
    pub fn new() -> Self {
        let (trigger, triggered) = oneshot::channel();
        Self(Arc::new(Inner {
            trigger: Mutex::new(Some(trigger)),
            triggered: triggered.shared(),
            is_triggered: AtomicBool::new(false),
        }))
    }

    /// Starts the shutdown. Triggering it again does nothing.
    pub fn trigger(&self) {
        let trigger = self.trigger_slot().take();
        if let Some(trigger) = trigger {
            self.0.is_triggered.store(true, Ordering::Release);
            let _ = trigger.send(());
        }
    }

    pub fn is_triggered(&self) -> bool {
        self.0.is_triggered.load(Ordering::Acquire)
    }

    /// Completes once the shutdown is triggered, at once if it already was.
    pub fn triggered(&self) -> impl Future<Output = ()> + Send + 'static {
        let triggered = self.0.triggered.clone();
        async move {
            // Errs once every handle is dropped, after which nothing can
            // trigger it.
            if triggered.await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }

    fn trigger_slot(&self) -> MutexGuard<'_, Option<oneshot::Sender<()>>> {
        // Nothing panics while the lock is held, so a poisoned one is still
        // consistent.
        self.0
            .trigger
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// What a transport does with the requests it is running when its
/// [`Shutdown`] is triggered. Requests that arrive later are refused with
/// [`TransportError::ShuttingDown`](crate::TransportError::ShuttingDown).
pub enum InFlight {
    /// Lets them run to completion.
    Continue,
    /// Drops them at once.
    Cancel,
    /// Lets them run until a deadline, then drops the rest. See
    /// [`grace`](Self::grace).
    Grace(Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>),
}

impl InFlight {
    /// Lets requests run until the future `deadline` returns completes, then
    /// drops the rest. `deadline` is called when the shutdown is triggered,
    /// so `|| tokio::time::sleep(grace)` gives them `grace` from then.
    pub fn grace<D>(deadline: impl FnOnce() -> D + Send + 'static) -> Self
    where
        D: Future<Output = ()> + Send + 'static,
    {
        Self::Grace(Box::new(move || Box::pin(deadline())))
    }
}

impl fmt::Debug for InFlight {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Continue => "Continue",
            Self::Cancel => "Cancel",
            Self::Grace(_) => "Grace",
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::time::timeout;

    const SOON: Duration = Duration::from_millis(50);

    #[tokio::test]
    async fn trigger_wakes_every_waiter() {
        let shutdown = Shutdown::new();
        let a = tokio::spawn(shutdown.triggered());
        let b = tokio::spawn(shutdown.clone().triggered());
        tokio::task::yield_now().await;
        assert!(!shutdown.is_triggered());

        shutdown.trigger();
        assert!(shutdown.is_triggered());
        timeout(SOON, a).await.unwrap().unwrap();
        timeout(SOON, b).await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn triggering_again_does_nothing() {
        let shutdown = Shutdown::new();
        shutdown.trigger();
        shutdown.trigger();
        assert!(shutdown.is_triggered());
        timeout(SOON, shutdown.triggered()).await.unwrap();
    }

    #[tokio::test]
    async fn never_completes_once_every_handle_is_dropped() {
        let shutdown = Shutdown::new();
        let waiting = shutdown.triggered();
        drop(shutdown);
        assert!(timeout(SOON, waiting).await.is_err());
    }

    #[tokio::test]
    async fn a_dropped_waiter_does_not_stop_the_others() {
        let shutdown = Shutdown::new();
        let mut first = Box::pin(shutdown.triggered());
        assert!(timeout(SOON, &mut first).await.is_err());
        drop(first);

        let second = tokio::spawn(shutdown.triggered());
        shutdown.trigger();
        timeout(SOON, second).await.unwrap().unwrap();
    }
}
