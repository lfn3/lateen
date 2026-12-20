//! What the in-process transports share: their dispatchers, and admitting
//! each service's requests one at a time.

use crate::{BoxFuture, Dispatchers, Format, WireResponse, dispatch::Admit, transport::Dispatch};
use futures_util::lock::{Mutex, MutexGuard};
use std::{collections::HashMap, sync::Arc};

/// Registered dispatchers, admitting each service's requests one at a time,
/// as a server does for one connection.
pub(crate) struct Local<F: Format> {
    dispatchers: Dispatchers<F>,
    // Every clone of a transport shares one connection, so one lock per
    // service, not per caller.
    admitting: HashMap<String, Mutex<()>>,
}

impl<F: Format> From<Dispatchers<F>> for Local<F> {
    fn from(dispatchers: Dispatchers<F>) -> Self {
        let admitting = dispatchers
            .services()
            .map(|service| (service.to_string(), Mutex::new(())))
            .collect();
        Self {
            dispatchers,
            admitting,
        }
    }
}

impl<F: Format> Local<F> {
    /// Admits a request once the service's earlier ones are admitted, and
    /// returns the future that runs it, as [`Dispatchers::admit`] does: every
    /// failure, a panic included, is a protocol error in the reply.
    pub(crate) async fn admit(
        &self,
        service: &str,
        method: u32,
        body: F::Body,
    ) -> impl Future<Output = WireResponse<F::Body>> + Send + use<F> {
        let _turn = self.turn(service).await;
        self.dispatchers.admit(service, method, body).await
    }

    /// Admits a request as [`admit`](Self::admit) does, but lets a panic in
    /// the dispatcher or the returned future reach the caller. `Err` is the
    /// reply to a request that could not be routed or decoded.
    pub(crate) async fn admit_unguarded(
        &self,
        service: &str,
        method: u32,
        body: F::Body,
    ) -> Result<BoxFuture<'static, WireResponse<F::Body>>, WireResponse<F::Body>> {
        let Some(dispatcher) = self.dispatchers.get(service) else {
            return Err(WireResponse::ProtocolError(format!(
                "unknown service: {service}"
            )));
        };
        let _turn = self.turn(service).await;
        let Dispatch { run, progress, .. } = Arc::clone(dispatcher).dispatch(method, body)?;
        Ok(Admit::new(run, progress).await)
    }

    /// Waits for `service`'s turn to admit. A service with no lock is not
    /// registered, so admitting it fails at once.
    async fn turn(&self, service: &str) -> Option<MutexGuard<'_, ()>> {
        match self.admitting.get(service) {
            Some(admitting) => Some(admitting.lock().await),
            None => None,
        }
    }
}
