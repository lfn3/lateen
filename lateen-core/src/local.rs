//! What the in-process transports share: their dispatchers, admitting each
//! service's requests one at a time, and taking the dispatchers away on
//! shutdown, to be shut down in turn.

use crate::{
    BoxFuture, Dispatchers, Format, WireResponse,
    dispatch::{self, Admit},
    transport::{Dispatch, ErasedDispatcher},
};
use futures_util::lock::{Mutex, MutexGuard};
use std::{collections::HashMap, sync::Arc};

type Slot<F> = Option<Arc<dyn ErasedDispatcher<F>>>;

/// Registered dispatchers, admitting each service's requests one at a time,
/// as a server does for one connection.
pub(crate) struct Local<F: Format> {
    // Every clone of a transport shares one connection, so one lock per
    // service, not per caller. Admitting takes the dispatcher under the lock
    // that already orders admissions, so emptying the slot under it refuses
    // every later request; an empty slot means closed.
    services: HashMap<String, Mutex<Slot<F>>>,
}

/// The transport has shut down, so the request was not admitted.
pub(crate) struct Closed;

impl<F: Format> From<Dispatchers<F>> for Local<F> {
    fn from(dispatchers: Dispatchers<F>) -> Self {
        let services = dispatchers
            .into_services()
            .map(|(service, dispatcher)| (service, Mutex::new(Some(dispatcher))))
            .collect();
        Self { services }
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
    ) -> Result<impl Future<Output = WireResponse<F::Body>> + Send + use<F>, Closed> {
        let turn = self.turn(service).await?;
        let dispatcher = turn.as_deref().and_then(Option::clone);
        Ok(dispatch::admit(dispatcher, service, method, body).await)
    }

    /// Admits a request as [`admit`](Self::admit) does, but lets a panic in
    /// the dispatcher or the returned future reach the caller. `Err` is the
    /// reply to a request that could not be routed or decoded, or
    /// [`WireResponse::ShuttingDown`] once closed.
    pub(crate) async fn admit_unguarded(
        &self,
        service: &str,
        method: u32,
        body: F::Body,
    ) -> Result<BoxFuture<'static, WireResponse<F::Body>>, WireResponse<F::Body>> {
        let Ok(turn) = self.turn(service).await else {
            return Err(WireResponse::ShuttingDown);
        };
        let Some(dispatcher) = turn.as_deref().and_then(Option::clone) else {
            return Err(WireResponse::ProtocolError(format!(
                "unknown service: {service}"
            )));
        };
        let Dispatch { run, progress, .. } = dispatcher.dispatch(method, body)?;
        Ok(Admit::new(run, progress).await)
    }

    /// Takes every service's dispatcher away, each once the admission in
    /// progress for it, if any, has finished, and returns those it took.
    /// Later requests are refused. Each dispatcher is dropped once the
    /// requests it is running have finished and the caller has dropped it.
    pub(crate) async fn close(&self) -> Vec<Arc<dyn ErasedDispatcher<F>>> {
        let mut taken = Vec::new();
        for slot in self.services.values() {
            // Returned, so dropped without the lock: its handler may hold
            // this transport.
            taken.extend(slot.lock().await.take());
        }
        taken
    }

    /// Waits for `service`'s turn to admit. `None` for an unknown service,
    /// whose requests are refused at once.
    async fn turn(&self, service: &str) -> Result<Option<MutexGuard<'_, Slot<F>>>, Closed> {
        let Some(slot) = self.services.get(service) else {
            return Ok(None);
        };
        let turn = slot.lock().await;
        match *turn {
            Some(_) => Ok(Some(turn)),
            None => Err(Closed),
        }
    }
}
