// Tests for the encoded layer: wrapping an `EncodedTransport`, and answering
// encoded requests with `Dispatchers`.

use rpc::{CallError, Dispatchers, EncodedTransport, TransportError, WireResponse, codec, rpc};
use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU32, Ordering::SeqCst},
    },
};

#[rpc]
pub trait Tally {
    async fn bump(&self, n: u32) -> u32;
}

/// Counts how many times `bump` ran.
#[derive(Clone, Default)]
struct Runs(Arc<AtomicU32>);

impl Tally for Runs {
    async fn bump(&self, n: u32) -> u32 {
        self.0.fetch_add(1, SeqCst) + n
    }
}

/// Retries calls that did not run, as in the `EncodedTransport` docs.
#[derive(Clone)]
struct Retry<T> {
    inner: T,
    attempts: usize,
}

impl<T: EncodedTransport> EncodedTransport for Retry<T> {
    async fn call_encoded(
        &self,
        service: &str,
        payload: Vec<u8>,
    ) -> Result<WireResponse, TransportError> {
        for _ in 1..self.attempts {
            match self.inner.call_encoded(service, payload.clone()).await {
                Err(TransportError::ShuttingDown) | Ok(WireResponse::ShuttingDown) => {}
                done => return done,
            }
        }
        self.inner.call_encoded(service, payload).await
    }

    async fn fire_and_forget_encoded(
        &self,
        service: &str,
        payload: Vec<u8>,
    ) -> Result<(), TransportError> {
        self.inner.fire_and_forget_encoded(service, payload).await
    }

    async fn flush_encoded(&self) -> Result<(), TransportError> {
        self.inner.flush_encoded().await
    }
}

/// Fails calls with scripted outcomes, without running them, then answers
/// the rest with its dispatchers.
#[derive(Clone)]
struct Scripted {
    dispatchers: Arc<Dispatchers>,
    failures: Arc<Mutex<VecDeque<Result<WireResponse, TransportError>>>>,
    payloads: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl Scripted {
    fn new(
        runs: &Runs,
        failures: impl IntoIterator<Item = Result<WireResponse, TransportError>>,
    ) -> Self {
        Self {
            dispatchers: Arc::new(Dispatchers::new().register(TallyDispatcher::new(runs.clone()))),
            failures: Arc::new(Mutex::new(failures.into_iter().collect())),
            payloads: Arc::default(),
        }
    }

    fn attempts(&self) -> usize {
        self.payloads.lock().unwrap().len()
    }
}

impl EncodedTransport for Scripted {
    async fn call_encoded(
        &self,
        service: &str,
        payload: Vec<u8>,
    ) -> Result<WireResponse, TransportError> {
        self.payloads.lock().unwrap().push(payload.clone());
        let failure = self.failures.lock().unwrap().pop_front();
        match failure {
            Some(outcome) => outcome,
            None => Ok(self.dispatchers.answer(service, &payload).await),
        }
    }

    async fn fire_and_forget_encoded(
        &self,
        service: &str,
        payload: Vec<u8>,
    ) -> Result<(), TransportError> {
        self.call_encoded(service, payload).await.map(drop)
    }

    async fn flush_encoded(&self) -> Result<(), TransportError> {
        Ok(())
    }
}

fn client(inner: Scripted, attempts: usize) -> TallyClient<Retry<Scripted>> {
    TallyClient::new(Retry { inner, attempts })
}

/// Both ways of saying the call did not run are retried, with the same bytes,
/// and the call runs once.
#[tokio::test]
async fn retries_calls_that_did_not_run() {
    let runs = Runs::default();
    let inner = Scripted::new(
        &runs,
        [
            Err(TransportError::ShuttingDown),
            Ok(WireResponse::ShuttingDown),
        ],
    );

    assert_eq!(client(inner.clone(), 3).bump(10).await.unwrap(), 10);
    assert_eq!(runs.0.load(SeqCst), 1);

    let payloads = inner.payloads.lock().unwrap();
    assert_eq!(payloads.len(), 3);
    assert!(payloads.iter().all(|p| *p == payloads[0]));
}

/// A call that may have run is not retried.
#[tokio::test]
async fn does_not_retry_calls_that_may_have_run() {
    let runs = Runs::default();
    let inner = Scripted::new(&runs, [Err(TransportError::ConnectionClosed)]);

    let err = client(inner.clone(), 3).bump(1).await.unwrap_err();
    assert!(matches!(
        err,
        CallError::Transport(TransportError::ConnectionClosed)
    ));
    assert_eq!(inner.attempts(), 1);
}

/// A protocol error is the server's answer, so it is not retried either.
#[tokio::test]
async fn does_not_retry_protocol_errors() {
    let runs = Runs::default();
    let inner = Scripted::new(&runs, [Ok(WireResponse::ProtocolError("nope".into()))]);

    let err = client(inner.clone(), 3).bump(1).await.unwrap_err();
    assert!(matches!(err, CallError::Protocol(msg) if msg == "nope"));
    assert_eq!(inner.attempts(), 1);
}

/// Once out of attempts, the last failure reaches the caller.
#[tokio::test]
async fn gives_up_after_its_attempts() {
    let runs = Runs::default();
    let inner = Scripted::new(&runs, (0..3).map(|_| Err(TransportError::ShuttingDown)));

    let err = client(inner.clone(), 2).bump(1).await.unwrap_err();
    assert!(matches!(
        err,
        CallError::Transport(TransportError::ShuttingDown)
    ));
    assert_eq!(inner.attempts(), 2);
    assert_eq!(runs.0.load(SeqCst), 0);
}

#[tokio::test]
async fn dispatchers_refuse_an_unknown_service() {
    let dispatchers = Dispatchers::new().register(TallyDispatcher::new(Runs::default()));
    let payload = codec::encode_request(&TallyRequest::Bump(1)).unwrap();

    let reply = dispatchers.answer("Nope", &payload).await;
    assert!(matches!(
        reply,
        WireResponse::ProtocolError(msg) if msg == "unknown service: Nope"
    ));
}

#[tokio::test]
async fn dispatchers_refuse_a_payload_that_does_not_decode() {
    let dispatchers = Dispatchers::new().register(TallyDispatcher::new(Runs::default()));

    let reply = dispatchers.answer("Tally", &[0xff]).await;
    assert!(matches!(
        reply,
        WireResponse::ProtocolError(msg) if msg.starts_with("could not decode a request for Tally")
    ));
}
