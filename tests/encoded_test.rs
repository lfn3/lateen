// Tests for the encoded layer: wrapping an `EncodedTransport`, and answering
// encoded requests with `Dispatchers`.

use lateen::{
    Body, CallError, Dispatchers, EncodedTransport, Postcard, ServiceRequest, TransportError,
    WireResponse, codec, rpc,
};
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

impl<T: EncodedTransport> EncodedTransport for Retry<T>
where
    Body<T::Format>: Clone,
{
    type Format = T::Format;

    async fn call_encoded(
        &self,
        service: &str,
        method: u32,
        body: Body<T::Format>,
    ) -> Result<WireResponse<Body<T::Format>>, TransportError> {
        for _ in 1..self.attempts {
            match self.inner.call_encoded(service, method, body.clone()).await {
                Err(TransportError::ShuttingDown) | Ok(WireResponse::ShuttingDown) => {}
                done => return done,
            }
        }
        self.inner.call_encoded(service, method, body).await
    }

    async fn fire_and_forget_encoded(
        &self,
        service: &str,
        method: u32,
        body: Body<T::Format>,
    ) -> Result<(), TransportError> {
        self.inner
            .fire_and_forget_encoded(service, method, body)
            .await
    }

    async fn flush_encoded(&self) -> Result<(), TransportError> {
        self.inner.flush_encoded().await
    }
}

/// Fails calls with scripted outcomes, without running them, then answers
/// the rest with its dispatchers.
type Outcome = Result<WireResponse<Vec<u8>>, TransportError>;

#[derive(Clone)]
struct Scripted {
    dispatchers: Arc<Dispatchers<Postcard>>,
    failures: Arc<Mutex<VecDeque<Outcome>>>,
    payloads: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl Scripted {
    fn new(runs: &Runs, failures: impl IntoIterator<Item = Outcome>) -> Self {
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
    type Format = Postcard;

    async fn call_encoded(&self, service: &str, method: u32, body: Vec<u8>) -> Outcome {
        self.payloads.lock().unwrap().push(body.clone());
        let failure = self.failures.lock().unwrap().pop_front();
        match failure {
            Some(outcome) => outcome,
            None => Ok(self.dispatchers.answer(service, method, body).await),
        }
    }

    async fn fire_and_forget_encoded(
        &self,
        service: &str,
        method: u32,
        body: Vec<u8>,
    ) -> Result<(), TransportError> {
        self.call_encoded(service, method, body).await.map(drop)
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
    let dispatchers =
        Dispatchers::<Postcard>::new().register(TallyDispatcher::new(Runs::default()));
    let req = TallyRequest::Bump(1);
    let method = req.method_index();
    let body = codec::encode_request::<Postcard, _>(req).unwrap();

    let reply = dispatchers.answer("Nope", method, body).await;
    assert!(matches!(
        reply,
        WireResponse::ProtocolError(msg) if msg == "unknown service: Nope"
    ));
}

#[tokio::test]
async fn dispatchers_refuse_a_body_that_does_not_decode() {
    let dispatchers =
        Dispatchers::<Postcard>::new().register(TallyDispatcher::new(Runs::default()));

    let reply = dispatchers.answer("Tally", 0, vec![0xff]).await;
    assert!(matches!(
        reply,
        WireResponse::ProtocolError(msg)
            if msg.starts_with("could not decode the arguments of Tally method #0 (bump)")
    ));
}

#[tokio::test]
async fn dispatchers_refuse_an_unknown_method() {
    let dispatchers =
        Dispatchers::<Postcard>::new().register(TallyDispatcher::new(Runs::default()));

    let reply = dispatchers.answer("Tally", 1, vec![]).await;
    assert!(matches!(
        reply,
        WireResponse::ProtocolError(msg) if msg == "Tally has no method #1; it has 1"
    ));
}
