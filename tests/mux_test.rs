// Tests for `MultiplexedTransport`, driven by in-process mock sinks and
// sources so that failure modes can be triggered deterministically.

use std::time::Duration;

use hegel::TestCase;
use hegel::generators as gs;
use lateen::{
    CallId, EncodedTransport, MultiplexedTransport, Postcard, RpcSink, RpcSource, SourceError,
    TransportError,
    frame::{Batch, ControlItem, OutputItem, ReplyItem, RequestItem},
};
use tokio::sync::mpsc;

type Request = RequestItem<Vec<u8>>;
type Outputs = Batch<OutputItem<Vec<u8>>>;
type WireResponse = lateen::WireResponse<Vec<u8>>;

/// A transport over `sink` and `source`, with its driver spawned.
fn spawned<Si: RpcSink, So: RpcSource<Format = Si::Format>>(
    sink: Si,
    source: So,
) -> MultiplexedTransport<Si> {
    let (transport, driver) = MultiplexedTransport::with_driver(sink, source);
    tokio::spawn(driver);
    transport
}

// ── Mock sinks and sources ────────────────────────────────────────────────────

/// Forwards every request it sends to the test over a channel.
struct ChannelSink {
    tx: mpsc::UnboundedSender<Request>,
}

impl RpcSink for ChannelSink {
    type Format = Postcard;

    async fn send(&self, batch: Batch<Request>) -> Result<(), TransportError> {
        for request in batch.items {
            self.tx
                .send(request)
                .map_err(|_| TransportError::SendError)?;
        }
        Ok(())
    }
}

/// A sink whose every send fails.
struct FailingSink;

impl RpcSink for FailingSink {
    type Format = Postcard;

    async fn send(&self, _batch: Batch<Request>) -> Result<(), TransportError> {
        Err(TransportError::SendError)
    }
}

/// Yields batches fed in by the test. Reports `ConnectionClosed` once the
/// test drops its sender.
struct ChannelSource {
    rx: mpsc::UnboundedReceiver<Outputs>,
}

impl RpcSource for ChannelSource {
    type Format = Postcard;

    async fn recv(&mut self) -> Result<Outputs, SourceError> {
        self.rx.recv().await.ok_or(SourceError::Closed)
    }
}

// ── Helpers ───────────────────────────────────────────────────────────────────

struct Harness {
    transport: MultiplexedTransport<ChannelSink>,
    requests: mpsc::UnboundedReceiver<Request>,
    responses: mpsc::UnboundedSender<Outputs>,
}

fn harness() -> Harness {
    let (req_tx, req_rx) = mpsc::unbounded_channel();
    let (resp_tx, resp_rx) = mpsc::unbounded_channel();
    let transport = spawned(ChannelSink { tx: req_tx }, ChannelSource { rx: resp_rx });
    Harness {
        transport,
        requests: req_rx,
        responses: resp_tx,
    }
}

fn ok(call: CallId, body: &[u8]) -> Outputs {
    Batch::of(OutputItem::Reply(ReplyItem {
        call,
        payload: WireResponse::Ok(body.to_vec()),
    }))
}

/// Bounds every await on the transport so a regression shows up as a test
/// failure rather than a hung test run.
async fn within<F: Future>(f: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(5), f)
        .await
        .expect("timed out waiting on the transport")
}

fn unwrap_ok(resp: WireResponse) -> Vec<u8> {
    match resp {
        WireResponse::Ok(bytes) => bytes,
        other => panic!("expected WireResponse::Ok, got {other:?}"),
    }
}

/// Sends fire-and-forget requests until one fails, by which point the driver
/// has seen whatever ended the connection. Returns that error and how many
/// requests were sent before it.
async fn until_refused(t: &MultiplexedTransport<ChannelSink>) -> (TransportError, usize) {
    within(async {
        let mut sent = 0;
        loop {
            match t.fire_and_forget_encoded("Svc", 0, vec![]).await {
                Ok(()) => sent += 1,
                Err(e) => return (e, sent),
            }
            // Sending never waits, so the driver needs a turn.
            tokio::task::yield_now().await;
        }
    })
    .await
}

// ── Request routing ───────────────────────────────────────────────────────────

#[tokio::test]
async fn request_frame_carries_service_method_and_body() {
    let mut h = harness();
    let t = h.transport.clone();
    let call = tokio::spawn(async move { t.call_encoded("Svc", 2, vec![1, 2, 3]).await });

    let req = within(h.requests.recv()).await.unwrap();
    assert_eq!(req.service, "Svc");
    assert_eq!(req.method, 2);
    assert_eq!(req.body, vec![1, 2, 3]);

    h.responses.send(ok(req.call.unwrap(), b"done")).unwrap();
    let resp = within(call).await.unwrap().unwrap();
    assert_eq!(unwrap_ok(resp), b"done");
}

#[tokio::test]
async fn each_call_gets_a_distinct_id() {
    let mut h = harness();
    for _ in 0..3 {
        let t = h.transport.clone();
        tokio::spawn(async move { t.call_encoded("Svc", 0, vec![]).await });
    }
    let mut ids = Vec::new();
    for _ in 0..3 {
        let call = within(h.requests.recv()).await.unwrap().call.unwrap();
        ids.push(call.number);
    }
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), 3, "ids were not unique: {ids:?}");
}

/// However the responses to a batch of in-flight calls are ordered, each
/// caller receives the response to its own request.
#[tokio::test]
#[hegel::test]
async fn responses_in_any_order_reach_the_right_caller(tc: TestCase) {
    // One sort key per call. Answering in key order gives an arbitrary
    // permutation of the calls.
    let keys = tc.draw(gs::vecs(gs::integers::<u32>()).min_size(1).max_size(32));

    let mut h = harness();
    let calls: Vec<_> = (0..keys.len())
        .map(|i| {
            let t = h.transport.clone();
            tokio::spawn(async move { t.call_encoded("Svc", 0, vec![i as u8]).await })
        })
        .collect();

    // Requests reach the sink in whatever order the tasks ran; the body
    // says which call each one belongs to.
    let mut requests = Vec::new();
    for _ in 0..keys.len() {
        requests.push(within(h.requests.recv()).await.unwrap());
    }
    requests.sort_by_key(|r| r.body[0]);

    let mut order: Vec<usize> = (0..keys.len()).collect();
    order.sort_by_key(|&i| keys[i]);
    for i in order {
        let req = &requests[i];
        h.responses.send(ok(req.call.unwrap(), &req.body)).unwrap();
    }

    for (i, call) in calls.into_iter().enumerate() {
        let body = unwrap_ok(within(call).await.unwrap().unwrap());
        assert_eq!(body, vec![i as u8]);
    }
}

#[tokio::test]
async fn response_with_unknown_id_is_ignored() {
    let mut h = harness();
    let t = h.transport.clone();
    let call = tokio::spawn(async move { t.call_encoded("Svc", 0, vec![]).await });
    let id = within(h.requests.recv()).await.unwrap().call.unwrap();

    // A stray response must not be delivered to, or break, the pending call.
    h.responses
        .send(ok(
            CallId {
                number: id.number + 1000,
                ..id
            },
            b"stray",
        ))
        .unwrap();
    h.responses.send(ok(id, b"mine")).unwrap();

    assert_eq!(unwrap_ok(within(call).await.unwrap().unwrap()), b"mine");
}

/// A fire-and-forget call is sent without an id, in order, and returns once
/// sent: nothing waits for a reply.
#[tokio::test]
async fn fire_and_forget_is_sent_without_an_id() {
    let mut h = harness();
    for i in 0..3u8 {
        within(h.transport.fire_and_forget_encoded("Svc", 0, vec![i]))
            .await
            .unwrap();
    }
    for i in 0..3u8 {
        let req = within(h.requests.recv()).await.unwrap();
        assert_eq!((req.call, req.body), (None, vec![i]));
    }
}

// ── Failures ──────────────────────────────────────────────────────────────────

#[tokio::test]
async fn fire_and_forget_after_source_closes_fails() {
    let h = harness();
    drop(h.responses);

    let (err, _) = until_refused(&h.transport).await;
    assert!(
        matches!(err, TransportError::ConnectionClosed),
        "got {err:?}"
    );
}

#[tokio::test]
async fn fire_and_forget_after_going_away_fails_unsent() {
    let mut h = harness();
    h.responses
        .send(Batch::of(OutputItem::Control(ControlItem::GoingAway)))
        .unwrap();

    let (err, sent) = until_refused(&h.transport).await;
    assert!(matches!(err, TransportError::ShuttingDown), "got {err:?}");
    for _ in 0..sent {
        h.requests.try_recv().unwrap();
    }
    assert!(
        h.requests.try_recv().is_err(),
        "the refused request was sent"
    );
}

#[tokio::test]
async fn fire_and_forget_sink_failure_is_returned() {
    let (_resp_tx, resp_rx) = mpsc::unbounded_channel();
    let transport = spawned(FailingSink, ChannelSource { rx: resp_rx });

    let err = within(transport.fire_and_forget_encoded("Svc", 0, vec![]))
        .await
        .unwrap_err();
    assert!(matches!(err, TransportError::SendError), "got {err:?}");
}

#[tokio::test]
async fn sink_failure_is_returned_to_the_caller() {
    let (_resp_tx, resp_rx) = mpsc::unbounded_channel();
    let transport = spawned(FailingSink, ChannelSource { rx: resp_rx });

    let err = within(transport.call_encoded("Svc", 0, vec![]))
        .await
        .unwrap_err();
    assert!(matches!(err, TransportError::SendError), "got {err:?}");
}

#[tokio::test]
async fn pending_call_fails_when_the_source_closes() {
    let mut h = harness();
    let t = h.transport.clone();
    let call = tokio::spawn(async move { t.call_encoded("Svc", 0, vec![]).await });

    // Wait until the call is in flight before closing the connection.
    within(h.requests.recv()).await.unwrap();
    drop(h.responses);

    let err = within(call).await.unwrap().unwrap_err();
    assert!(
        matches!(err, TransportError::ConnectionClosed),
        "got {err:?}"
    );
}

#[tokio::test]
async fn all_pending_calls_fail_when_the_source_closes() {
    let mut h = harness();
    let calls: Vec<_> = (0..5)
        .map(|_| {
            let t = h.transport.clone();
            tokio::spawn(async move { t.call_encoded("Svc", 0, vec![]).await })
        })
        .collect();
    for _ in 0..5 {
        within(h.requests.recv()).await.unwrap();
    }
    drop(h.responses);

    for call in calls {
        let err = within(call).await.unwrap().unwrap_err();
        assert!(
            matches!(err, TransportError::ConnectionClosed),
            "got {err:?}"
        );
    }
}

/// Once the driver has stopped no response can ever arrive, so a new call
/// must fail straight away rather than wait forever.
#[tokio::test]
async fn call_after_source_closes_fails() {
    let h = harness();
    drop(h.responses);
    until_refused(&h.transport).await;

    let result = tokio::time::timeout(
        Duration::from_secs(1),
        h.transport.call_encoded("Svc", 0, vec![]),
    )
    .await;
    let err = result
        .expect("call hung after the source closed")
        .unwrap_err();
    assert!(
        matches!(err, TransportError::ConnectionClosed),
        "got {err:?}"
    );
}
