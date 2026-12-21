//! A conformance suite for transports.
//!
//! [`check`] runs a sequence of [`Op`]s, drawn by Hegel, through one
//! transport and compares each outcome with a model of the contract every
//! transport keeps. Where transports are documented to differ, a [`Caps`]
//! says how, and the model follows it.
//!
//! To check a transport, implement [`Harness`] for it and call `check` from
//! a Hegel test that draws the ops with [`ops`]. A transport in a crate of
//! its own takes this module from the workspace with
//! `#[path = "../../tests/conformance/mod.rs"] mod conformance;`, given
//! dev-dependencies on `lateen`, `hegeltest`, `tokio` and `futures-util`.
//! [`check_carry`] checks a format the same way, without a transport.

pub mod model;
pub mod service;

use futures_util::FutureExt;
use hegel::generators::{self as gs, PrintableGenerator};
use lateen::{
    BoxFuture, Carry, CarryMethod, CarryReply, EncodedReply, EncodedTransport, Format, Method,
    OwnedReply, ReadRequest, ServiceRequest, Transport, TransportError, WireResponse, WriteReply,
};
use model::{Expected, Outcome, Raw, Stray, blob_outcome};
use service::{
    ElsewhereClient, Entry, KitchenSinkClient, KitchenSinkRequest, KitchenSinkResponse,
    kitchen_sink_methods, skew,
};
use std::{
    convert::Infallible, future::Future, marker::PhantomData, panic::AssertUnwindSafe,
    time::Duration,
};
use tokio::sync::watch;

pub use model::{Call, Op, Reply};
pub use service::{KitchenSinkDispatcher, Sink};

/// The length of the oversized reply for a transport with no limit: past
/// any other transport's limit.
pub const OVERSIZED: usize = 16 * 1024 * 1024;

/// How a transport's documented behaviour differs from other transports'.
///
/// | Transport | A handler's panic | Fire-and-forget handlers run | Reply limit |
/// | --- | --- | --- | --- |
/// | [`IN_MEMORY`](Self::IN_MEMORY) | reaches the caller | before sending returns | none |
/// | [`DIRECT`](Self::DIRECT) | fails the call | on the driver | none |
/// | [`TCP`](Self::TCP) | fails the call | on the server | the frame size |
#[derive(Debug, Clone, Copy)]
pub struct Caps {
    pub panics: Panics,
    pub fire_and_forget: Delivery,
    /// A reply whose body has at least this many bytes fails its call with
    /// a protocol error. `None` means there is no limit.
    pub reply_limit: Option<usize>,
}

/// What a caller sees when its handler panics.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Panics {
    /// The panic reaches the caller, for a test to see.
    ReachCaller,
    /// The call fails with a protocol error naming the method.
    FailTheCall,
}

/// Where a fire-and-forget request's handler runs.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Delivery {
    /// On the sender's task, before sending returns.
    Inline,
    /// On the transport's driver, which [`Running::driver`] hands over:
    /// nothing runs until the suite polls it.
    Driver,
    /// Elsewhere, at some point after sending returns.
    Remote,
}

impl Caps {
    /// `InMemoryTransport`, in any format.
    pub const IN_MEMORY: Self = Self {
        panics: Panics::ReachCaller,
        fire_and_forget: Delivery::Inline,
        reply_limit: None,
    };

    /// `DirectTransport`: a server's errors, with its driver running
    /// fire-and-forget handlers.
    pub const DIRECT: Self = Self {
        panics: Panics::FailTheCall,
        fire_and_forget: Delivery::Driver,
        reply_limit: None,
    };

    /// `TcpTransport`, with `Server::serve` or `serve_connection`.
    pub const TCP: Self = Self {
        panics: Panics::FailTheCall,
        fire_and_forget: Delivery::Remote,
        reply_limit: Some(lateen::framing::DEFAULT_MAX_FRAME_SIZE),
    };
}

/// A transport ready to call the kitchen sink.
pub struct Running<T: Transport, E = NotEncoded<<T as Transport>::Format>> {
    pub transport: T,
    /// The same transport, if it is an [`EncodedTransport`].
    pub encoded: Option<E>,
    /// For [`Delivery::Driver`], the transport's driver, not yet polled.
    pub driver: Option<BoxFuture<'static, ()>>,
    /// Kept until the run ends: whatever serves the transport, say.
    pub guard: Option<Box<dyn Send>>,
}

/// Starts one kind of transport for the suite.
pub trait Harness {
    type Transport: Transport;
    /// [`NotEncoded`] for a transport that isn't an [`EncodedTransport`].
    type Encoded: EncodedTransport<Format = <Self::Transport as Transport>::Format>;

    /// Names the transport in failure messages.
    const NAME: &'static str;
    const CAPS: Caps;

    /// Serves `dispatcher`, and returns a transport that calls it.
    fn start(
        &self,
        dispatcher: KitchenSinkDispatcher<Sink>,
    ) -> impl Future<Output = Running<Self::Transport, Self::Encoded>>;
}

/// [`Harness::Encoded`] for a transport that isn't an [`EncodedTransport`].
pub struct NotEncoded<F>(Infallible, PhantomData<fn() -> F>);

impl<F> Clone for NotEncoded<F> {
    fn clone(&self) -> Self {
        match self.0 {}
    }
}

impl<F: Format> EncodedTransport for NotEncoded<F> {
    type Format = F;

    async fn call_encoded(
        &self,
        _: &str,
        _: u32,
        _: F::Body,
    ) -> Result<WireResponse<F::Body>, TransportError> {
        match self.0 {}
    }

    async fn fire_and_forget_encoded(
        &self,
        _: &str,
        _: u32,
        _: F::Body,
    ) -> Result<(), TransportError> {
        match self.0 {}
    }

    async fn flush_encoded(&self) -> Result<(), TransportError> {
        match self.0 {}
    }
}

/// Aborts a task when dropped, for [`Running::guard`].
pub struct AbortOnDrop(pub tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Draws a sequence of operations.
pub fn ops() -> impl PrintableGenerator<Vec<Op>> {
    gs::vecs(op()).max_size(24)
}

#[hegel::composite]
fn op(tc: &hegel::TestCase) -> Op {
    match tc.draw(gs::default::<Op>()) {
        // An oversized reply takes megabytes, and a debug build a tenth of
        // a second to encode, so most draws become a small one.
        Op::Oversized if !tc.draw(gs::weighted_booleans(0.2)) => Op::Call(Call::Blob(u16::MAX)),
        op => op,
    }
}

/// Runs `ops` through a transport `harness` starts, checking each outcome,
/// and every request its handler runs, against the model.
pub async fn check<H: Harness>(harness: &H, ops: &[Op])
where
    u32: Carry<Fmt<H>>,
    u64: Carry<Fmt<H>>,
    i64: Carry<Fmt<H>>,
    (): Carry<Fmt<H>>,
    String: Carry<Fmt<H>>,
    Vec<u8>: Carry<Fmt<H>>,
    (u16, u16): Carry<Fmt<H>>,
    (i64, i64): Carry<Fmt<H>>,
{
    let (sink, log) = Sink::new();
    let running = harness.start(KitchenSinkDispatcher::new(sink)).await;
    let mut runner = Runner {
        name: format!("{} in {}", H::NAME, std::any::type_name::<Fmt<H>>()),
        model: model::Model { caps: H::CAPS },
        sink: KitchenSinkClient::new(running.transport.clone()),
        skew: skew::KitchenSinkClient::new(running.transport.clone()),
        elsewhere: ElsewhereClient::new(running.transport.clone()),
        transport: running.transport,
        encoded: running.encoded,
        driver: running.driver,
        log,
        checked: 0,
    };
    for (i, op) in ops.iter().enumerate() {
        within(runner.op(i, op)).await;
    }
    // Catches requests that ran but were never checked.
    within(runner.op(ops.len(), &Op::Call(Call::Count))).await;
    drop(running.guard);
}

type Fmt<H> = <<H as Harness>::Transport as Transport>::Format;

/// Awaits `f`, panicking after 10 seconds.
// So a transport that loses a request fails the test rather than hanging it.
async fn within<F: Future>(f: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(10), f)
        .await
        .expect("timed out")
}

/// Runs `f`, turning a panic into [`Outcome::Panicked`].
async fn caught(f: impl Future<Output = Outcome>) -> Outcome {
    AssertUnwindSafe(f)
        .catch_unwind()
        .await
        .unwrap_or(Outcome::Panicked)
}

fn sent(result: Result<(), TransportError>) -> Outcome {
    Outcome::of(result.map_err(lateen::CallError::<!>::Transport))
}

struct Runner<T: Transport, E> {
    name: String,
    model: model::Model,
    sink: KitchenSinkClient<T>,
    skew: skew::KitchenSinkClient<T>,
    elsewhere: ElsewhereClient<T>,
    transport: T,
    encoded: Option<E>,
    driver: Option<BoxFuture<'static, ()>>,
    log: watch::Receiver<Vec<Entry>>,
    /// How many of the requests the handler ran have been checked.
    checked: usize,
}

impl<T: Transport, E: EncodedTransport<Format = T::Format>> Runner<T, E>
where
    u32: Carry<T::Format>,
    u64: Carry<T::Format>,
    i64: Carry<T::Format>,
    (): Carry<T::Format>,
    String: Carry<T::Format>,
    Vec<u8>: Carry<T::Format>,
    (u16, u16): Carry<T::Format>,
    (i64, i64): Carry<T::Format>,
{
    async fn op(&mut self, i: usize, op: &Op) {
        match op {
            Op::Call(call) => {
                let expected = self.model.call(call, self.checked);
                let got = self.call(call).await;
                self.expect(i, "call", &expected, &got);
                self.ran(i, &[model::Model::entry(call)]);
            }
            Op::Stray(stray) => {
                let (expected, entry) = self.model.stray(stray);
                let got = self.stray(stray).await;
                self.expect(i, "stray call", &expected, &got);
                self.ran(i, entry.as_slice());
            }
            Op::Raw(raw) => {
                let Some(got) = self.raw(raw).await else {
                    return;
                };
                self.expect(i, "encoded call", &self.model.raw(raw), &got);
                self.ran(i, &[]);
            }
            Op::Forget(calls) => {
                let mut entries = Vec::new();
                for call in calls {
                    let got = caught(async { sent(self.forget(call).await) }).await;
                    self.expect(i, "fire-and-forget", &self.model.forget(call), &got);
                    entries.push(model::Model::entry(call));
                    if self.model.caps.fire_and_forget == Delivery::Inline {
                        let ran = self.log.borrow().len() - self.checked;
                        assert_eq!(
                            ran,
                            entries.len(),
                            "{}: op #{i}: the handler ran before sending returned",
                            self.name
                        );
                    }
                }
                self.flushed(i, entries).await;
            }
            Op::ForgetStray(stray) => {
                let got = caught(self.forget_stray(stray)).await;
                self.expect(
                    i,
                    "fire-and-forget stray",
                    &Expected::Is(sent(Ok(()))),
                    &got,
                );
                let (_, entry) = self.model.stray(stray);
                self.flushed(i, entry.into_iter().collect()).await;
            }
            Op::Oversized => {
                let len = self.model.oversized_len();
                let got = caught(async {
                    match self.sink.blob(len as u32).await {
                        Ok(text) => blob_outcome(&text),
                        Err(e) => Outcome::of(Err::<(), _>(e)),
                    }
                })
                .await;
                self.expect(i, "oversized reply", &self.model.oversized(), &got);
                self.ran(i, &[("blob", format!("{len:?}"))]);
            }
        }
    }

    fn expect(&self, i: usize, what: &str, expected: &Expected, got: &Outcome) {
        assert!(
            expected.matches(got),
            "{}: op #{i}, {what}: expected {expected:?}, got {got:?}",
            self.name
        );
    }

    /// Checks that the handler has run exactly `entries`, in order, since
    /// the last check.
    fn ran(&mut self, i: usize, entries: &[Entry]) {
        let log = self.log.borrow();
        assert_eq!(
            &log[self.checked..],
            entries,
            "{}: op #{i}: requests the handler ran",
            self.name
        );
        self.checked = log.len();
    }

    /// Flushes after fire-and-forget requests, then waits until the handler
    /// has run `entries`, in any order: they run concurrently.
    async fn flushed(&mut self, i: usize, mut entries: Vec<Entry>) {
        let flushed = sent(self.transport.flush().await);
        self.expect(i, "flush", &Expected::Is(sent(Ok(()))), &flushed);
        let caps = self.model.caps;
        if caps.fire_and_forget == Delivery::Driver {
            // Queued, so nothing has run while the driver waits.
            self.ran(i, &[]);
        }
        let want = self.checked + entries.len();
        let mut log = self.log.clone();
        let wait = async move {
            let _ = log.wait_for(|log| log.len() >= want).await;
        };
        match (&mut self.driver, caps.fire_and_forget) {
            (Some(driver), Delivery::Driver) => tokio::select! {
                () = driver => panic!("{}: the driver stopped", self.name),
                () = wait => {}
            },
            (None, Delivery::Driver) => {
                panic!("{}: a driver delivers, but none was given", self.name)
            }
            _ => wait.await,
        }
        let log = self.log.borrow();
        let mut got = log[self.checked..].to_vec();
        if caps.fire_and_forget == Delivery::Inline {
            assert_eq!(
                got, entries,
                "{}: op #{i}: fire-and-forget requests run",
                self.name
            );
        } else {
            got.sort();
            entries.sort();
            assert_eq!(
                got, entries,
                "{}: op #{i}: fire-and-forget requests run",
                self.name
            );
        }
        self.checked = log.len();
    }

    async fn call(&self, call: &Call) -> Outcome {
        let sink = &self.sink;
        caught(async {
            match call.clone() {
                Call::Halve(n) => Outcome::of(sink.halve(n).await),
                Call::Shout(text) => Outcome::of(sink.shout(text).await),
                Call::Negate(n) => Outcome::of(sink.negate(n).await),
                Call::Reverse(bytes) => Outcome::of(sink.reverse(bytes).await),
                Call::Sum(a, b) => Outcome::of(sink.sum((a, b)).await),
                Call::Note(n) => Outcome::of(sink.note(n).await),
                Call::Ping => Outcome::of(sink.ping().await),
                Call::Count => Outcome::of(sink.count().await),
                Call::Blob(len) => match sink.blob(len.into()).await {
                    Ok(text) => blob_outcome(&text),
                    Err(e) => Outcome::of(Err::<(), _>(e)),
                },
                Call::Boom(n) => Outcome::of(sink.boom(n).await),
            }
        })
        .await
    }

    /// Sends `call` as a fire-and-forget request.
    async fn forget(&self, call: &Call) -> Result<(), TransportError> {
        let sink = &self.sink;
        match call.clone() {
            Call::Halve(n) => sink.halve(n).fire_and_forget().await,
            Call::Shout(text) => sink.shout(text).fire_and_forget().await,
            Call::Negate(n) => sink.negate(n).fire_and_forget().await,
            Call::Reverse(bytes) => sink.reverse(bytes).fire_and_forget().await,
            Call::Sum(a, b) => sink.sum((a, b)).fire_and_forget().await,
            Call::Note(n) => sink.note(n).fire_and_forget().await,
            Call::Ping => sink.ping().fire_and_forget().await,
            Call::Count => sink.count().fire_and_forget().await,
            Call::Blob(len) => sink.blob(len.into()).fire_and_forget().await,
            Call::Boom(n) => sink.boom(n).fire_and_forget().await,
        }
    }

    async fn stray(&self, stray: &Stray) -> Outcome {
        caught(async {
            match stray.clone() {
                Stray::UnknownService => Outcome::of(self.elsewhere.ping().await),
                Stray::AssumesInfallible(n) => Outcome::of(self.skew.halve(n).await),
                Stray::Undecodable(bytes) => Outcome::of(self.skew.shout(not_text(bytes)).await),
                Stray::Misread(n) => Outcome::of(self.skew.negate(n).await),
                Stray::UnknownMethod(n) => Outcome::of(self.skew.added(n).await),
            }
        })
        .await
    }

    async fn forget_stray(&self, stray: &Stray) -> Outcome {
        sent(match stray.clone() {
            Stray::UnknownService => self.elsewhere.ping().fire_and_forget().await,
            Stray::AssumesInfallible(n) => self.skew.halve(n).fire_and_forget().await,
            Stray::Undecodable(bytes) => self.skew.shout(not_text(bytes)).fire_and_forget().await,
            Stray::Misread(n) => self.skew.negate(n).fire_and_forget().await,
            Stray::UnknownMethod(n) => self.skew.added(n).fire_and_forget().await,
        })
    }

    /// Sends `raw` with `call_encoded`, or returns `None` if the transport
    /// isn't encoded.
    async fn raw(&self, raw: &Raw) -> Option<Outcome> {
        let encoded = self.encoded.as_ref()?;
        let (service, method, body) = match raw.clone() {
            Raw::UnknownService => ("Elsewhere", 0, T::Format::encode(())),
            Raw::UnknownMethod(past) => (
                "KitchenSink",
                KitchenSinkRequest::METHODS.len() as u32 + u32::from(past),
                T::Format::encode(0u32),
            ),
            Raw::Undecodable(bytes) => (
                "KitchenSink",
                model::SHOUT,
                T::Format::encode(not_text(bytes)),
            ),
        };
        let body = body.expect("the body encodes");
        Some(match encoded.call_encoded(service, method, body).await {
            Ok(WireResponse::Ok(_)) => Outcome::Ok("a reply".into()),
            Ok(WireResponse::Err(_)) => Outcome::Service("an error".into()),
            Ok(WireResponse::ProtocolError(msg)) => Outcome::Protocol(msg),
            Ok(WireResponse::ShuttingDown) => Outcome::Transport("ShuttingDown".into()),
            Ok(_) => Outcome::Transport("an unknown response".into()),
            Err(e) => Outcome::Transport(format!("{e:?}")),
        })
    }
}

/// `bytes` made invalid as UTF-8 in any format: `0xff` never appears in it.
fn not_text(mut bytes: Vec<u8>) -> Vec<u8> {
    bytes.push(0xff);
    bytes
}

/// Checks that format `F` carries `call`'s request and `reply` there and
/// back, each as its method writes and reads it.
pub fn check_carry<F: Format>(call: &Call, reply: &Reply)
where
    for<'a> KitchenSinkRequest: ReadRequest<'a, F>,
    u32: Carry<F>,
    u64: Carry<F>,
    i64: Carry<F>,
    (): Carry<F>,
    String: Carry<F>,
    Vec<u8>: Carry<F>,
    (u16, u16): Carry<F>,
{
    let (method, mut body) = write_call::<F>(call);
    assert_eq!(
        KitchenSinkRequest::METHODS[method as usize],
        call.method(),
        "method #{method}"
    );
    let scratch = F::Scratch::default();
    let read = <KitchenSinkRequest as ReadRequest<'_, F>>::read_request(
        method,
        F::incoming(&mut body, &scratch),
    )
    .expect("the request decodes");
    assert_eq!(Call::from_request(read), *call);

    let written = <KitchenSinkRequest as WriteReply<F>>::write_reply(reply.response())
        .expect("the reply encodes");
    let read = read_reply::<F>(reply.method_index(), written);
    assert_eq!(Reply::from_response(read), *reply);
}

/// The index of `call`'s method, and its argument written as its method
/// writes it.
fn write_call<F: Format>(call: &Call) -> (u32, F::Body)
where
    u32: Carry<F>,
    u64: Carry<F>,
    i64: Carry<F>,
    (): Carry<F>,
    String: Carry<F>,
    Vec<u8>: Carry<F>,
    (u16, u16): Carry<F>,
{
    fn write<F: Format, M: CarryMethod<F>>(arg: M::Arg<'_>) -> (u32, F::Body) {
        (M::INDEX, M::write_arg(arg).expect("the request encodes"))
    }
    use kitchen_sink_methods as m;
    match call.clone() {
        Call::Halve(n) => write::<F, m::Halve>(n),
        Call::Shout(text) => write::<F, m::Shout>(text),
        Call::Negate(n) => write::<F, m::Negate>(n),
        Call::Reverse(bytes) => write::<F, m::Reverse>(bytes),
        Call::Sum(a, b) => write::<F, m::Sum>((a, b)),
        Call::Note(n) => write::<F, m::Note>(n),
        Call::Ping => write::<F, m::Ping>(()),
        Call::Count => write::<F, m::Count>(()),
        Call::Blob(len) => write::<F, m::Blob>(len.into()),
        Call::Boom(n) => write::<F, m::Boom>(n),
    }
}

/// Reads the reply to method `method`, as its method reads it.
fn read_reply<F: Format>(method: u32, written: Result<F::Body, F::Body>) -> KitchenSinkResponse
where
    u32: Carry<F>,
    u64: Carry<F>,
    i64: Carry<F>,
    (): Carry<F>,
    String: Carry<F>,
    Vec<u8>: Carry<F>,
{
    fn read<F: Format, M: CarryReply<F> + OwnedReply>(
        written: Result<F::Body, F::Body>,
    ) -> Result<M::Owned, M::Err> {
        let mut reply = EncodedReply::<M, F>::new(written);
        let outcome = reply.read().expect("the reply decodes");
        outcome.map(M::owned)
    }
    use KitchenSinkResponse as R;
    use kitchen_sink_methods as m;
    match method {
        m::Halve::INDEX => R::Halve(read::<F, m::Halve>(written)),
        m::Shout::INDEX => R::Shout(read::<F, m::Shout>(written)),
        m::Negate::INDEX => R::Negate(read::<F, m::Negate>(written)),
        m::Reverse::INDEX => R::Reverse(read::<F, m::Reverse>(written)),
        m::Sum::INDEX => R::Sum(read::<F, m::Sum>(written)),
        m::Note::INDEX => R::Note(read::<F, m::Note>(written)),
        m::Ping::INDEX => R::Ping(read::<F, m::Ping>(written)),
        m::Count::INDEX => R::Count(read::<F, m::Count>(written)),
        m::Blob::INDEX => R::Blob(read::<F, m::Blob>(written)),
        m::Boom::INDEX => R::Boom(read::<F, m::Boom>(written)),
        _ => panic!("the kitchen sink has no method #{method}"),
    }
}
