//! Shutting things down one at a time through `Shutdownable`, and the
//! shutdown passing down from a host to its services, their handlers and
//! what those hold, but never up.

use lateen::{
    CallError, CarryRequest, Direct, DirectTransport, InFlight, InMemoryTransport, Postcard,
    Server, ServiceRequest, Shutdown, Shutdownable, TcpTransport, TransportError, TransportExt,
    frame::{Batch, RequestItem},
    framing::{write_frame, write_hello},
    hello::Hello,
    rpc,
};
use std::{
    future::{Future, IntoFuture},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpStream},
    sync::watch,
    task::JoinHandle,
};

#[rpc]
pub trait Task {
    /// Waits until the gate opens.
    async fn run(&self, n: u32) -> u32;
    fn ping(&self) -> u32;
}

/// What happened, in order, across every handler that shares it.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
    fn push(&self, event: impl Into<String>) {
        self.0.lock().unwrap().push(event.into());
    }

    fn events(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

/// Holds `run` until the gate opens, and logs its runs and its shutdown.
struct Gated {
    name: &'static str,
    gate: watch::Receiver<bool>,
    log: Log,
}

impl Task for Gated {
    async fn run(&self, n: u32) -> u32 {
        let _ = self.gate.clone().wait_for(|&open| open).await;
        self.log.push(format!("{} ran {n}", self.name));
        n
    }

    fn ping(&self) -> u32 {
        0
    }
}

impl Shutdownable for Gated {
    async fn shutdown(&self) {
        self.log.push(format!("{} shut down", self.name));
    }
}

/// A handler for `name`, with its gate open or closed.
fn gated(name: &'static str, open: bool, log: &Log) -> (Gated, watch::Sender<bool>) {
    let (gate, gate_rx) = watch::channel(open);
    let handler = Gated {
        name,
        gate: gate_rx,
        log: log.clone(),
    };
    (handler, gate)
}

/// Passes each call on to a client it holds, and its shutdown too.
struct Forwarder {
    downstream: TaskClient<DirectTransport>,
    log: Log,
}

impl Task for Forwarder {
    async fn run(&self, n: u32) -> u32 {
        self.downstream.run(n).await.unwrap_or(0)
    }

    fn ping(&self) -> u32 {
        1
    }
}

impl Shutdownable for Forwarder {
    async fn shutdown(&self) {
        self.log.push("forwarder shut down");
        self.downstream.shutdown().await;
    }
}

/// A `DirectTransport` for `handler`, listening to `shutdown` if given, with
/// its driver spawned.
fn direct(
    dispatcher: TaskDispatcher<impl Task>,
    shutdown: Option<&Shutdown>,
) -> (DirectTransport, JoinHandle<()>) {
    let builder = DirectTransport::builder().register(dispatcher);
    let builder = match shutdown {
        Some(shutdown) => builder.shutdown(shutdown.clone(), InFlight::Continue),
        None => builder,
    };
    let (transport, driver) = builder.build();
    (transport, tokio::spawn(driver))
}

async fn within<T>(f: impl IntoFuture<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(2), f)
        .await
        .expect("timed out")
}

/// Whether `f` is still pending after a moment.
async fn still_pending(f: &mut (impl Future + Unpin)) -> bool {
    tokio::time::timeout(Duration::from_millis(30), f)
        .await
        .is_err()
}

fn is_shutting_down<T>(result: &Result<T, CallError<!>>) -> bool {
    matches!(
        result,
        Err(CallError::Transport(TransportError::ShuttingDown))
    )
}

// ── Shutdown tokens ───────────────────────────────────────────────────────────

#[tokio::test]
async fn a_child_is_triggered_with_its_parent_but_not_the_other_way() {
    let parent = Shutdown::new();
    let child = parent.child();
    let grandchild = child.child();

    child.trigger();
    assert!(grandchild.is_triggered());
    assert!(!parent.is_triggered());

    let sibling = parent.child();
    parent.trigger();
    assert!(sibling.is_triggered());
    within(sibling.triggered()).await;
    assert!(parent.child().is_triggered(), "born after the trigger");
}

#[tokio::test]
async fn shutdowns_that_adopt_each_other_trigger_once() {
    let a = Shutdown::new();
    let b = Shutdown::new();
    a.adopt(&b);
    b.adopt(&a);
    b.trigger();
    assert!(a.is_triggered());
}

// ── In-process transports ─────────────────────────────────────────────────────

#[tokio::test]
async fn shutting_one_transport_down_leaves_its_shutdown_and_its_siblings_alone() {
    let log = Log::default();
    let parent = Shutdown::new();
    let (one, _) = gated("one", true, &log);
    let (two, _) = gated("two", true, &log);
    let (one, one_driver) = direct(TaskDispatcher::new(one).on_shutdown(), Some(&parent));
    let (two, _two_driver) = direct(TaskDispatcher::new(two).on_shutdown(), Some(&parent));

    within(one.shutdown()).await;
    within(one_driver).await.unwrap();
    assert!(!parent.is_triggered());
    assert!(is_shutting_down(&TaskClient::new(one.clone()).ping().await));
    let two = TaskClient::new(two);
    assert_eq!(within(two.ping()).await.unwrap(), 0);
    assert_eq!(log.events(), ["one shut down"]);

    parent.trigger();
    assert!(is_shutting_down(&two.ping().await));
}

#[tokio::test]
async fn a_direct_transport_shuts_its_services_down_once_its_tells_have_run() {
    let log = Log::default();
    let (worker, gate) = gated("worker", false, &log);
    let (transport, _driver) = direct(TaskDispatcher::new(worker).on_shutdown(), None);
    within(TaskClient::new(transport.clone()).run(1).fire_and_forget())
        .await
        .unwrap();

    let mut shutting = Box::pin(transport.shutdown());
    assert!(
        still_pending(&mut shutting).await,
        "didn't wait for the tell"
    );
    assert!(log.events().is_empty(), "shut down under a running tell");

    gate.send_replace(true);
    within(shutting).await;
    assert_eq!(log.events(), ["worker ran 1", "worker shut down"]);
}

#[tokio::test]
async fn a_handler_is_told_only_if_its_dispatcher_opts_in() {
    let log = Log::default();
    let (told, _) = gated("told", true, &log);
    let (untold, _) = gated("untold", true, &log);
    let (told, _) = direct(TaskDispatcher::new(told).on_shutdown(), None);
    let (untold, _) = direct(TaskDispatcher::new(untold), None);

    within(told.shutdown()).await;
    within(untold.shutdown()).await;
    assert_eq!(log.events(), ["told shut down"]);
}

#[tokio::test]
async fn a_handler_passes_the_shutdown_on_to_the_clients_it_holds() {
    let log = Log::default();
    let (worker, _) = gated("worker", true, &log);
    let (downstream, downstream_driver) = direct(TaskDispatcher::new(worker).on_shutdown(), None);
    let forwarder = Forwarder {
        downstream: TaskClient::new(downstream.clone()),
        log: log.clone(),
    };
    let (upstream, _) = direct(TaskDispatcher::new(forwarder).on_shutdown(), None);
    let upstream = TaskClient::new(upstream);
    assert_eq!(within(upstream.run(3)).await.unwrap(), 3);

    // Through the generated client, which shuts its transport down.
    within(upstream.shutdown()).await;
    within(downstream_driver).await.unwrap();
    assert_eq!(
        log.events(),
        ["worker ran 3", "forwarder shut down", "worker shut down"]
    );
    assert!(is_shutting_down(&TaskClient::new(downstream).ping().await));
}

#[tokio::test]
async fn in_memory_shuts_its_services_down() {
    let log = Log::default();
    let (worker, _) = gated("worker", true, &log);
    let transport = InMemoryTransport::<Direct>::builder()
        .register(TaskDispatcher::new(worker).on_shutdown())
        .build();
    within(transport.shutdown()).await;
    assert_eq!(log.events(), ["worker shut down"]);
    assert!(is_shutting_down(&TaskClient::new(transport).ping().await));
}

/// With no driver, the first request after the trigger shuts the services
/// down.
#[tokio::test]
async fn in_memory_shuts_its_services_down_on_the_first_request_after_a_trigger() {
    let log = Log::default();
    let (worker, _) = gated("worker", true, &log);
    let shutdown = Shutdown::new();
    let client = TaskClient::new(
        InMemoryTransport::<Direct>::builder()
            .register(TaskDispatcher::new(worker).on_shutdown())
            .shutdown(shutdown.clone())
            .build(),
    );
    shutdown.trigger();
    assert!(log.events().is_empty());
    assert!(is_shutting_down(&within(client.ping()).await));
    assert_eq!(log.events(), ["worker shut down"]);
    assert!(is_shutting_down(&within(client.ping()).await));
    assert_eq!(log.events(), ["worker shut down"], "shut down twice");
}

#[tokio::test]
async fn cancel_on_shuts_down_what_it_wraps_but_not_its_shutdown() {
    let log = Log::default();
    let (worker, _) = gated("worker", true, &log);
    let (transport, driver) = direct(TaskDispatcher::new(worker).on_shutdown(), None);
    let parent = Shutdown::new();
    let cancelling = transport.clone().cancel_on(parent.clone());

    within(cancelling.shutdown()).await;
    within(driver).await.unwrap();
    assert!(!parent.is_triggered());
    assert_eq!(log.events(), ["worker shut down"]);
    assert!(is_shutting_down(&TaskClient::new(transport).ping().await));
}

/// The transport's own `Shutdown` is held weakly by the one it was given, so
/// the driver holds it, and still hears the trigger, once every clone is gone.
#[tokio::test]
async fn a_direct_driver_hears_the_trigger_once_every_clone_is_gone() {
    let log = Log::default();
    let (worker, _gate) = gated("worker", false, &log);
    let shutdown = Shutdown::new();
    let (transport, driver) = DirectTransport::builder()
        .register(TaskDispatcher::new(worker).on_shutdown())
        .shutdown(shutdown.clone(), InFlight::Cancel)
        .build();
    let mut driver = tokio::spawn(driver);
    within(TaskClient::new(transport.clone()).run(1).fire_and_forget())
        .await
        .unwrap();
    drop(transport);
    assert!(
        still_pending(&mut driver).await,
        "the tell is still running"
    );

    shutdown.trigger();
    within(driver).await.unwrap();
    assert_eq!(log.events(), ["worker shut down"]);
}

/// The driver takes the dispatchers away itself, so they are shut down even
/// if every clone is dropped before it sees the trigger.
#[tokio::test]
async fn a_direct_transport_dropped_after_the_trigger_still_shuts_its_services_down() {
    let log = Log::default();
    let (worker, _) = gated("worker", true, &log);
    let shutdown = Shutdown::new();
    let (transport, driver) = DirectTransport::builder()
        .register(TaskDispatcher::new(worker).on_shutdown())
        .shutdown(shutdown.clone(), InFlight::Continue)
        .build();
    shutdown.trigger();
    drop(transport);
    within(driver).await;
    assert_eq!(log.events(), ["worker shut down"]);
}

/// Shuts down only once its gate opens.
struct SlowToShutDown {
    gate: watch::Receiver<bool>,
    log: Log,
}

impl Task for SlowToShutDown {
    async fn run(&self, n: u32) -> u32 {
        n
    }

    fn ping(&self) -> u32 {
        0
    }
}

impl Shutdownable for SlowToShutDown {
    async fn shutdown(&self) {
        self.log.push("shutting down");
        let _ = self.gate.clone().wait_for(|&open| open).await;
        self.log.push("shut down");
    }
}

/// The request carrying out the shutdown is dropped partway: the next one
/// carries on, rather than the service never being shut down.
#[tokio::test]
async fn in_memory_carries_on_a_shutdown_whose_request_was_dropped() {
    let log = Log::default();
    let (gate, gate_rx) = watch::channel(false);
    let shutdown = Shutdown::new();
    let client = TaskClient::new(
        InMemoryTransport::<Direct>::builder()
            .register(
                TaskDispatcher::new(SlowToShutDown {
                    gate: gate_rx,
                    log: log.clone(),
                })
                .on_shutdown(),
            )
            .shutdown(shutdown.clone())
            .build(),
    );
    shutdown.trigger();
    let mut first = Box::pin(client.ping().into_future());
    assert!(still_pending(&mut first).await, "didn't wait for the hook");
    drop(first);
    assert_eq!(log.events(), ["shutting down"]);

    gate.send_replace(true);
    assert!(is_shutting_down(&within(client.ping()).await));
    assert_eq!(log.events(), ["shutting down", "shut down"]);
}

/// The race left in the in-memory transport's closing. A request made while
/// another carries out the shutdown is refused at once, so that one made by
/// a service's own shutdown doesn't wait for itself. But if the request
/// carrying it out is dropped then, nothing carries it on until the next
/// request or `shutdown()`, though the shutdown was triggered and requests
/// are being refused.
#[tokio::test]
#[ignore = "known race: a dropped carrier stalls the shutdown until the next request"]
async fn in_memory_finishes_a_shutdown_whose_carrier_is_dropped_after_refusing_another() {
    let log = Log::default();
    let (gate, gate_rx) = watch::channel(false);
    let shutdown = Shutdown::new();
    let client = TaskClient::new(
        InMemoryTransport::<Direct>::builder()
            .register(
                TaskDispatcher::new(SlowToShutDown {
                    gate: gate_rx,
                    log: log.clone(),
                })
                .on_shutdown(),
            )
            .shutdown(shutdown.clone())
            .build(),
    );
    shutdown.trigger();
    let mut carrier = Box::pin(client.ping().into_future());
    assert!(
        still_pending(&mut carrier).await,
        "didn't wait for the hook"
    );
    assert!(
        is_shutting_down(&within(client.ping()).await),
        "a second request waited for the first's shutdown"
    );
    drop(carrier);

    gate.send_replace(true);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        log.events(),
        ["shutting down", "shut down"],
        "the shutdown stalled once its carrier was dropped"
    );
}

/// Requests of its own transport, from a service as it shuts down.
struct CallsItself {
    me: Arc<OnceLock<TaskClient<InMemoryTransport<Direct>>>>,
    log: Log,
}

impl Task for CallsItself {
    async fn run(&self, n: u32) -> u32 {
        n
    }

    fn ping(&self) -> u32 {
        0
    }
}

impl Shutdownable for CallsItself {
    async fn shutdown(&self) {
        let me = self.me.get().unwrap();
        if is_shutting_down(&me.ping().await) {
            self.log.push("refused");
        }
    }
}

/// A request made by a service's shutdown is refused, rather than waiting
/// for the shutdown it is part of.
#[tokio::test]
async fn in_memory_refuses_a_request_its_shutdown_makes() {
    let log = Log::default();
    let me = Arc::default();
    let client = TaskClient::new(
        InMemoryTransport::<Direct>::builder()
            .register(
                TaskDispatcher::new(CallsItself {
                    me: Arc::clone(&me),
                    log: log.clone(),
                })
                .on_shutdown(),
            )
            .build(),
    );
    assert!(me.set(client.clone()).is_ok());
    within(client.shutdown()).await;
    assert_eq!(log.events(), ["refused"]);
}

// ── TCP ───────────────────────────────────────────────────────────────────────

/// A server for `handler`, listening to `shutdown` if given, serving on a
/// spawned task. Returns its address, its handle and the task.
async fn serve(
    dispatcher: TaskDispatcher<impl Task>,
    shutdown: Option<&Shutdown>,
) -> (
    String,
    lateen::ServerHandle,
    JoinHandle<std::io::Result<()>>,
) {
    let server = Server::<Postcard>::new().register(dispatcher);
    let server = match shutdown {
        Some(shutdown) => server.shutdown(shutdown.clone(), InFlight::Continue),
        None => server,
    };
    let handle = server.handle();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    (addr, handle, tokio::spawn(server.serve_listener(listener)))
}

async fn connect(addr: &str) -> TaskClient<TcpTransport<Postcard>> {
    TaskClient::new(TcpTransport::connect(addr).await.unwrap())
}

#[tokio::test]
async fn serve_shuts_its_services_down_once_its_calls_are_answered() {
    let log = Log::default();
    let (handler, gate) = gated("server", false, &log);
    let shutdown = Shutdown::new();
    let (addr, _handle, mut serving) =
        serve(TaskDispatcher::new(handler).on_shutdown(), Some(&shutdown)).await;
    let client = connect(&addr).await;
    let mut call = Box::pin(client.run(1).into_future());
    assert!(still_pending(&mut call).await, "the call didn't wait");

    shutdown.trigger();
    assert!(
        still_pending(&mut serving).await,
        "didn't wait for the call"
    );
    assert!(log.events().is_empty(), "shut down under a running call");

    gate.send_replace(true);
    assert_eq!(within(call).await.unwrap(), 1);
    within(serving).await.unwrap().unwrap();
    assert_eq!(log.events(), ["server ran 1", "server shut down"]);
}

#[tokio::test]
async fn a_server_handle_shuts_down_its_server_alone() {
    let log = Log::default();
    let parent = Shutdown::new();
    let (one, _) = gated("one", true, &log);
    let (two, _) = gated("two", true, &log);
    let (one_addr, one, one_serving) =
        serve(TaskDispatcher::new(one).on_shutdown(), Some(&parent)).await;
    let (two_addr, _two, _two_serving) =
        serve(TaskDispatcher::new(two).on_shutdown(), Some(&parent)).await;
    let one_client = connect(&one_addr).await;
    let two_client = connect(&two_addr).await;

    within(one.shutdown()).await;
    within(one_serving).await.unwrap().unwrap();
    assert!(!parent.is_triggered());
    assert_eq!(log.events(), ["one shut down"]);
    assert!(is_shutting_down(&within(one_client.ping()).await));
    assert_eq!(within(two_client.ping()).await.unwrap(), 0);
}

#[tokio::test]
async fn shutting_a_client_down_leaves_its_server_running() {
    let log = Log::default();
    let (handler, _) = gated("server", true, &log);
    let (addr, _handle, mut serving) =
        serve(TaskDispatcher::new(handler).on_shutdown(), None).await;
    let shutdown = Shutdown::new();
    let first = TaskClient::new(
        TcpTransport::<Postcard>::builder()
            .shutdown(shutdown.clone(), InFlight::Continue)
            .connect(&addr)
            .await
            .unwrap(),
    );
    assert_eq!(within(first.ping()).await.unwrap(), 0);

    within(first.shutdown()).await;
    assert!(!shutdown.is_triggered());
    assert!(is_shutting_down(&first.ping().await));
    assert_eq!(within(connect(&addr).await.ping()).await.unwrap(), 0);
    assert!(still_pending(&mut serving).await, "the server stopped");
    assert!(log.events().is_empty(), "the server's services shut down");
}

#[tokio::test]
async fn a_handle_shuts_down_the_services_of_a_server_not_serving() {
    let log = Log::default();
    let (handler, _) = gated("idle", true, &log);
    let server = Server::<Postcard>::new().register(TaskDispatcher::new(handler).on_shutdown());
    within(server.handle().shutdown()).await;
    assert_eq!(log.events(), ["idle shut down"]);
}

#[tokio::test]
async fn a_handle_waits_for_connections_served_without_spawning() {
    let log = Log::default();
    let (handler, gate) = gated("server", false, &log);
    let server =
        Arc::new(Server::<Postcard>::new().register(TaskDispatcher::new(handler).on_shutdown()));
    let handle = server.handle();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let serving = tokio::spawn({
        let server = Arc::clone(&server);
        async move {
            let (stream, _) = listener.accept().await.unwrap();
            server.serve_connection(stream).await
        }
    });
    let client = connect(&addr).await;
    let mut call = Box::pin(client.run(1).into_future());
    assert!(still_pending(&mut call).await, "the call didn't wait");

    let mut shutting = Box::pin(handle.shutdown());
    assert!(
        still_pending(&mut shutting).await,
        "didn't wait for the call"
    );
    assert!(log.events().is_empty(), "shut down under a running call");

    gate.send_replace(true);
    assert_eq!(within(call).await.unwrap(), 1);
    within(serving).await.unwrap().unwrap();
    within(shutting).await;
    assert_eq!(log.events(), ["server ran 1", "server shut down"]);
}

/// The connections `serve` accepted keep the services from being shut down
/// under them, even once its future is dropped and they run detached.
#[tokio::test]
async fn a_handle_waits_for_connections_left_running_by_a_dropped_serve() {
    let log = Log::default();
    let (handler, gate) = gated("server", false, &log);
    let shutdown = Shutdown::new();
    let (addr, handle, serving) =
        serve(TaskDispatcher::new(handler).on_shutdown(), Some(&shutdown)).await;
    let client = connect(&addr).await;
    let mut call = Box::pin(client.run(1).into_future());
    assert!(still_pending(&mut call).await, "the call didn't wait");
    serving.abort();
    assert!(serving.await.unwrap_err().is_cancelled());

    let mut shutting = Box::pin(handle.shutdown());
    assert!(
        still_pending(&mut shutting).await,
        "didn't wait for the connection"
    );
    assert!(log.events().is_empty(), "shut down under a running call");

    gate.send_replace(true);
    assert_eq!(within(call).await.unwrap(), 1);
    within(shutting).await;
    assert_eq!(log.events(), ["server ran 1", "server shut down"]);
}

/// A `serve_connection` or `serve_listener` future counts from when it is
/// made, so the services aren't shut down before it is polled.
#[tokio::test]
async fn a_handle_waits_for_serving_futures_not_yet_polled() {
    let log = Log::default();
    let (handler, _) = gated("server", true, &log);
    let server = Server::<Postcard>::new().register(TaskDispatcher::new(handler).on_shutdown());
    let handle = server.handle();
    let (stream, _client_end) = tokio::io::duplex(64);
    let connection = server.serve_connection(stream);
    let listening = server.serve_listener(TcpListener::bind("127.0.0.1:0").await.unwrap());

    let mut shutting = Box::pin(handle.shutdown());
    assert!(
        still_pending(&mut shutting).await,
        "didn't wait for the futures"
    );
    drop(connection);
    assert!(
        still_pending(&mut shutting).await,
        "didn't wait for serve_listener"
    );
    assert!(log.events().is_empty());
    drop(listening);
    within(shutting).await;
    assert_eq!(log.events(), ["server shut down"]);
}

/// Holds its own server's handle, and says when it is dropped.
struct HoldsItsServer {
    _server: lateen::ServerHandle,
    dropped: Arc<AtomicBool>,
}

impl Drop for HoldsItsServer {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

impl Task for HoldsItsServer {
    async fn run(&self, n: u32) -> u32 {
        n
    }

    fn ping(&self) -> u32 {
        0
    }
}

/// The handle doesn't keep the handlers once they have shut down, so one
/// holding its own server's handle is still dropped.
#[tokio::test]
async fn a_server_drops_its_handlers_once_they_have_shut_down() {
    let dropped = Arc::new(AtomicBool::new(false));
    let server = Server::<Postcard>::new();
    let handle = server.handle();
    let server = server.register(TaskDispatcher::new(HoldsItsServer {
        _server: handle.clone(),
        dropped: Arc::clone(&dropped),
    }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let serving = tokio::spawn(server.serve_listener(listener));
    within(handle.shutdown()).await;
    within(serving).await.unwrap().unwrap();
    drop(handle);
    assert!(dropped.load(Ordering::SeqCst), "the handler was kept");
}

/// A fire-and-forget `run(n)`, as a client lays it out.
fn tell(n: u32) -> Vec<u8> {
    let req = TaskRequest::Run(n);
    let request = RequestItem {
        call: None,
        service: TaskRequest::SERVICE.into(),
        method: req.method_index(),
        body: CarryRequest::<Postcard>::write_request(req).unwrap(),
    };
    Batch::of(request).to_bytes().unwrap()
}

/// The race in an accept loop around `serve_connection`: the shutdown is
/// triggered, then awaited while a client that already sent a tell waits to
/// be accepted. The loop's `ServingGuard` holds the shutdown off until the
/// loop has made that connection's future. Without the guard, nothing is
/// serving when the shutdown is awaited, so it shuts the service down at
/// once, and the tell then runs on a handler that has shut down.
#[tokio::test]
async fn a_serving_guard_holds_the_shutdown_for_connections_waiting_to_be_accepted() {
    let log = Log::default();
    let (handler, _) = gated("server", true, &log);
    let server = Server::<Postcard>::new().register(TaskDispatcher::new(handler).on_shutdown());
    let handle = server.handle();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    write_hello(&mut client, &Hello::of::<Postcard>())
        .await
        .unwrap();
    write_frame(&mut client, &tell(1)).await.unwrap();

    let accepting = handle.serving();
    handle.shutdown_token().trigger();
    let mut shutting = Box::pin(handle.shutdown());
    assert!(
        still_pending(&mut shutting).await,
        "didn't wait for the accept loop"
    );
    assert!(log.events().is_empty(), "shut down before the queued tell");

    // The accept loop, having seen the trigger, serves what is queued.
    let (queued, _) = listener.accept().await.unwrap();
    let connection = tokio::spawn(server.serve_connection(queued));
    drop(accepting);
    client.shutdown().await.unwrap();
    within(connection).await.unwrap().unwrap();
    within(shutting).await;
    assert_eq!(log.events(), ["server ran 1", "server shut down"]);
}
