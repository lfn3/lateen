//! The peer check over TCP: peers connect only if they use the same format,
//! in the same byte order, and a refused client has none of its requests run.

use lateen::{
    CallError, Carry, CarryRequest, Fixed, Flat, Format, Holds, Postcard, ReadRequest, Server,
    ServiceRequest, TcpTransport, TransportError,
    frame::{Batch, CallId, RequestItem},
    framing::write_frame,
    hello::{ByteOrder, Hello, Incompatible},
    rpc,
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpStream},
};

#[rpc]
pub trait Counter {
    async fn bump(&self) -> u32;
}

#[derive(Clone, Default)]
struct Count(Arc<AtomicU32>);

impl Count {
    fn get(&self) -> u32 {
        self.0.load(SeqCst)
    }
}

impl Counter for Count {
    async fn bump(&self) -> u32 {
        self.0.fetch_add(1, SeqCst) + 1
    }
}

async fn within<T>(f: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), f)
        .await
        .expect("timed out")
}

/// A listener, and a server of format `F` that counts its calls in `count`.
async fn serve_one<F>(count: &Count) -> (TcpListener, Server<F>)
where
    F: Format<Body = Vec<u8>>,
    for<'a> CounterRequest: ReadRequest<'a, F>,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = Server::<F>::new().register(CounterDispatcher::new(count.clone()));
    (listener, server)
}

/// Serves the first connection to `listener`, returning how that went.
async fn served<F: Format<Body = Vec<u8>>>(
    listener: TcpListener,
    server: Server<F>,
) -> Result<(), TransportError> {
    let (stream, _) = listener.accept().await.unwrap();
    server.serve_connection(stream).await
}

/// Connects a `C` client to an `S` server, makes one call, then hangs up.
async fn call<C, S>() -> u32
where
    C: Format<Body = Vec<u8>>,
    S: Format<Body = Vec<u8>>,
    for<'a> CounterRequest: ReadRequest<'a, S>,
    (): Carry<C>,
    u32: Carry<C>,
    // Implied by `Format::Body`, but lost once `Body` is named.
    Vec<u8>: Holds<C>,
{
    let count = Count::default();
    let (listener, server) = serve_one::<S>(&count).await;
    let addr = listener.local_addr().unwrap();
    let client = async {
        let client = CounterClient::new(TcpTransport::<C>::connect(addr).await.unwrap());
        client.bump().await.unwrap()
    };
    let (served, bumped) = within(async { tokio::join!(served(listener, server), client) }).await;
    served.unwrap();
    bumped
}

/// Peers of one format connect, and so do `Fixed` and `Flat` peers, whose
/// messages have the same bytes.
#[tokio::test]
async fn matching_peers_connect() {
    assert_eq!(call::<Postcard, Postcard>().await, 1);
    assert_eq!(call::<Flat, Flat>().await, 1);
    assert_eq!(call::<Fixed, Flat>().await, 1);
    assert_eq!(call::<Flat, Fixed>().await, 1);
}

fn assert_incompatible<T: std::fmt::Debug>(
    result: Result<T, TransportError>,
    expected: &Incompatible,
) {
    assert!(
        matches!(&result, Err(TransportError::Incompatible(why)) if why == expected),
        "got {result:?}"
    );
}

fn formats(ours: &str, theirs: &str) -> Incompatible {
    Incompatible::Format {
        ours: ours.into(),
        theirs: theirs.into(),
    }
}

fn other_order() -> ByteOrder {
    match ByteOrder::NATIVE {
        ByteOrder::Little => ByteOrder::Big,
        ByteOrder::Big => ByteOrder::Little,
    }
}

/// `Flat`'s hello, as a peer of the other byte order would send it.
fn swapped_hello() -> Vec<u8> {
    Hello {
        byte_order: Some(other_order()),
        ..Hello::of::<Flat>()
    }
    .to_bytes()
}

fn swapped(ours: ByteOrder, theirs: ByteOrder) -> Incompatible {
    Incompatible::ByteOrder {
        format: "flat".into(),
        ours: Some(ours),
        theirs: Some(theirs),
    }
}

/// A client of another format fails at connect, and the server refuses it,
/// each naming both formats.
#[tokio::test]
async fn a_client_of_another_format_is_refused_at_connect() {
    let count = Count::default();
    let (listener, server) = serve_one::<Postcard>(&count).await;
    let addr = listener.local_addr().unwrap();
    let (served, connected) = within(async {
        tokio::join!(
            served(listener, server),
            TcpTransport::<Flat>::connect(addr)
        )
    })
    .await;
    assert_incompatible(connected.map(|_| ()), &formats("flat", "postcard"));
    assert_incompatible(served, &formats("postcard", "flat"));
}

/// A client from `from_stream` leaves the check to its driver, which sends
/// no request until it passes: the calls waiting fail with the reason, and
/// none runs.
#[tokio::test]
async fn a_refused_client_s_calls_fail_with_the_reason() {
    let count = Count::default();
    let (listener, server) = serve_one::<Postcard>(&count).await;
    let stream = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (transport, driver) = TcpTransport::<Flat>::from_stream(stream);
    let client = CounterClient::new(transport);
    let (served, bumped, ()) =
        within(async { tokio::join!(served(listener, server), client.bump(), driver) }).await;

    assert_incompatible(served, &formats("postcard", "flat"));
    match bumped {
        Err(CallError::Transport(TransportError::Incompatible(why))) => {
            assert_eq!(why, formats("flat", "postcard"));
        }
        other => panic!("expected an incompatible peer, got {other:?}"),
    }
    assert!(matches!(
        client.bump().await,
        Err(CallError::Transport(TransportError::ConnectionClosed))
    ));
    assert_eq!(count.get(), 0);
}

/// A client whose flat values are in the other byte order is refused, and
/// the request it sent after its hello never runs.
#[tokio::test]
async fn a_client_of_another_byte_order_is_refused() {
    let count = Count::default();
    let (listener, server) = serve_one::<Flat>(&count).await;
    let mut stream = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let bump = CounterRequest::Bump;
    let request = Batch::of(RequestItem {
        call: Some(CallId {
            session: 1,
            number: 1,
        }),
        service: CounterRequest::SERVICE.into(),
        method: bump.method_index(),
        body: CarryRequest::<Flat>::write_request(bump).unwrap(),
    });
    write_frame(&mut stream, &swapped_hello()).await.unwrap();
    write_frame(&mut stream, &request.to_bytes().unwrap())
        .await
        .unwrap();

    let served = within(served(listener, server)).await;
    assert_incompatible(served, &swapped(ByteOrder::NATIVE, other_order()));
    assert_eq!(count.get(), 0);
}

/// A server whose flat values are in the other byte order is refused at
/// connect, and so is one that speaks another protocol.
#[tokio::test]
async fn a_server_that_is_not_compatible_is_refused_at_connect() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut first = Vec::new();
    write_frame(&mut first, &swapped_hello()).await.unwrap();
    let serving = async {
        let mut held = Vec::new();
        for first in [first, b"HTTP/1.1 400 Bad Request\r\n\r\n".to_vec()] {
            let (mut stream, _) = listener.accept().await.unwrap();
            stream.write_all(&first).await.unwrap();
            held.push(stream);
        }
        held
    };
    let connecting = async {
        let swapped_server = TcpTransport::<Flat>::connect(addr).await.map(|_| ());
        assert_incompatible(swapped_server, &swapped(ByteOrder::NATIVE, other_order()));
        let http = TcpTransport::<Flat>::connect(addr).await.map(|_| ());
        assert_incompatible(http, &Incompatible::NoHello);
    };
    within(async { tokio::join!(serving, connecting) }).await;
}
