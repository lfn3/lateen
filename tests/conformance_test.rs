//! The conformance suite (see `conformance/mod.rs`) over every transport in
//! the workspace.

mod conformance;

use conformance::service::KitchenSinkRequest;
use conformance::{
    AbortOnDrop, Call, Caps, Harness, KitchenSinkDispatcher, NotEncoded, Reply, Running, Serves,
    Sink, check, check_carry, ops,
};
use hegel::TestCase;
use hegel::generators as gs;
use lateen::{
    Direct, DirectTransport, Flat, Format, InMemoryTransport, Postcard, ReadRequest, Server,
    TcpTransport,
};
use std::marker::PhantomData;
use tokio::net::TcpListener;

/// `InMemoryTransport` in format `F`.
struct InMemory<F>(PhantomData<F>);

impl<F: Format> Harness for InMemory<F>
where
    InMemoryTransport<F>: Serves,
    for<'a> KitchenSinkRequest: ReadRequest<'a, F>,
{
    type Format = F;
    type Transport = InMemoryTransport<F>;
    type Encoded = NotEncoded<F>;
    const NAME: &'static str = "InMemoryTransport";
    const CAPS: Caps = Caps::IN_MEMORY;

    async fn start(
        &self,
        dispatcher: KitchenSinkDispatcher<Sink>,
    ) -> Running<Self::Transport, Self::Encoded> {
        Running {
            transport: InMemoryTransport::builder().register(dispatcher).build(),
            encoded: None,
            driver: None,
            guard: None,
        }
    }
}

/// `DirectTransport`, whose driver the suite polls.
struct DirectHarness;

impl Harness for DirectHarness {
    type Format = Direct;
    type Transport = DirectTransport;
    type Encoded = NotEncoded<Direct>;
    const NAME: &'static str = "DirectTransport";
    const CAPS: Caps = Caps::DIRECT;

    async fn start(
        &self,
        dispatcher: KitchenSinkDispatcher<Sink>,
    ) -> Running<Self::Transport, Self::Encoded> {
        let (transport, driver) = DirectTransport::builder().register(dispatcher).build();
        Running {
            transport,
            encoded: None,
            driver: Some(Box::pin(driver)),
            guard: None,
        }
    }
}

/// `TcpTransport` in format `F`, to a server running `Server::serve_listener`
/// or, with `CONNECTION`, `Server::serve_connection`.
struct Tcp<F, const CONNECTION: bool>(PhantomData<F>);

impl<F: Format<Body = Vec<u8>>, const CONNECTION: bool> Harness for Tcp<F, CONNECTION>
where
    TcpTransport<F>: Serves,
    for<'a> KitchenSinkRequest: ReadRequest<'a, F>,
{
    type Format = F;
    type Transport = TcpTransport<F>;
    type Encoded = TcpTransport<F>;
    const NAME: &'static str = if CONNECTION {
        "TcpTransport to serve_connection"
    } else {
        "TcpTransport to serve"
    };
    const CAPS: Caps = Caps::TCP;

    async fn start(
        &self,
        dispatcher: KitchenSinkDispatcher<Sink>,
    ) -> Running<Self::Transport, Self::Encoded> {
        let server = Server::<F>::new().register(dispatcher);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let serving = tokio::spawn(async move {
            if CONNECTION {
                let (stream, _) = listener.accept().await.unwrap();
                server.serve_connection(stream).await.unwrap();
            } else {
                server.serve_listener(listener).await.unwrap();
            }
        });
        let transport = TcpTransport::<F>::connect(addr).await.unwrap();
        Running {
            encoded: Some(transport.clone()),
            transport,
            driver: None,
            guard: Some(Box::new(AbortOnDrop(serving))),
        }
    }
}

/// One drawn sequence of operations, run over every transport.
#[tokio::test]
#[hegel::test]
async fn every_transport_matches_the_model(tc: TestCase) {
    let ops = tc.draw(ops());
    check(&InMemory::<Postcard>(PhantomData), &ops).await;
    check(&InMemory::<Direct>(PhantomData), &ops).await;
    check(&InMemory::<Flat>(PhantomData), &ops).await;
    check(&DirectHarness, &ops).await;
    check(&Tcp::<Postcard, false>(PhantomData), &ops).await;
    check(&Tcp::<Postcard, true>(PhantomData), &ops).await;
    check(&Tcp::<Flat, false>(PhantomData), &ops).await;
    check(&Tcp::<Flat, true>(PhantomData), &ops).await;
}

/// Every method's request and reply round-trip in each format.
#[hegel::test]
fn requests_and_replies_carry_in_every_format(tc: TestCase) {
    let call = tc.draw(gs::default::<Call>());
    let reply = tc.draw(gs::default::<Reply>());
    check_carry::<Postcard>(&call, &reply);
    check_carry::<Flat>(&call, &reply);
    check_carry::<Direct>(&call, &reply);
}
