//! `#[rpc]` methods may return a plain type, or a `Result` whose error type is
//! `!` or `Infallible`, as well as a fallible `Result<T, E>`.

use std::convert::Infallible;

use lateen::{CallError, InMemoryTransport, Postcard, Server, TcpTransport, rpc};

#[rpc]
pub trait Counter {
    async fn bump(&self);
    async fn reset(&self) -> ();
    async fn get(&self) -> u32;
    async fn add(&self, by: u32) -> Result<u32, !>;
    async fn double(&self, n: u32) -> Result<u32, Infallible>;
    async fn qualified(&self) -> std::result::Result<(), std::convert::Infallible>;
    async fn checked_sub(&self, by: u32) -> Result<u32, String>;
}

#[derive(Default)]
struct Count(std::sync::Mutex<u32>);

impl Count {
    fn with<T>(&self, f: impl FnOnce(&mut u32) -> T) -> T {
        f(&mut self.0.lock().unwrap())
    }
}

impl Counter for Count {
    async fn bump(&self) {
        self.with(|n| *n += 1);
    }

    async fn reset(&self) -> () {
        self.with(|n| *n = 0);
    }

    async fn get(&self) -> u32 {
        self.with(|n| *n)
    }

    async fn add(&self, by: u32) -> Result<u32, !> {
        Ok(self.with(|n| {
            *n += by;
            *n
        }))
    }

    async fn double(&self, n: u32) -> Result<u32, Infallible> {
        Ok(n * 2)
    }

    async fn qualified(&self) -> std::result::Result<(), std::convert::Infallible> {
        Ok(())
    }

    async fn checked_sub(&self, by: u32) -> Result<u32, String> {
        self.with(|n| {
            *n = n.checked_sub(by).ok_or_else(|| format!("{n} < {by}"))?;
            Ok(*n)
        })
    }
}

fn in_memory_client() -> CounterClient<InMemoryTransport<Postcard>> {
    CounterClient::new(
        InMemoryTransport::<Postcard>::builder()
            .register(CounterDispatcher::new(Count::default()))
            .build(),
    )
}

/// Each shape of return type round-trips, and methods that cannot fail give
/// the client a `CallError<!>`.
#[tokio::test]
async fn every_return_shape_round_trips() {
    let client = in_memory_client();

    let bumped: Result<(), CallError<!>> = client.bump().await;
    bumped.unwrap();
    let got: Result<u32, CallError<!>> = client.get().await;
    assert_eq!(got.unwrap(), 1);

    let added: Result<u32, CallError<!>> = client.add(4).await;
    assert_eq!(added.unwrap(), 5);

    let doubled: Result<u32, CallError<Infallible>> = client.double(21).await;
    assert_eq!(doubled.unwrap(), 42);

    let qualified: Result<(), CallError<!>> = client.qualified().await;
    qualified.unwrap();

    assert_eq!(client.checked_sub(2).await.unwrap(), 3);
    assert!(matches!(
        client.checked_sub(10).await,
        Err(CallError::Service(msg)) if msg == "3 < 10"
    ));

    let reset: Result<(), CallError<!>> = client.reset().await;
    reset.unwrap();
    assert_eq!(client.get().await.unwrap(), 0);
}

/// The same methods work over TCP.
#[tokio::test]
async fn infallible_methods_over_tcp() {
    // Bind to port 0 to get an OS-assigned free port, and hand the listener to
    // the server rather than dropping it, so nothing else can take the port in
    // between.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = Server::<Postcard>::new().register(CounterDispatcher::new(Count::default()));
    tokio::spawn(async move { server.serve_listener(listener).await.unwrap() });

    let client = CounterClient::new(TcpTransport::<Postcard>::connect(addr).await.unwrap());
    client.bump().await.unwrap();
    assert_eq!(client.add(2).await.unwrap(), 3);
    assert_eq!(client.get().await.unwrap(), 3);
}

mod fallible {
    #[lateen::rpc]
    pub trait Mismatch {
        async fn go(&self) -> Result<u32, String>;
    }

    pub struct AlwaysFails;

    impl Mismatch for AlwaysFails {
        async fn go(&self) -> Result<u32, String> {
            Err("nope".into())
        }
    }
}

mod infallible {
    #[lateen::rpc]
    pub trait Mismatch {
        async fn go(&self) -> u32;
    }
}

/// A client for a method that cannot fail reports a service error from a
/// server built against a fallible version of the trait as a protocol error,
/// rather than misreading it as a value.
#[tokio::test]
async fn service_error_for_infallible_method_is_a_protocol_error() {
    let transport = InMemoryTransport::<Postcard>::builder()
        .register(fallible::MismatchDispatcher::new(fallible::AlwaysFails))
        .build();
    let client = infallible::MismatchClient::new(transport);

    match client.go().await {
        Err(CallError::Protocol(msg)) => assert!(msg.contains("disagree"), "got {msg}"),
        other => panic!("expected a protocol error, got {other:?}"),
    }
}

mod not_send {
    use std::marker::PhantomData;

    /// A reply that is not `Send`, as a value tied to one thread might be.
    #[derive(serde::Serialize, serde::Deserialize)]
    pub struct Local(pub u32, PhantomData<*const ()>);

    #[lateen::rpc]
    pub trait Pinned {
        async fn get(&self, n: u32) -> Local;
    }

    pub struct Handler;

    impl Pinned for Handler {
        async fn get(&self, n: u32) -> Local {
            Local(n, PhantomData)
        }
    }
}

/// A reply need not be `Send`, in memory or over TCP.
#[tokio::test]
async fn replies_need_not_be_send() {
    use not_send::{Handler, PinnedClient, PinnedDispatcher};

    let in_memory = PinnedClient::new(
        InMemoryTransport::<Postcard>::builder()
            .register(PinnedDispatcher::new(Handler))
            .build(),
    );
    assert_eq!(in_memory.get(1).await.unwrap().0, 1);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = Server::<Postcard>::new().register(PinnedDispatcher::new(Handler));
    tokio::spawn(async move { server.serve_listener(listener).await.unwrap() });
    let tcp = PinnedClient::new(TcpTransport::<Postcard>::connect(addr).await.unwrap());
    assert_eq!(tcp.get(2).await.unwrap().0, 2);
}
