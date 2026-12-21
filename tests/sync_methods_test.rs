use hegel::generators as gs;
use hegel::{DefaultGenerator, TestCase};
use lateen::{CallError, InMemoryTransport, Postcard, Server, TcpTransport, Transport, rpc};
use std::sync::atomic::{AtomicU32, Ordering::SeqCst};

/// Between them, these methods cover every kind of call `#[rpc]` accepts:
/// sync and async, with and without a request, and each return shape.
#[rpc]
pub trait Counter {
    fn add(&self, n: u32) -> Result<u32, String>;
    async fn add_later(&self, n: u32) -> Result<u32, String>;
    fn take(&self) -> Result<u32, String>;
    fn set(&self, n: u32);
    fn get(&self) -> u32;
    fn checked_get(&self) -> Result<u32, !>;
}

#[derive(Default)]
struct MemCounter {
    value: AtomicU32,
}

impl Counter for MemCounter {
    fn add(&self, n: u32) -> Result<u32, String> {
        self.value
            .try_update(SeqCst, SeqCst, |v| v.checked_add(n))
            .map(|old| old + n)
            .map_err(|_| "overflow".into())
    }

    async fn add_later(&self, n: u32) -> Result<u32, String> {
        tokio::task::yield_now().await;
        self.add(n)
    }

    fn take(&self) -> Result<u32, String> {
        match self.value.swap(0, SeqCst) {
            0 => Err("empty".into()),
            v => Ok(v),
        }
    }

    fn set(&self, n: u32) {
        self.value.store(n, SeqCst);
    }

    fn get(&self) -> u32 {
        self.value.load(SeqCst)
    }

    fn checked_get(&self) -> Result<u32, !> {
        Ok(self.get())
    }
}

#[derive(Debug, Clone, DefaultGenerator)]
enum Op {
    Add(u32),
    AddLater(u32),
    Take,
    Set(u32),
    Get,
    CheckedGet,
}

fn assert_result(got: Result<u32, CallError<String>>, want: Result<u32, &str>) {
    match (got, want) {
        (Ok(got), Ok(want)) => assert_eq!(got, want),
        (Err(CallError::Service(got)), Err(want)) => assert_eq!(got, want),
        (got, want) => panic!("got {got:?}, want {want:?}"),
    }
}

/// Runs `ops` through `client` and checks each reply against a plain `u32`.
async fn run<T: Transport<Format = Postcard>>(client: CounterClient<T>, ops: Vec<Op>) {
    let mut value = 0u32;
    for op in ops {
        match op {
            Op::Add(n) | Op::AddLater(n) => {
                let want = value.checked_add(n).ok_or("overflow");
                value = want.unwrap_or(value);
                let got = match op {
                    Op::Add(_) => client.add(n).await,
                    _ => client.add_later(n).await,
                };
                assert_result(got, want);
            }
            Op::Take => {
                let want = if value == 0 { Err("empty") } else { Ok(value) };
                value = 0;
                assert_result(client.take().await, want);
            }
            Op::Set(n) => {
                client.set(n).await.unwrap();
                value = n;
            }
            Op::Get => assert_eq!(client.get().await.unwrap(), value),
            Op::CheckedGet => assert_eq!(client.checked_get().await.unwrap(), value),
        }
    }
}

#[tokio::test]
#[hegel::test]
async fn calls_in_memory_match_model(tc: TestCase) {
    let ops = tc.draw(gs::vecs(gs::default::<Op>()).max_size(32));
    let transport = InMemoryTransport::<Postcard>::builder()
        .register(CounterDispatcher::new(MemCounter::default()))
        .build();
    run(CounterClient::new(transport), ops).await;
}

#[tokio::test]
#[hegel::test]
async fn calls_over_tcp_match_model(tc: TestCase) {
    let ops = tc.draw(gs::vecs(gs::default::<Op>()).max_size(32));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = Server::<Postcard>::new().register(CounterDispatcher::new(MemCounter::default()));
    let server = tokio::spawn(server.serve_listener(listener));

    let transport = TcpTransport::<Postcard>::connect(addr).await.unwrap();
    run(CounterClient::new(transport), ops).await;
    server.abort();
}
