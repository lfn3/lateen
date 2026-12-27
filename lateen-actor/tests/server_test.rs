//! A portable service's actor served by the TCP `Server` through its
//! mailbox, unchanged, beside callers in the same process.

use lateen::{
    CallError, InFlight, Owned, Postcard, Server, Shutdown, TcpTransport, TransportError,
};
use lateen_actor::{Actor, Context, Handled, MailboxConfig};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, future::IntoFuture, time::Duration};

async fn within<F: IntoFuture>(f: F) -> F::Output {
    match tokio::time::timeout(Duration::from_secs(5), f).await {
        Ok(output) => output,
        Err(_) => panic!("timed out"),
    }
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub struct NotFound(pub String);

/// A portable service: its messages carry Postcard, so it goes over TCP.
#[lateen::rpc]
pub trait Store {
    async fn put(&self, kv: (String, u32));
    async fn get(&self, key: String) -> Result<u32, NotFound>;
    async fn len(&self) -> usize;
}

#[derive(Default)]
struct Map(BTreeMap<String, u32>);

impl Actor<StoreRequest> for Map {
    type Reply = Owned<StoreResponse>;

    fn handle(
        &mut self,
        req: StoreRequest,
        cx: &mut Context<Self, StoreRequest>,
    ) -> Handled<Self::Reply> {
        match req {
            StoreRequest::Put((key, value)) => {
                self.0.insert(key, value);
                cx.reply(StoreResponse::Put(()))
            }
            StoreRequest::Get(key) => {
                let got = self.0.get(&key).copied().ok_or(NotFound(key));
                cx.reply(StoreResponse::Get(got))
            }
            StoreRequest::Len => cx.reply(StoreResponse::Len(self.0.len())),
        }
    }
}

#[tokio::test]
async fn a_mailbox_is_served_over_tcp() {
    let shutdown = Shutdown::new();
    let (store, driver) = MailboxConfig::default()
        .queue_len(4)
        .shutdown(shutdown.clone(), InFlight::Continue)
        .build(Map::default());
    let driver = tokio::spawn(driver);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = Server::<Postcard>::new()
        .register(store.mailbox())
        .shutdown(shutdown.clone(), InFlight::Continue);
    let serving = tokio::spawn(server.serve_listener(listener));

    let remote = StoreClient::new(TcpTransport::<Postcard>::connect(addr).await.unwrap());
    // Tells over TCP reach the actor in the order the connection sent them,
    // through a mailbox smaller than their number.
    for n in 0..20 {
        remote
            .put((format!("k{}", n % 10), n))
            .fire_and_forget()
            .await
            .unwrap();
    }
    assert_eq!(within(remote.get("k3".into())).await.unwrap(), 13);
    assert!(matches!(
        within(remote.get("nope".into())).await,
        Err(CallError::Service(NotFound(key))) if key == "nope"
    ));

    // The same actor, called in process through its reference.
    let local = StoreClient::new(store);
    local.put(("local".into(), 1)).await.unwrap();
    assert_eq!(within(remote.len()).await.unwrap(), 11);
    assert_eq!(within(local.get("k9".into())).await.unwrap(), 19);

    // One trigger stops the server and the actor.
    shutdown.trigger();
    within(serving).await.unwrap().unwrap();
    within(driver).await.unwrap();
    assert!(matches!(
        local.len().await,
        Err(CallError::Transport(TransportError::ShuttingDown))
    ));
}

// Ignored until a dispatcher can refuse a request (see "Open" in
// design/actors.md). Run it with `--ignored`; today it fails.
#[tokio::test]
#[ignore = "known gap: a call the server admits after the actor's mailbox closes panics"]
async fn a_call_waiting_for_room_at_the_trigger_runs_or_is_refused() {
    let shutdown = Shutdown::new();
    let (store, driver) = MailboxConfig::default()
        .queue_len(1)
        .shutdown(shutdown.clone(), InFlight::Continue)
        .build(Map::default());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = Server::<Postcard>::new()
        .register(store.mailbox())
        .shutdown(shutdown.clone(), InFlight::Continue);
    let serving = tokio::spawn(server.serve_listener(listener));
    drop(store);

    // The actor isn't running yet, so the first call fills its mailbox of
    // one and the second waits in the server for room.
    let remote = StoreClient::new(TcpTransport::<Postcard>::connect(addr).await.unwrap());
    let first = tokio::spawn({
        let remote = remote.clone();
        async move { remote.get("k".into()).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let second = tokio::spawn({
        let remote = remote.clone();
        async move { remote.len().await }
    });
    // Both were read before the trigger, so each must run or be refused.
    tokio::time::sleep(Duration::from_millis(100)).await;
    shutdown.trigger();
    let driver = tokio::spawn(driver);

    assert!(matches!(
        within(first).await.unwrap(),
        Err(CallError::Service(NotFound(_)))
    ));
    let second = within(second).await.unwrap();
    assert!(
        matches!(
            second,
            Ok(0) | Err(CallError::Transport(TransportError::ShuttingDown))
        ),
        "{second:?}"
    );
    within(serving).await.unwrap().unwrap();
    within(driver).await.unwrap();
}
