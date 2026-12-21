//! Services whose arguments borrow from the frame they arrive in, read in
//! place with the `Flat` format.

use lateen::{
    BoxFuture, CallError, Flat, InMemoryTransport, Reply, ServiceDispatcher, Transport, rpc,
};
use std::{
    borrow::Cow,
    sync::{Arc, Mutex},
};
use zerocopy::{Immutable, IntoBytes, KnownLayout, TryFromBytes};

#[derive(TryFromBytes, IntoBytes, Immutable, KnownLayout, lateen::Fixed, Clone, Copy, Debug)]
#[repr(C)]
pub struct Tick {
    pub instrument: u32,
    pub qty: u32,
    pub price: i64,
}

#[derive(lateen::Flat, Debug)]
pub struct Line<'a> {
    pub sku: &'a str,
    pub notes: Option<&'a str>,
}

#[derive(lateen::Flat, Debug)]
pub struct Order<'a> {
    pub id: u64,
    pub customer: &'a str,
    pub ticks: &'a [Tick],
    pub lines: &'a [Line<'a>],
    pub tags: Cow<'a, [u16]>,
}

/// Every way of writing a borrowed argument: a type with a lifetime, a
/// reference without one, and a lifetime the method declares.
#[rpc]
pub trait Desk {
    async fn place(&self, order: Order<'_>) -> Result<String, String>;
    async fn note(&self, text: &str);
    // Named, rather than elided, to test a lifetime the method declares.
    #[allow(clippy::needless_lifetimes)]
    fn shout<'a>(&self, word: &'a str) -> String;
    async fn value(&self, ticks: &[Tick]) -> i64;
    async fn notes(&self) -> Vec<String>;
}

#[derive(Default)]
struct Clerk {
    notes: Mutex<Vec<String>>,
}

impl Desk for Clerk {
    async fn place(&self, order: Order<'_>) -> Result<String, String> {
        // The order stays borrowed across an await.
        tokio::task::yield_now().await;
        if order.customer == "mallory" {
            return Err(format!("{} is banned", order.customer));
        }
        let skus: Vec<String> = order
            .lines
            .iter()
            .map(|line| match line.notes {
                Some(notes) => format!("{} ({notes})", line.sku),
                None => line.sku.to_string(),
            })
            .collect();
        let tags = match order.tags {
            Cow::Borrowed(tags) => format!("borrowed {tags:?}"),
            Cow::Owned(tags) => format!("owned {tags:?}"),
        };
        Ok(format!(
            "#{} for {}: {} ticks, {}, tags {tags}",
            order.id,
            order.customer,
            order.ticks.len(),
            skus.join(", "),
        ))
    }

    async fn note(&self, text: &str) {
        tokio::task::yield_now().await;
        self.notes.lock().unwrap().push(text.to_string());
    }

    #[allow(clippy::needless_lifetimes)]
    fn shout<'a>(&self, word: &'a str) -> String {
        word.to_uppercase()
    }

    async fn value(&self, ticks: &[Tick]) -> i64 {
        tokio::task::yield_now().await;
        ticks.iter().map(|t| t.price * i64::from(t.qty)).sum()
    }

    async fn notes(&self) -> Vec<String> {
        self.notes.lock().unwrap().clone()
    }
}

const TICKS: [Tick; 2] = [
    Tick {
        instrument: 1,
        qty: 2,
        price: 3,
    },
    Tick {
        instrument: 1,
        qty: 1,
        price: 4,
    },
];

async fn exercise_desk<T: Transport<Format = Flat>>(client: DeskClient<T>) {
    // Built here, so the arguments borrow from this function.
    let customer = String::from("alice");
    let lines = [
        Line {
            sku: "apple",
            notes: Some("ripe"),
        },
        Line {
            sku: "pear",
            notes: None,
        },
    ];
    let order = Order {
        id: 9,
        customer: &customer,
        ticks: &TICKS,
        lines: &lines,
        tags: Cow::Borrowed(&[1, 2]),
    };
    assert_eq!(
        client.place(order).await.unwrap(),
        "#9 for alice: 2 ticks, apple (ripe), pear, tags borrowed [1, 2]"
    );

    let mallory = String::from("mallory");
    let banned = Order {
        id: 10,
        customer: &mallory,
        ticks: &[],
        lines: &[],
        tags: Cow::Owned(vec![3]),
    };
    assert!(matches!(
        client.place(banned).await,
        Err(CallError::Service(e)) if e == "mallory is banned"
    ));

    let word = String::from("hey");
    assert_eq!(client.shout(&word).await.unwrap(), "HEY");
    assert_eq!(client.value(&TICKS).await.unwrap(), 10);

    let text = String::from("first");
    client.note(&text).fire_and_forget().await.unwrap();
    client.note("second").await.unwrap();
    // A server runs the two concurrently, so the first may still be running.
    let mut notes = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let notes = client.notes().await.unwrap();
            if notes.len() == 2 {
                break notes;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the fire-and-forget note never ran");
    notes.sort();
    assert_eq!(notes, ["first", "second"]);
}

#[tokio::test]
async fn borrowed_arguments_in_memory() {
    let transport = InMemoryTransport::<Flat>::builder()
        .register(DeskDispatcher::new(Clerk::default()))
        .build();
    exercise_desk(DeskClient::new(transport)).await;
}

#[cfg(feature = "tcp")]
#[tokio::test]
async fn borrowed_arguments_over_tcp() {
    let server = lateen::Server::<Flat>::new().register(DeskDispatcher::new(Clerk::default()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { server.serve_listener(listener).await.unwrap() });
    let transport = lateen::TcpTransport::<Flat>::connect(addr).await.unwrap();
    exercise_desk(DeskClient::new(transport)).await;
}

/// A dispatcher written by hand, for the generated `Desk` requests, that
/// holds each borrowed request across its admission and its reply.
#[derive(Default)]
struct Journal {
    admitted: Arc<Mutex<Vec<String>>>,
}

impl ServiceDispatcher for Journal {
    type Request<'a> = DeskRequest<'a>;

    fn dispatch<'a>(&'a self, req: DeskRequest<'a>) -> BoxFuture<'a, Reply<'a, DeskRequest<'a>>> {
        // Admitting yields the future that runs the request.
        #[allow(clippy::async_yields_async)]
        Box::pin(async move {
            tokio::task::yield_now().await;
            if let DeskRequest::Note(text, _) = &req {
                self.admitted.lock().unwrap().push(text.to_string());
            }
            let reply: Reply<'a, DeskRequest<'a>> = Box::pin(async move {
                tokio::task::yield_now().await;
                match req {
                    DeskRequest::Shout(word, reply) => reply.send(Ok(format!("{word}!"))),
                    DeskRequest::Note(_, reply) => reply.send(Ok(())),
                    DeskRequest::Place(_, reply) => reply.send(Err("closed".into())),
                    DeskRequest::Value(_, reply) => reply.send(Ok(0)),
                    DeskRequest::Notes(reply) => reply.send(Ok(Vec::new())),
                }
            });
            reply
        })
    }
}

#[tokio::test]
async fn hand_written_dispatchers_borrow_requests_too() {
    let journal = Journal::default();
    let admitted = Arc::clone(&journal.admitted);
    let transport = InMemoryTransport::<Flat>::builder()
        .register(journal)
        .build();
    let client = DeskClient::new(transport);

    let word = String::from("hi");
    assert_eq!(client.shout(&word).await.unwrap(), "hi!");
    client.note("kept").await.unwrap();
    assert_eq!(*admitted.lock().unwrap(), ["kept"]);
}

/// Postcard reads fields serde borrows, such as `&str`, in place too.
#[cfg(feature = "serde")]
mod postcard {
    use lateen::{InMemoryTransport, Postcard, rpc};
    use serde::{Deserialize, Serialize};

    #[derive(Serialize, Deserialize)]
    pub struct Greeting<'a> {
        pub name: &'a str,
        pub times: u8,
    }

    #[rpc]
    pub trait Greeter {
        async fn greet(&self, greeting: Greeting<'_>) -> String;
    }

    struct Polite;

    impl Greeter for Polite {
        async fn greet(&self, greeting: Greeting<'_>) -> String {
            tokio::task::yield_now().await;
            vec![format!("hello, {}", greeting.name); usize::from(greeting.times)].join("; ")
        }
    }

    #[tokio::test]
    async fn serde_borrows_in_place() {
        let transport = InMemoryTransport::<Postcard>::builder()
            .register(GreeterDispatcher::new(Polite))
            .build();
        let name = String::from("ferris");
        let reply = GreeterClient::new(transport)
            .greet(Greeting {
                name: &name,
                times: 2,
            })
            .await
            .unwrap();
        assert_eq!(reply, "hello, ferris; hello, ferris");
    }
}
