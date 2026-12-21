//! Replies read in place: a client's `in_place` lends a result that borrows
//! from the reply it arrived in, held by a `Received`.

use lateen::{
    CallError, Calls, EncodedReply, Flat, Flush, Format, Holds, InMemoryTransport, Transport,
    TransportError,
    flat::{Input, Scratch},
    rpc,
};
use std::{
    ops::Range,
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
}

/// Every way of writing a borrowed reply: a type with a lifetime, borrowed
/// from the handler; a lifetime the method declares, borrowed from the
/// request; and a borrowed `Ok` beside an owned error.
#[rpc]
pub trait Book {
    async fn order(&self, id: u64) -> Order<'_>;
    fn echo<'t>(&self, text: &'t str) -> &'t str;
    async fn find(&self, id: u64) -> Result<Order<'_>, String>;
    async fn count(&self) -> u64;
}

struct Shelf {
    customer: String,
    ticks: Vec<Tick>,
    lines: Vec<Line<'static>>,
}

impl Shelf {
    fn new() -> Self {
        Self {
            customer: "alice".into(),
            ticks: vec![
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
            ],
            lines: vec![
                Line {
                    sku: "apple",
                    notes: Some("ripe"),
                },
                Line {
                    sku: "pear",
                    notes: None,
                },
            ],
        }
    }

    fn order(&self, id: u64) -> Order<'_> {
        Order {
            id,
            customer: &self.customer,
            ticks: &self.ticks,
            lines: &self.lines,
        }
    }
}

impl Book for Shelf {
    async fn order(&self, id: u64) -> Order<'_> {
        // The reply borrows the handler across an await.
        let order = Shelf::order(self, id);
        tokio::task::yield_now().await;
        order
    }

    fn echo<'t>(&self, text: &'t str) -> &'t str {
        text
    }

    async fn find(&self, id: u64) -> Result<Order<'_>, String> {
        match id {
            9 => Ok(Shelf::order(self, id)),
            _ => Err(format!("no order #{id}")),
        }
    }

    async fn count(&self) -> u64 {
        1
    }
}

/// Wraps a transport, holding each reply's body in a [`Probed`]: a stand-in
/// for a buffer a transport lends, which records where it is.
#[derive(Clone)]
struct Probe<T> {
    inner: T,
    /// Whether to move each body one byte off its alignment.
    shift: bool,
    /// The bytes the last reply was read from.
    seen: Arc<Mutex<Range<usize>>>,
}

impl<T> Probe<T> {
    fn new(inner: T) -> Self {
        Self {
            inner,
            shift: false,
            seen: Arc::default(),
        }
    }

    fn shifted(inner: T) -> Self {
        Self {
            shift: true,
            ..Self::new(inner)
        }
    }

    fn seen(&self) -> Range<usize> {
        self.seen.lock().unwrap().clone()
    }

    fn probe(&self, body: Vec<u8>) -> Probed {
        let (bytes, offset) = match self.shift {
            // Not copied: the body is read where the transport put it.
            false => (body, 0),
            true => ([&[0][..], &body].concat(), 1),
        };
        Probed {
            bytes,
            offset,
            seen: Arc::clone(&self.seen),
        }
    }
}

/// A reply's body, possibly one byte past where it started.
struct Probed {
    bytes: Vec<u8>,
    offset: usize,
    seen: Arc<Mutex<Range<usize>>>,
}

impl Probed {
    fn lend(&mut self) -> &[u8] {
        let bytes = &self.bytes[self.offset..];
        let range = bytes.as_ptr_range();
        *self.seen.lock().unwrap() = range.start.addr()..range.end.addr();
        bytes
    }
}

impl Holds<Flat> for Probed {
    fn incoming<'a>(&'a mut self, scratch: &'a Scratch) -> Input<'a> {
        Input::new(self.lend(), scratch)
    }
}

#[cfg(feature = "serde")]
impl Holds<lateen::Postcard> for Probed {
    fn incoming<'a>(&'a mut self, (): &'a ()) -> &'a [u8] {
        self.lend()
    }
}

/// What a `Probe` does to each reply: a body is held as a `Probed`, and a
/// tell's `()` passes through. One impl of `Transport<R>` then covers both.
trait Reprobe {
    type Out;

    fn reprobe<T>(self, probe: &Probe<T>) -> Self::Out;
}

impl<F: Format> Reprobe for EncodedReply<F, Vec<u8>>
where
    Probed: Holds<F>,
{
    type Out = EncodedReply<F, Probed>;

    fn reprobe<T>(self, probe: &Probe<T>) -> Self::Out {
        let (method, reply) = self.into_parts();
        let reply = match reply {
            Ok(body) => Ok(probe.probe(body)),
            Err(body) => Err(probe.probe(body)),
        };
        EncodedReply::new(method, reply)
    }
}

impl Reprobe for () {
    type Out = ();

    fn reprobe<T>(self, _: &Probe<T>) {}
}

impl<T, R> Transport<R> for Probe<T>
where
    T: Transport<R, Response: Reprobe>,
    R: Send,
{
    type Response = <T::Response as Reprobe>::Out;
    type Error = T::Error;

    async fn call(&self, req: R) -> Result<Self::Response, T::Error> {
        Ok(self.inner.call(req).await?.reprobe(self))
    }
}

impl<T: Flush> Flush for Probe<T> {
    async fn flush(&self) -> Result<(), TransportError> {
        self.inner.flush().await
    }
}

fn inside(range: &Range<usize>, ptr: *const u8) -> bool {
    range.contains(&ptr.addr())
}

fn check_order(order: &Order<'_>, id: u64) {
    assert_eq!(order.id, id);
    assert_eq!(order.customer, "alice");
    assert_eq!(
        order.ticks.iter().map(|t| t.price).collect::<Vec<_>>(),
        [3, 4]
    );
    let skus: Vec<_> = order.lines.iter().map(|l| (l.sku, l.notes)).collect();
    assert_eq!(skus, [("apple", Some("ripe")), ("pear", None)]);
}

/// Calls every method in place over `transport`, checking that each
/// borrowed result points into the reply's body.
async fn exercise<T>(transport: Probe<T>)
where
    Probe<T>: for<'a> Calls<BookRequest<'a>>,
{
    let client = BookClient::new(transport.clone());

    let order = client.order(9).in_place().await.unwrap();
    // The guard, and the result it lends, are held across an await.
    tokio::task::yield_now().await;
    check_order(order.get(), 9);
    let body = transport.seen();
    let order_ref = order.get();
    assert!(inside(&body, order_ref.customer.as_ptr()));
    assert!(inside(&body, order_ref.ticks.as_ptr().cast()));
    // Lists of variable-size items are built in scratch; their strings
    // still point into the body.
    assert!(!inside(&body, order_ref.lines.as_ptr().cast()));
    assert!(inside(&body, order_ref.lines[0].sku.as_ptr()));

    // A reply borrowed from the request on the server is read from the
    // reply's body on the client, not from the caller's string.
    let word = String::from("hey");
    let echoed = client.echo(&word).in_place().await.unwrap();
    assert_eq!(*echoed.get(), "hey");
    assert!(inside(&transport.seen(), echoed.get().as_ptr()));

    let found = client.find(9).in_place().await.unwrap();
    check_order(found.get(), 9);
    assert!(matches!(
        client.find(404).in_place().await,
        Err(CallError::Service(e)) if e == "no order #404"
    ));

    // Owned results can be awaited as before, or read in place.
    assert_eq!(client.count().await.unwrap(), 1);
    assert_eq!(*client.count().in_place().await.unwrap().get(), 1);

    // A guard can move to another task.
    let order = client.order(10).in_place().await.unwrap();
    let id = tokio::spawn(async move {
        tokio::task::yield_now().await;
        order.get().id
    })
    .await
    .unwrap();
    assert_eq!(id, 10);
}

fn in_memory() -> InMemoryTransport<Flat> {
    InMemoryTransport::<Flat>::builder()
        .register(BookDispatcher::new(Shelf::new()))
        .build()
}

#[tokio::test]
async fn borrowed_replies_in_memory() {
    exercise(Probe::new(in_memory())).await;
}

#[cfg(feature = "tcp")]
#[tokio::test]
async fn borrowed_replies_over_tcp() {
    let server = lateen::Server::<Flat>::new().register(BookDispatcher::new(Shelf::new()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { server.serve_listener(listener).await.unwrap() });
    let transport = lateen::TcpTransport::<Flat>::connect(addr).await.unwrap();
    exercise(Probe::new(transport)).await;
}

/// A body that doesn't start aligned is copied into scratch memory that
/// does, so the result is still read, but not from the body.
#[tokio::test]
async fn a_misaligned_reply_is_realigned_into_scratch() {
    let transport = Probe::shifted(in_memory());
    let client = BookClient::new(transport.clone());
    let order = client.order(9).in_place().await.unwrap();
    check_order(order.get(), 9);
    let body = transport.seen();
    assert!(!inside(&body, order.get().customer.as_ptr()));
    assert!(!inside(&body, order.get().ticks.as_ptr().cast()));
}

/// The owned path still copies the reply out.
#[tokio::test]
async fn owned_replies_are_awaited() {
    let client = BookClient::new(in_memory());
    assert_eq!(client.count().await.unwrap(), 1);
}

/// A trait whose methods a `macro_rules!` caller passes in as tokens, which
/// carry the caller's hygiene rather than the macro's.
mod wrapped {
    use lateen::{Flat, InMemoryTransport, rpc};

    macro_rules! service {
        ($name:ident { $($items:tt)* }) => {
            #[rpc]
            pub trait $name { $($items)* }
        };
    }

    service!(Labels {
        async fn label(&self) -> &str;
        async fn count(&self) -> u64;
        fn ping(&self);
    });

    struct Shelf(String);

    impl Labels for Shelf {
        async fn label(&self) -> &str {
            &self.0
        }

        async fn count(&self) -> u64 {
            2
        }

        fn ping(&self) {}
    }

    #[tokio::test]
    async fn a_service_from_a_macro_expands() {
        let transport = InMemoryTransport::<Flat>::builder()
            .register(LabelsDispatcher::new(Shelf("fig".into())))
            .build();
        let client = LabelsClient::new(transport);
        assert_eq!(*client.label().in_place().await.unwrap().get(), "fig");
        assert_eq!(client.count().await.unwrap(), 2);
        client.ping().await.unwrap();
    }
}

/// Postcard reads fields serde borrows, such as `&str`, in place too.
#[cfg(feature = "serde")]
mod postcard {
    use super::{Probe, inside};
    use lateen::{InMemoryTransport, Postcard, rpc};
    use serde::{Deserialize, Serialize};

    #[derive(Serialize, Deserialize, Debug)]
    pub struct Profile<'a> {
        pub name: &'a str,
        pub visits: u32,
    }

    #[rpc]
    pub trait Profiles {
        async fn profile(&self) -> Profile<'_>;
        async fn name(&self) -> &str;
    }

    struct Ferris(String);

    impl Profiles for Ferris {
        async fn profile(&self) -> Profile<'_> {
            Profile {
                name: &self.0,
                visits: 3,
            }
        }

        async fn name(&self) -> &str {
            &self.0
        }
    }

    #[tokio::test]
    async fn serde_borrows_replies_in_place() {
        let transport = Probe::new(
            InMemoryTransport::<Postcard>::builder()
                .register(ProfilesDispatcher::new(Ferris("ferris".into())))
                .build(),
        );
        let client = ProfilesClient::new(transport.clone());

        let name = client.name().in_place().await.unwrap();
        assert_eq!(*name.get(), "ferris");
        assert!(inside(&transport.seen(), name.get().as_ptr()));

        let profile = client.profile().in_place().await.unwrap();
        tokio::task::yield_now().await;
        assert_eq!((profile.get().name, profile.get().visits), ("ferris", 3));
        assert!(inside(&transport.seen(), profile.get().name.as_ptr()));
    }
}

/// `Direct` moves values, so a result read in place is the moved value,
/// which the guard holds.
mod direct {
    use lateen::{DirectTransport, rpc};

    #[rpc]
    pub trait Names {
        async fn name(&self) -> String;
        async fn fail(&self) -> Result<u32, String>;
    }

    struct Ferris;

    impl Names for Ferris {
        async fn name(&self) -> String {
            "ferris".into()
        }

        async fn fail(&self) -> Result<u32, String> {
            Err("no".into())
        }
    }

    #[tokio::test]
    async fn owned_replies_read_in_place_over_direct() {
        let (transport, driver) = DirectTransport::builder()
            .register(NamesDispatcher::new(Ferris))
            .build();
        tokio::spawn(driver);
        let client = NamesClient::new(transport);
        let name = client.name().in_place().await.unwrap();
        assert_eq!(name.get(), "ferris");
        assert!(matches!(
            client.fail().in_place().await,
            Err(lateen::CallError::Service(e)) if e == "no"
        ));
        assert_eq!(client.name().await.unwrap(), "ferris");
    }
}
