//! The kitchen-sink service the suite calls, its handler, and the services a
//! confused client calls instead.

use std::convert::Infallible;
use tokio::sync::watch;

/// One method of every shape `#[rpc]` accepts: `Result<T, E>`,
/// `Result<T, !>`, `Result<T, Infallible>`, plain `T`, `()`, and no
/// argument, each sync or async.
#[lateen::rpc]
pub trait KitchenSink {
    /// Halves an even number, and refuses an odd one.
    fn halve(&self, n: u32) -> Result<u32, String>;
    /// Upper-cases text of an even length, and refuses an odd length with
    /// the length.
    async fn shout(&self, text: String) -> Result<String, u32>;
    fn negate(&self, n: i64) -> Result<i64, !>;
    async fn reverse(&self, bytes: Vec<u8>) -> Result<Vec<u8>, Infallible>;
    fn sum(&self, pair: (u16, u16)) -> u32;
    async fn note(&self, n: u32);
    fn ping(&self);
    /// How many requests the handler has run before this one.
    async fn count(&self) -> u64;
    /// `len` bytes of text, to find a transport's limit on replies.
    fn blob(&self, len: u32) -> String;
    /// Panics.
    fn boom(&self, n: u32) -> u32;
}

/// What each method answers, shared by the handler and the model.
pub mod answers {
    pub fn halve(n: u32) -> Result<u32, String> {
        if n.is_multiple_of(2) {
            Ok(n / 2)
        } else {
            Err(format!("{n} is odd"))
        }
    }

    pub fn shout(text: &str) -> Result<String, u32> {
        if text.len().is_multiple_of(2) {
            Ok(text.to_uppercase())
        } else {
            Err(text.len() as u32)
        }
    }

    pub fn negate(n: i64) -> i64 {
        n.wrapping_neg()
    }

    pub fn reverse(mut bytes: Vec<u8>) -> Vec<u8> {
        bytes.reverse();
        bytes
    }

    pub fn sum((a, b): (u16, u16)) -> u32 {
        u32::from(a) + u32::from(b)
    }

    pub fn blob(len: u32) -> String {
        "x".repeat(len as usize)
    }
}

/// A request the handler ran: its method and its argument's `Debug`.
pub type Entry = (&'static str, String);

/// Handles `KitchenSink`, recording every request it runs before answering.
pub struct Sink {
    log: watch::Sender<Vec<Entry>>,
}

impl Sink {
    /// The handler, and the log it records to.
    pub fn new() -> (Self, watch::Receiver<Vec<Entry>>) {
        let (log, seen) = watch::channel(Vec::new());
        (Self { log }, seen)
    }

    /// Records a request, returning how many came before it.
    fn record(&self, method: &'static str, arg: String) -> u64 {
        let mut before = 0;
        self.log.send_modify(|log| {
            before = log.len() as u64;
            log.push((method, arg));
        });
        before
    }
}

impl KitchenSink for Sink {
    fn halve(&self, n: u32) -> Result<u32, String> {
        self.record("halve", format!("{n:?}"));
        answers::halve(n)
    }

    async fn shout(&self, text: String) -> Result<String, u32> {
        self.record("shout", format!("{text:?}"));
        tokio::task::yield_now().await;
        answers::shout(&text)
    }

    fn negate(&self, n: i64) -> Result<i64, !> {
        self.record("negate", format!("{n:?}"));
        Ok(answers::negate(n))
    }

    async fn reverse(&self, bytes: Vec<u8>) -> Result<Vec<u8>, Infallible> {
        self.record("reverse", format!("{bytes:?}"));
        tokio::task::yield_now().await;
        Ok(answers::reverse(bytes))
    }

    fn sum(&self, pair: (u16, u16)) -> u32 {
        self.record("sum", format!("{pair:?}"));
        answers::sum(pair)
    }

    async fn note(&self, n: u32) {
        self.record("note", format!("{n:?}"));
        tokio::task::yield_now().await;
    }

    fn ping(&self) {
        self.record("ping", String::new());
    }

    async fn count(&self) -> u64 {
        let before = self.record("count", String::new());
        tokio::task::yield_now().await;
        before
    }

    fn blob(&self, len: u32) -> String {
        self.record("blob", format!("{len:?}"));
        answers::blob(len)
    }

    fn boom(&self, n: u32) -> u32 {
        self.record("boom", format!("{n:?}"));
        panic!("boom {n}");
    }
}

/// `KitchenSink` as a client built from another version of the trait sees
/// it: the same service, with some methods' types changed and one more
/// method at the end.
pub mod skew {
    #[lateen::rpc]
    pub trait KitchenSink {
        /// `halve`, as if it could not fail.
        fn halve(&self, n: u32) -> u32;
        /// `shout`, sending bytes where the server reads text.
        async fn shout(&self, bytes: Vec<u8>) -> Result<String, u32>;
        /// `negate`, reading its reply as a pair.
        fn negate(&self, n: i64) -> (i64, i64);
        fn reverse(&self, bytes: Vec<u8>) -> Vec<u8>;
        fn sum(&self, pair: (u16, u16)) -> u32;
        fn note(&self, n: u32);
        fn ping(&self);
        fn count(&self) -> u64;
        fn blob(&self, len: u32) -> String;
        fn boom(&self, n: u32) -> u32;
        /// A method the server's version doesn't have.
        fn added(&self, n: u32) -> u32;
    }
}

/// A service no transport in the suite serves.
#[lateen::rpc]
pub trait Elsewhere {
    fn ping(&self) -> u32;
}
