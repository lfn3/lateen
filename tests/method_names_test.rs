//! The dispatcher must call the handler's own method, even when another
//! method of the same name is visible where `#[rpc]` expands: one that `Arc`
//! has itself, or one from a trait in scope that covers `Arc<H>`.

use lateen::{InMemoryTransport, Postcard, rpc};

/// A helper trait with a blanket impl, so it also covers the dispatcher's
/// `Arc<H>`. Its methods have the same names and types as `Named`'s.
pub trait Helper {
    fn describe(&self) -> Result<String, String> {
        Ok("helper".into())
    }

    fn describe_later(&self) -> impl Future<Output = Result<String, String>> + Send {
        async { Ok("helper".into()) }
    }
}

impl<T> Helper for T {}

#[rpc]
pub trait Named {
    /// Sync, colliding with `Helper::describe`.
    fn describe(&self) -> Result<String, String>;
    /// Async, colliding with `Helper::describe_later`.
    async fn describe_later(&self) -> Result<String, String>;
    /// Colliding with `Clone::clone` on `Arc`.
    fn clone(&self) -> Result<String, String>;
}

struct Handler;

impl Named for Handler {
    fn describe(&self) -> Result<String, String> {
        Ok("handler".into())
    }

    async fn describe_later(&self) -> Result<String, String> {
        Ok("handler".into())
    }

    fn clone(&self) -> Result<String, String> {
        Ok("handler".into())
    }
}

#[tokio::test]
async fn dispatch_calls_the_handlers_own_methods() {
    let transport = InMemoryTransport::<Postcard>::builder()
        .register(NamedDispatcher::new(Handler))
        .build();
    let client = NamedClient::new(transport);

    assert_eq!(client.describe().await.unwrap(), "handler");
    assert_eq!(client.describe_later().await.unwrap(), "handler");
    assert_eq!(client.clone().await.unwrap(), "handler");
}
