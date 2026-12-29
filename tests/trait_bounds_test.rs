//! The handler trait keeps the supertraits and `where` clause written on an
//! `#[rpc]` trait, so a handler method can rely on them.

use lateen::{InMemoryTransport, Postcard, rpc};
use std::fmt::Debug;

/// Named so that the supertrait and the `where` clause are both needed by
/// the default method.
pub trait Named {
    fn name(&self) -> String;
}

#[rpc]
pub trait Greeter: Named + Clone
where
    Self: Debug,
{
    /// Uses `Named`, `Clone` and `Debug`, which only the kept bounds provide.
    fn greet(&self, greeting: String) -> String {
        let copy = self.clone();
        format!("{greeting}, {} ({copy:?})", copy.name())
    }
}

#[derive(Clone, Debug)]
struct Ferris;

impl Named for Ferris {
    fn name(&self) -> String {
        "ferris".into()
    }
}

impl Greeter for Ferris {}

#[tokio::test]
async fn handler_methods_use_the_traits_bounds() {
    let transport = InMemoryTransport::<Postcard>::builder()
        .register(GreeterDispatcher::new(Ferris))
        .build();
    let reply = GreeterClient::new(transport)
        .greet("hello".into())
        .await
        .unwrap();
    assert_eq!(reply, "hello, ferris (Ferris)");
}
