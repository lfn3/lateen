// Shared setup for the doc examples in src/lib.rs and src/guide. Those
// examples pull this file in through a hidden `include!` line, so the docs can
// show each step on its own while every example still compiles and runs.
//
// The key-value store itself is docs/kv.rs, a symlink to the kv-store example's
// kv.rs, so the docs and that example cannot drift apart. Only helpers the doc
// examples need live here.

include!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/docs/kv.rs"
));

/// An in-memory transport serving a fresh `MemoryKv`, for examples that need
/// to run a client without a network.
pub fn in_memory_transport() -> lateen::InMemoryTransport<lateen::Postcard> {
    lateen::InMemoryTransport::<lateen::Postcard>::builder()
        .register(KvStoreDispatcher::new(MemoryKv::default()))
        .build()
}

pub fn in_memory_client() -> KvStoreClient<lateen::InMemoryTransport<lateen::Postcard>> {
    KvStoreClient::new(in_memory_transport())
}

/// A TCP transport connected to a server for a fresh `MemoryKv`, listening on
/// a free local port.
pub async fn tcp_transport() -> lateen::TcpTransport<lateen::Postcard> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = lateen::Server::<lateen::Postcard>::new().register(KvStoreDispatcher::new(MemoryKv::default()));
    tokio::spawn(server.serve_listener(listener));
    lateen::TcpTransport::<lateen::Postcard>::connect(addr).await.unwrap()
}
