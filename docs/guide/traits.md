# Rules for `#[rpc]` traits

<!-- Generated from the module docs in src/guide/traits.rs by tests/readme.rs: edit them there. -->
<!-- generated from src/guide/traits.rs: start -->

What a trait marked `#[rpc]` may contain, and which changes to it break clients.

- Every method takes `&self` and at most one more argument. To send several
  values, wrap them in a struct or a tuple.
- Every method returns `Result<T, E>` if it can fail, or anything else if it
  cannot: `T`, `()`, nothing, `Result<T, !>` or `Result<T, Infallible>`.
  `#[rpc]` reads the return type as written, so spell out both arguments of
  `Result` (an alias such as `io::Result<T>` is rejected) and write the error
  as `!` or `Infallible` for a method that cannot fail.
- A method can be `async fn` or a plain `fn`. A plain `fn` suits handlers
  that never wait: the server calls it directly, on the task handling the
  request, so it should not block. The client method returns a `Call`
  either way.
- The argument, `T` and `E` must all be carried by the transport's format:
  for `Postcard`, implement `Serialize` and `Deserialize`. Those of an
  `#[rpc(local)]` service can be any `Send + 'static` type.
- The argument may borrow, as `Order<'_>`, `&str` or `Order<'a>` with `'a`
  declared on the method do. Write a borrowed type's lifetime, even as
  `'_`: `#[rpc]` can't see one left out. `T` may borrow the same way, and
  is then read with `in_place` rather than awaited. `E` is owned, and so is
  every argument and result of an `#[rpc(local)]` service.
- The code `#[rpc]` generates uses the never type `!`, so it needs Rust 1.100
  or later.
- Implementations must be `Send + Sync + 'static`, and their futures `Send`.
- The trait name is the service name on the wire, and renaming it is a
  breaking change. Methods are sent by their index, their position in the
  trait, not their name: renaming one is safe, as is adding one at the end,
  but reordering methods or inserting one before others breaks clients built
  against the old order.
- Each method's variant is its name in UpperCamelCase, so `#[rpc]` rejects
  two methods that would share one, such as `get_all` and `getAll`.

<!-- generated from src/guide/traits.rs: end -->
