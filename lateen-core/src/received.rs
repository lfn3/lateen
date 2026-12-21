//! [`Received`]: a method's result read in place, with the reply it borrows.
//!
//! # Soundness
//!
//! A `Received` owns a reply, such as an [`EncodedReply`](crate::EncodedReply)
//! with its body and scratch memory, and the result read from it, whose type
//! may borrow it (`Order<'r>`). Rust has no type for a value that borrows
//! from its own owner, so the result is stored with its lifetime erased to
//! `'static`. That lie is safe because:
//!
//! 1. **What the result borrows outlives it.** The reply is moved into a heap
//!    allocation, the cart, before the result is read. The cart is freed only
//!    when the `Received` drops, after the result.
//! 2. **Moving the `Received` doesn't invalidate the result.** The cart is a
//!    raw pointer, not a `Box`: moving a `Box` asserts it is unique, which
//!    the result's borrows would contradict. Whatever the reply is, the result
//!    borrows memory inside the cart or memory the reply owns, and neither
//!    moves with the `Received`.
//! 3. **Nothing else touches the cart while the result lives.** It is read
//!    through `&mut` once, to read the result, and then only freed. A
//!    `Received` lends no `&` or `&mut` to the reply or the result.
//! 4. **No code sees the erased lifetime.** The result is read at a real,
//!    local lifetime, and erased after. [`ReadReply::read`] and
//!    [`Method::reply`] are safe to implement, and their signatures keep the
//!    result from borrowing anything but the reply: `Method` is `'static`,
//!    so its result can name no lifetime but the reply's. It is then reached only through
//!    [`Method::shorten`] and its own `Drop`, both generic over its lifetime:
//!    a `Drop` impl can't be specialised for `'static`. `shorten` is safe to
//!    implement, and any safe implementation is sound: one that returns its
//!    argument compiles only if the result type is covariant, so lending it
//!    for a shorter lifetime is plain subtyping, and one that returns a
//!    reference to some other value doesn't touch the cart.
//! 5. **A panic while reading leaves nothing behind.** The result doesn't
//!    exist until reading returns, and unwinding frees the cart.
//!
//! The Miri tests below exercise the moves, drops and panics, under both the
//! stacked and the tree borrows models.

#![allow(unsafe_code)]

use crate::{
    CallError,
    reply::{Method, ReadReply},
};
use std::{fmt, marker::PhantomData, mem::ManuallyDrop, ptr::NonNull};

/// A method's result read in place: borrowed from the reply it arrived in,
/// which this holds until it drops.
///
/// [`Call::in_place`](crate::Call::in_place) returns one.
/// [`get`](Self::get) lends the result for as long as this is borrowed.
/// Hold it across `.await` as any other value: the result is read once, when
/// the reply arrives.
///
/// ```rust,ignore
/// let order = client.order(9).in_place().await?;
/// tokio::task::yield_now().await;
/// println!("{}", order.get().customer);
/// ```
///
/// `M` is the method, which says what its result is, and `H` is the reply
/// it was read from: an [`EncodedReply`](crate::EncodedReply) holding a
/// frame's body or a buffer the transport lends, or any other
/// [`ReadReply`].
pub struct Received<M: Method, H: Send + 'static> {
    // Dropped by hand, before the cart it borrows.
    ok: ManuallyDrop<M::Ok<'static>>,
    // Only kept until `ok` has been dropped.
    _cart: Cart<H>,
}

impl<M: Method, H: Send + 'static> Received<M, H> {
    /// Reads `M`'s result from `reply`, a reply to its request whose
    /// arguments borrowed for `'x`, keeping the reply with it. A reply
    /// holding the method's error is [`CallError::Service`].
    pub fn new<'x>(reply: H) -> Result<Self, CallError<M::Err>>
    where
        H: ReadReply<M::Request<'x>>,
    {
        let mut cart = Cart::new(reply);
        let ok = {
            let response = cart.get().read().map_err(CallError::widen)?;
            let ok = M::reply(response)?;
            // SAFETY: `ok` borrows only the cart (see the module docs). It
            // is kept with the cart and dropped before it, and reached only
            // through `M::shorten`.
            unsafe { erase::<M>(ok) }
        };
        Ok(Self {
            ok: ManuallyDrop::new(ok),
            _cart: cart,
        })
    }
}

impl<M: Method, H: Send + 'static> Received<M, H> {
    /// The method's result, borrowed from the reply this holds.
    pub fn get(&self) -> &M::Ok<'_> {
        M::shorten(&self.ok)
    }
}

impl<M: Method, H: Send + 'static> Drop for Received<M, H> {
    fn drop(&mut self) {
        // SAFETY: dropped once, here, before `_cart` frees what it borrows.
        unsafe { ManuallyDrop::drop(&mut self.ok) }
    }
}

impl<M: Method, H: Send + 'static> fmt::Debug for Received<M, H>
where
    for<'r> M::Ok<'r>: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Received").field(self.get()).finish()
    }
}

// SAFETY: a `Received` owns its result and its reply, so it is `Send` when
// they are, and `H` always is. The raw pointer to the cart is only an owning
// `Box` that doesn't assert uniqueness.
unsafe impl<M: Method, H: Send + 'static> Send for Received<M, H> where M::Ok<'static>: Send {}

// SAFETY: `&Received` reaches only the result, through `get`; the reply is
// never reached through it, so it needn't be `Sync`.
unsafe impl<M: Method, H: Send + 'static> Sync for Received<M, H> where M::Ok<'static>: Sync {}

/// `ok`, its lifetime erased.
///
/// # Safety
///
/// Whatever `ok` borrows must outlive the value returned, which must be
/// reached only as the module docs say.
unsafe fn erase<'r, M: Method>(ok: M::Ok<'r>) -> M::Ok<'static> {
    // SAFETY: the two types differ only in a lifetime, so their layouts are
    // the same; `ManuallyDrop` keeps `ok` from being dropped as well.
    unsafe { std::mem::transmute_copy(&ManuallyDrop::new(ok)) }
}

/// A heap allocation holding an `H`, owned as a `Box` is, but by a raw
/// pointer, so moving it asserts nothing about borrows into it.
struct Cart<H> {
    ptr: NonNull<H>,
    // Owns and drops an `H`.
    _owns: PhantomData<H>,
}

impl<H> Cart<H> {
    fn new(held: H) -> Self {
        Self {
            ptr: NonNull::from(Box::leak(Box::new(held))),
            _owns: PhantomData,
        }
    }

    /// What it holds, borrowed for as long as the cart is.
    fn get(&mut self) -> &mut H {
        // SAFETY: the cart owns the allocation, which is live until it
        // drops, and `&mut self` is the only way in, so this borrow is the
        // only one.
        unsafe { &mut *self.ptr.as_ptr() }
    }
}

impl<H> Drop for Cart<H> {
    fn drop(&mut self) {
        // SAFETY: the pointer came from `Box::leak` and is freed only here.
        drop(unsafe { Box::from_raw(self.ptr.as_ptr()) });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Carry, CarryFrom, CarryRequest, Direct, EncodedReply, Flat, Format, ServiceRequest,
        WireResponse,
        flat::{DefaultLimits, Input, Scratch},
        reply::{Holds, Owned, OwnedReply, OwnedResponse},
        transport::{CarryError, Response},
    };
    use std::{
        panic::{AssertUnwindSafe, catch_unwind},
        sync::atomic::{AtomicUsize, Ordering},
    };

    type F = Flat<DefaultLimits>;

    /// What a test reply borrows: a string, a list of fixed-size items, read
    /// in place, and a list of variable-size items, built in scratch.
    type View<'r> = (&'r str, &'r [u64], &'r [&'r str]);

    /// A service with one method, whose result is `T`.
    struct Req<T>(PhantomData<T>);

    /// Its response: the method's result or its error.
    struct Resp<T>(Result<T, String>);

    impl<T: Send + 'static> ServiceRequest for Req<T> {
        const SERVICE: &'static str = "Test";
        const METHODS: &'static [&'static str] = &["get"];
        type Response<'r> = Resp<T>;

        fn method_index(&self) -> u32 {
            0
        }
    }

    /// A service whose one method replies with a borrowed `View`.
    struct Borrowed;

    struct BorrowedResp<'r>(Result<View<'r>, String>);

    impl ServiceRequest for Borrowed {
        const SERVICE: &'static str = "Borrowed";
        const METHODS: &'static [&'static str] = &["get"];
        type Response<'r> = BorrowedResp<'r>;

        fn method_index(&self) -> u32 {
            0
        }
    }

    impl CarryRequest<Flat> for Borrowed {
        fn write_request(self) -> Result<Vec<u8>, crate::flat::FlatError> {
            F::encode(())
        }

        fn write_reply(
            _: u32,
            reply: BorrowedResp<'_>,
        ) -> Result<Result<Vec<u8>, Vec<u8>>, CarryError<crate::flat::FlatError>> {
            match reply.0 {
                Ok(view) => F::encode(view).map(Ok),
                Err(e) => F::encode(e).map(Err),
            }
            .map_err(CarryError::Format)
        }

        fn read_reply<'r>(
            _: u32,
            reply: Result<Input<'r>, Input<'r>>,
        ) -> Result<BorrowedResp<'r>, CarryError<crate::flat::FlatError>>
        where
            Self: 'r,
        {
            match reply {
                Ok(msg) => <_ as CarryFrom<'r, F>>::read(msg).map(|v| BorrowedResp(Ok(v))),
                Err(msg) => <_ as CarryFrom<'r, F>>::read(msg).map(|e| BorrowedResp(Err(e))),
            }
            .map_err(CarryError::Format)
        }
    }

    struct GetView;

    impl Method for GetView {
        type Request<'x> = Borrowed;
        type Ok<'r> = View<'r>;
        type Err = String;

        fn reply<'r, 'x>(response: BorrowedResp<'r>) -> Result<View<'r>, CallError<String>>
        where
            Self: 'r,
        {
            response.0.map_err(CallError::Service)
        }

        fn shorten<'a: 'b, 'b>(ok: &'b View<'a>) -> &'b View<'b> {
            ok
        }
    }

    impl<T: Send + 'static> CarryRequest<Direct> for Req<T>
    where
        T: Carry<Direct>,
    {
        fn write_request(self) -> Result<Box<dyn std::any::Any + Send>, crate::format::WrongType> {
            Direct::encode(())
        }

        fn write_reply(
            _: u32,
            reply: Resp<T>,
        ) -> Result<
            Result<Box<dyn std::any::Any + Send>, Box<dyn std::any::Any + Send>>,
            CarryError<crate::format::WrongType>,
        > {
            match reply.0 {
                Ok(v) => Direct::encode(v).map(Ok),
                Err(e) => Direct::encode(e).map(Err),
            }
            .map_err(CarryError::Format)
        }

        fn read_reply<'r>(
            _: u32,
            reply: Result<Box<dyn std::any::Any + Send>, Box<dyn std::any::Any + Send>>,
        ) -> Result<Resp<T>, CarryError<crate::format::WrongType>>
        where
            Self: 'r,
        {
            match reply {
                Ok(msg) => <_ as CarryFrom<'r, Direct>>::read(msg).map(|v| Resp(Ok(v))),
                Err(msg) => <_ as CarryFrom<'r, Direct>>::read(msg).map(|e| Resp(Err(e))),
            }
            .map_err(CarryError::Format)
        }
    }

    struct GetOwned<T>(PhantomData<T>);

    impl<T: Send + 'static> Method for GetOwned<T> {
        type Request<'x> = Req<T>;
        type Ok<'r> = T;
        type Err = String;

        fn reply<'r, 'x>(response: Resp<T>) -> Result<T, CallError<String>>
        where
            Self: 'r,
        {
            response.0.map_err(CallError::Service)
        }

        fn shorten<'a: 'b, 'b>(ok: &'b T) -> &'b T {
            ok
        }
    }

    impl<T: Send + 'static> OwnedReply for GetOwned<T> {
        type Owned = T;

        fn owned(ok: T) -> T {
            ok
        }
    }

    const LINES: [&str; 3] = ["apple", "pear", "fig"];

    fn flat_reply() -> EncodedReply<Flat> {
        let body = F::encode(("alice", &[1u64, 2, 3][..], &LINES[..])).unwrap();
        EncodedReply::new(0, Ok(body))
    }

    fn check(view: &View<'_>) {
        assert_eq!(*view, ("alice", &[1, 2, 3][..], &LINES[..]));
    }

    /// Moves `received` through a function, by value.
    fn pass<T>(received: T) -> T {
        received
    }

    #[test]
    fn a_borrowed_result_survives_moves() {
        let received = Received::<GetView, _>::new(flat_reply()).unwrap();
        check(received.get());
        let received = pass(received);
        check(received.get());
        let mut all = vec![received];
        // Moving the `Vec`'s buffer moves the guard again.
        all.reserve(64);
        check(all[0].get());
        let boxed = Box::new(all.pop().unwrap());
        check(boxed.get());
        let received = *boxed;
        check(received.get());
        drop(received);
    }

    /// Holds a flat body in memory aligned for any flat message, as a
    /// transport's receive buffers are, whatever the allocator does for a
    /// `Vec<u8>` (Miri's aligns it less).
    struct Aligned {
        words: Vec<u128>,
        len: usize,
    }

    impl Aligned {
        fn new(bytes: &[u8]) -> Self {
            let mut words = vec![0u128; bytes.len().div_ceil(16)];
            zerocopy::IntoBytes::as_mut_bytes(&mut words[..])[..bytes.len()].copy_from_slice(bytes);
            Self {
                words,
                len: bytes.len(),
            }
        }

        fn bytes(&self) -> &[u8] {
            &zerocopy::IntoBytes::as_bytes(&self.words[..])[..self.len]
        }
    }

    impl Holds<Flat<DefaultLimits>> for Aligned {
        fn incoming<'a>(&'a mut self, scratch: &'a Scratch) -> Input<'a> {
            Input::new(
                &zerocopy::IntoBytes::as_bytes(&self.words[..])[..self.len],
                scratch,
            )
        }
    }

    #[test]
    fn a_borrowed_result_points_into_the_body() {
        let body = Aligned::new(&F::encode(("alice", &[1u64, 2, 3][..], &LINES[..])).unwrap());
        let range = body.bytes().as_ptr_range();
        let reply = EncodedReply::<Flat, _>::new(0, Ok(body));
        let received = pass(Received::<GetView, _>::new(reply).unwrap());
        let (name, ns, lines) = *received.get();
        check(received.get());
        assert!(range.contains(&name.as_ptr()));
        assert!(range.contains(&ns.as_ptr().cast()));
        // The list's items are built in scratch; their strings are in the body.
        assert!(!range.contains(&lines.as_ptr().cast()));
        assert!(range.contains(&lines[0].as_ptr()));
    }

    #[test]
    fn an_error_reply_is_the_service_error() {
        let body = F::encode("no such order").unwrap();
        let err = Received::<GetView, _>::new(EncodedReply::<Flat>::new(0, Err(body))).unwrap_err();
        assert!(matches!(err, CallError::Service(e) if e == "no such order"));
    }

    #[test]
    fn an_undecodable_reply_is_a_serialization_error() {
        let err =
            Received::<GetView, _>::new(EncodedReply::<Flat>::new(0, Ok(vec![1, 2]))).unwrap_err();
        assert!(matches!(err, CallError::Serialization(_)));
    }

    #[test]
    fn a_moved_value_is_held_and_dropped_once() {
        static DROPS: AtomicUsize = AtomicUsize::new(0);
        struct Counted(String);
        impl Drop for Counted {
            fn drop(&mut self) {
                DROPS.fetch_add(1, Ordering::SeqCst);
            }
        }
        let body = Direct::encode(Counted("moved".into())).unwrap();
        let received =
            Received::<GetOwned<Counted>, _>::new(EncodedReply::<Direct>::new(0, Ok(body)));
        let received = pass(received.unwrap());
        assert_eq!(received.get().0, "moved");
        assert_eq!(DROPS.load(Ordering::SeqCst), 0);
        drop(received);
        assert_eq!(DROPS.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_reply_reads_its_response_enum() {
        let wire = WireResponse::Ok(Direct::encode(7u32).unwrap());
        let mut reply = EncodedReply::<Direct>::from_wire(0, wire).unwrap();
        let resp: Response<'_, Req<u32>> = reply.read::<Req<u32>>().unwrap();
        assert!(matches!(resp.0, Ok(7)));
    }

    /// Holds nothing, and panics instead of lending it.
    struct Panics;

    impl Holds<Flat<DefaultLimits>> for Panics {
        fn incoming<'a>(&'a mut self, _: &'a Scratch) -> Input<'a> {
            panic!("lent nothing");
        }
    }

    #[test]
    fn a_panic_while_reading_frees_the_reply() {
        let reply = EncodedReply::<Flat, _>::new(0, Ok(Panics));
        let caught = catch_unwind(AssertUnwindSafe(|| Received::<GetView, _>::new(reply)));
        assert!(caught.is_err());
    }

    /// Holds a flat body one byte past an aligned start, so reading it must
    /// copy it into scratch.
    struct Shifted(Vec<u8>);

    impl Holds<Flat<DefaultLimits>> for Shifted {
        fn incoming<'a>(&'a mut self, scratch: &'a Scratch) -> Input<'a> {
            Input::new(&self.0[1..], scratch)
        }
    }

    #[test]
    fn a_misaligned_reply_is_read_from_scratch() {
        let body = F::encode(("alice", &[1u64, 2, 3][..], &LINES[..])).unwrap();
        let mut shifted = vec![0];
        shifted.extend(&body);
        let range = shifted.as_ptr_range();
        let reply = EncodedReply::<Flat, _>::new(0, Ok(Shifted(shifted)));
        let received = pass(Received::<GetView, _>::new(reply).unwrap());
        check(received.get());
        assert!(!range.contains(&received.get().0.as_ptr()));
    }

    impl<T: Send + 'static> OwnedResponse for Req<T> {
        type Owned = Resp<T>;

        fn own(response: Resp<T>) -> Resp<T> {
            response
        }

        fn lend<'r>(owned: Resp<T>) -> Resp<T>
        where
            Self: 'r,
        {
            owned
        }
    }

    #[test]
    fn an_owned_reply_is_held_and_dropped_once() {
        static DROPS: AtomicUsize = AtomicUsize::new(0);
        struct Counted(String);
        impl Drop for Counted {
            fn drop(&mut self) {
                DROPS.fetch_add(1, Ordering::SeqCst);
            }
        }
        let reply = Owned::new::<Req<Counted>>(Resp(Ok(Counted("moved".into()))));
        let received = pass(Received::<GetOwned<Counted>, _>::new(reply).unwrap());
        assert_eq!(received.get().0, "moved");
        assert_eq!(DROPS.load(Ordering::SeqCst), 0);
        drop(received);
        assert_eq!(DROPS.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn an_owned_reply_holding_an_error_is_the_service_error() {
        let reply = Owned::new::<Req<u32>>(Resp(Err("no".into())));
        let err = Received::<GetOwned<u32>, _>::new(reply).unwrap_err();
        assert!(matches!(err, CallError::Service(e) if e == "no"));
    }

    #[test]
    fn an_owned_reply_read_twice_is_a_protocol_error() {
        let mut reply = Owned::new::<Req<u32>>(Resp(Ok(7)));
        assert!(matches!(
            ReadReply::<Req<u32>>::read(&mut reply),
            Ok(Resp(Ok(7)))
        ));
        assert!(matches!(
            ReadReply::<Req<u32>>::read(&mut reply),
            Err(CallError::Protocol(_))
        ));
    }

    fn assert_send_sync<T: Send + Sync>(_: &T) {}

    #[test]
    fn guards_are_send_and_sync() {
        let received = Received::<GetView, _>::new(flat_reply()).unwrap();
        assert_send_sync(&received);
        let received = std::thread::spawn(move || {
            check(received.get());
            received
        })
        .join()
        .unwrap();
        check(received.get());
    }
}
