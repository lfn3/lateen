//! A bounded queue from any number of tasks to the one that takes from it,
//! whose senders wait while it is full.
//!
//! Use it in front of a task that owns some work and does it in turn, such
//! as a transport's driver running fire-and-forget handlers, a worker that
//! owns its state, or a pool, so a consumer that falls behind slows its
//! senders rather than piling up their requests. [`DirectTransport`]
//! queues its fire-and-forget requests in one.
//!
//! - **Its places are taken before sending.** A sender takes a place, then
//!   fills it ([`Sender::reserve`] then [`Place::put`]), or does both at
//!   once with [`Sender::send`]. The place is freed as the receiver takes
//!   the item, so a sender that had to wait gets in as soon as the receiver
//!   catches up. A sender can do work between taking its place and filling
//!   it, knowing the item won't then have to wait.
//! - **Either end can close it.** From then on senders are refused with
//!   [`Closed`], those waiting for a place included, and the receiver still
//!   gets every item already queued before it ends. Dropping the receiver
//!   closes it, and dropping every sender ends it once it is empty.
//!
//! ```rust
//! use futures_util::StreamExt;
//! use lateen_core::queue;
//!
//! # #[tokio::main]
//! # async fn main() {
//! let (sender, mut receiver) = queue::bounded(2);
//! let worker = tokio::spawn(async move {
//!     let mut total = 0;
//!     // Ends once every sender has been dropped and the queue is empty.
//!     while let Some(n) = receiver.next().await {
//!         total += n;
//!     }
//!     total
//! });
//! for n in 1..=10 {
//!     // Waits while two are already queued.
//!     sender.send(n).await.unwrap();
//! }
//! drop(sender);
//! assert_eq!(worker.await.unwrap(), 55);
//! # }
//! ```
//!
//! [`DirectTransport`]: crate::DirectTransport

use async_lock::{Semaphore, SemaphoreGuardArc};
use futures_channel::mpsc::{self, UnboundedReceiver, UnboundedSender};
use futures_util::Stream;
use std::{
    error::Error,
    fmt,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
};

/// Creates a queue that holds up to `len` items, at least one.
pub fn bounded<T>(len: usize) -> (Sender<T>, Receiver<T>) {
    let (items, taken) = mpsc::unbounded();
    let room = Arc::new(Room {
        places: Arc::new(Semaphore::new(len.max(1))),
        woken: AtomicBool::new(false),
    });
    let sender = Sender {
        items,
        room: Arc::clone(&room),
    };
    (sender, Receiver { items: taken, room })
}

/// Sends to a [`bounded`] queue. Clones send to the same queue.
pub struct Sender<T> {
    // Unbounded: `room` bounds it.
    items: UnboundedSender<Queued<T>>,
    room: Arc<Room>,
}

/// Takes from a [`bounded`] queue, as a [`Stream`] of its items.
///
/// The stream ends once the queue is closed, or every sender has been
/// dropped, and the items already queued have been taken. Dropping it closes
/// the queue and drops those items.
pub struct Receiver<T> {
    items: UnboundedReceiver<Queued<T>>,
    room: Arc<Room>,
}

/// A place taken in a queue with [`Sender::reserve`], for one item.
///
/// Dropping it unfilled frees the place.
#[must_use = "dropping a place frees it without sending anything"]
pub struct Place<'a, T> {
    sender: &'a Sender<T>,
    taken: SemaphoreGuardArc,
}

/// The queue was closed. Holds the item that was not sent, if there was
/// one.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Closed<T = ()>(pub T);

/// An item in the queue, holding its place until it is taken.
struct Queued<T> {
    item: T,
    _taken: SemaphoreGuardArc,
}

/// The places in a queue.
struct Room {
    // One permit per free place.
    places: Arc<Semaphore>,
    // Set by the first close, which wakes every sender waiting for a place.
    woken: AtomicBool,
}

// More permits than senders can be waiting for: adding them wakes every one.
const WAKE_EVERY_SENDER: usize = usize::MAX >> 2;

impl Room {
    /// Wakes every sender waiting for a place, to find the queue closed.
    fn wake_all(&self) {
        if !self.woken.swap(true, Ordering::AcqRel) {
            self.places.add_permits(WAKE_EVERY_SENDER);
        }
    }
}

impl<T> Sender<T> {
    /// Waits for a place in the queue and takes it, failing if the queue is
    /// closed, before or while waiting.
    pub async fn reserve(&self) -> Result<Place<'_, T>, Closed> {
        if self.is_closed() {
            return Err(Closed(()));
        }
        let taken = self.room.places.acquire_arc().await;
        // Closing frees places to wake the senders waiting for one.
        if self.is_closed() {
            return Err(Closed(()));
        }
        Ok(Place {
            sender: self,
            taken,
        })
    }

    /// Waits for a place in the queue and puts `item` in it, failing with
    /// `item` if the queue is closed first.
    pub async fn send(&self, item: T) -> Result<(), Closed<T>> {
        match self.reserve().await {
            Ok(place) => place.put(item),
            Err(Closed(())) => Err(Closed(item)),
        }
    }

    /// Closes the queue: senders are refused from now on, those waiting for
    /// a place included, and the receiver still takes the items already
    /// queued. Closing it again does nothing.
    pub fn close(&self) {
        self.items.close_channel();
        self.room.wake_all();
    }

    /// Whether the queue has been closed, from either end, or the receiver
    /// dropped.
    pub fn is_closed(&self) -> bool {
        self.items.is_closed()
    }
}

impl<T> Place<'_, T> {
    /// Puts `item` in the place, failing with it if the queue has closed
    /// since the place was taken.
    pub fn put(self, item: T) -> Result<(), Closed<T>> {
        let queued = Queued {
            item,
            _taken: self.taken,
        };
        self.sender
            .items
            .unbounded_send(queued)
            .map_err(|e| Closed(e.into_inner().item))
    }
}

impl<T> Receiver<T> {
    /// Closes the queue, as [`Sender::close`] does. The items already queued
    /// can still be taken.
    pub fn close(&mut self) {
        self.items.close();
        self.room.wake_all();
    }

    /// Takes the next item if one is queued, without waiting.
    pub fn try_recv(&mut self) -> Option<T> {
        self.items.try_recv().ok().map(|queued| queued.item)
    }
}

impl<T> Stream for Receiver<T> {
    type Item = T;

    /// Takes the next item, freeing its place.
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        Pin::new(&mut self.items)
            .poll_next(cx)
            .map(|queued| queued.map(|queued| queued.item))
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        // Dropping `items` then drops what is queued, freeing its places,
        // but a sender waiting for one must also see the queue closed.
        self.close();
    }
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        Self {
            items: self.items.clone(),
            room: Arc::clone(&self.room),
        }
    }
}

impl<T> fmt::Debug for Sender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sender")
            .field("closed", &self.is_closed())
            .finish_non_exhaustive()
    }
}

impl<T> fmt::Debug for Receiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Receiver").finish_non_exhaustive()
    }
}

impl<T> fmt::Debug for Place<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Place").finish_non_exhaustive()
    }
}

impl<T> fmt::Debug for Closed<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Closed(..)")
    }
}

impl<T> fmt::Display for Closed<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the queue is closed")
    }
}

impl<T> Error for Closed<T> {}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::{FutureExt, StreamExt};
    use std::{
        future::Future,
        pin::pin,
        task::{Context, Waker},
    };

    fn poll<F: Future>(fut: Pin<&mut F>) -> Poll<F::Output> {
        fut.poll(&mut Context::from_waker(Waker::noop()))
    }

    #[test]
    fn a_full_queue_makes_its_sender_wait_until_an_item_is_taken() {
        let (sender, mut receiver) = queue_of(2);
        assert_eq!(sender.send(1).now_or_never(), Some(Ok(())));
        assert_eq!(sender.send(2).now_or_never(), Some(Ok(())));
        let mut third = pin!(sender.send(3));
        assert!(poll(third.as_mut()).is_pending());
        assert_eq!(receiver.try_recv(), Some(1));
        assert_eq!(poll(third.as_mut()), Poll::Ready(Ok(())));
        assert_eq!(receiver.try_recv(), Some(2));
        assert_eq!(receiver.try_recv(), Some(3));
        assert_eq!(receiver.try_recv(), None);
    }

    #[test]
    fn closing_refuses_waiting_senders_and_keeps_what_was_queued() {
        for close_from_sender in [true, false] {
            let (sender, mut receiver) = queue_of(1);
            assert_eq!(sender.send(1).now_or_never(), Some(Ok(())));
            let mut waiting = pin!(sender.send(2));
            assert!(poll(waiting.as_mut()).is_pending());
            if close_from_sender {
                sender.close();
            } else {
                receiver.close();
            }
            assert_eq!(poll(waiting.as_mut()), Poll::Ready(Err(Closed(2))));
            assert_eq!(sender.send(3).now_or_never(), Some(Err(Closed(3))));
            assert!(sender.is_closed());
            assert_eq!(receiver.next().now_or_never(), Some(Some(1)));
            assert_eq!(receiver.next().now_or_never(), Some(None));
        }
    }

    #[test]
    fn a_sender_waiting_for_a_place_gets_none_once_closed() {
        let (sender, mut receiver) = queue_of(1);
        assert_eq!(sender.send(1).now_or_never(), Some(Ok(())));
        let mut waiting = pin!(sender.reserve());
        assert!(poll(waiting.as_mut()).is_pending());
        receiver.close();
        // Refused before it has a place, so it does nothing it would then
        // have to undo.
        assert!(matches!(
            poll(waiting.as_mut()),
            Poll::Ready(Err(Closed(())))
        ));
    }

    #[test]
    fn dropping_the_receiver_refuses_waiting_senders() {
        let (sender, receiver) = queue_of(1);
        assert_eq!(sender.send(1).now_or_never(), Some(Ok(())));
        let mut waiting = pin!(sender.send(2));
        assert!(poll(waiting.as_mut()).is_pending());
        drop(receiver);
        assert_eq!(poll(waiting.as_mut()), Poll::Ready(Err(Closed(2))));
    }

    #[test]
    fn a_place_holds_room_until_it_is_filled_or_dropped() {
        let (sender, mut receiver) = queue_of(1);
        let Some(Ok(place)) = sender.reserve().now_or_never() else {
            panic!("the queue had room");
        };
        assert!(sender.reserve().now_or_never().is_none());
        drop(place);
        let Some(Ok(place)) = sender.reserve().now_or_never() else {
            panic!("dropping the place freed it");
        };
        assert_eq!(place.put(1), Ok(()));
        assert_eq!(receiver.try_recv(), Some(1));
    }

    #[test]
    fn a_place_taken_before_closing_cannot_be_filled() {
        let (sender, mut receiver) = queue_of(1);
        let Some(Ok(place)) = sender.reserve().now_or_never() else {
            panic!("the queue had room");
        };
        receiver.close();
        assert_eq!(place.put(1), Err(Closed(1)));
    }

    #[test]
    fn the_receiver_ends_once_every_sender_is_dropped_and_it_is_empty() {
        let (sender, mut receiver) = queue_of(2);
        let other = sender.clone();
        assert_eq!(sender.send(1).now_or_never(), Some(Ok(())));
        drop(sender);
        assert_eq!(other.send(2).now_or_never(), Some(Ok(())));
        drop(other);
        let taken: Vec<_> = receiver
            .by_ref()
            .collect::<Vec<_>>()
            .now_or_never()
            .unwrap_or_default();
        assert_eq!(taken, [1, 2]);
    }

    #[test]
    fn a_length_of_zero_holds_one() {
        let (sender, _receiver) = queue_of(0);
        assert_eq!(sender.send(1).now_or_never(), Some(Ok(())));
        assert!(sender.send(2).now_or_never().is_none());
    }

    #[test]
    fn closing_twice_is_harmless() {
        let (sender, mut receiver) = queue_of(1);
        sender.close();
        sender.close();
        receiver.close();
        drop(receiver);
        assert_eq!(sender.send(1).now_or_never(), Some(Err(Closed(1))));
    }

    fn queue_of(len: usize) -> (Sender<u32>, Receiver<u32>) {
        bounded(len)
    }
}
