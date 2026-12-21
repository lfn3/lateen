//! The test binary's global allocator, which records the most memory this
//! thread holds at once between [`start`] and [`stop`].

// An allocator is unsafe to implement; this one only forwards to `System`.
#![allow(unsafe_code)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

struct Tracking;

#[global_allocator]
static ALLOCATOR: Tracking = Tracking;

thread_local! {
    // Bytes allocated less bytes freed since `start`, and the most that has
    // reached; `None` while not tracking. Freeing memory from before `start`
    // takes the first below zero.
    static HELD: Cell<Option<(isize, isize)>> = const { Cell::new(None) };
}

/// Starts tracking this thread's allocations.
pub fn start() {
    HELD.set(Some((0, 0)));
}

/// Stops tracking, returning the most bytes held at once since [`start`].
pub fn stop() -> usize {
    let most = HELD.replace(None).map_or(0, |(_, most)| most);
    usize::try_from(most).unwrap_or(0)
}

fn record(delta: isize) {
    // Fails only while the thread is torn down, when nothing is tracked.
    let _ = HELD.try_with(|held| {
        if let Some((now, most)) = held.get() {
            let now = now.saturating_add(delta);
            held.set(Some((now, most.max(now))));
        }
    });
}

fn signed(size: usize) -> isize {
    isize::try_from(size).unwrap_or(isize::MAX)
}

// SAFETY: every call goes to `System` unchanged.
unsafe impl GlobalAlloc for Tracking {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record(signed(layout.size()));
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record(signed(layout.size()));
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        record(signed(new_size) - signed(layout.size()));
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        record(-signed(layout.size()));
        unsafe { System.dealloc(ptr, layout) }
    }
}
