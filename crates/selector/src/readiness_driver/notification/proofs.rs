// Released under the MIT License.
// Copyright, 2027, by Samuel Williams.

// Kani proofs of the notification's packed state word on one thread, at the
// first generation and where it wraps; its loom model checks the races. Run
// them with `cargo kani -p base-scheduler-selector -Z stubbing`.

use super::Notification;
use super::implementation::{ARMED, GENERATION_MASK, REPLACING, WAKING};
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};

// The wakers' clones, drops, and wakes.
static CLONED: AtomicUsize = AtomicUsize::new(0);
static DROPPED: AtomicUsize = AtomicUsize::new(0);
static WOKEN: AtomicUsize = AtomicUsize::new(0);

// A waker is cloned, woken, and dropped through these, which count, rather
// than through its vtable: the verifier would take the vtable's function
// pointers, read from the slot whether or not it holds a waker, for every
// function of their type. The vtable, whose functions are never called, and
// each task's data tell the wakers apart, as `will_wake` does. Kani calls
// them in place of the waker's methods, which rustc does not see.
#[allow(dead_code, reason = "Kani calls it as a stub")]
fn counted_clone(waker: &Waker) -> Waker {
    CLONED.fetch_add(1, Ordering::Relaxed);
    // SAFETY: The wakers' vtable is never called.
    unsafe { Waker::from_raw(RawWaker::new(waker.data(), waker.vtable())) }
}

#[allow(dead_code, reason = "Kani calls it as a stub")]
fn counted_wake(waker: Waker) {
    WOKEN.fetch_add(1, Ordering::Relaxed);
    drop(waker);
}

#[allow(dead_code, reason = "Kani calls it as a stub")]
fn counted_drop(_waker: &mut Waker) {
    DROPPED.fetch_add(1, Ordering::Relaxed);
}

unsafe fn never_clone(_data: *const ()) -> RawWaker {
    unreachable!()
}

unsafe fn never(_data: *const ()) {
    unreachable!()
}

static VTABLE: RawWakerVTable = RawWakerVTable::new(never_clone, never, never, never);

// Two tasks' wakers, told apart by their data.
static TASKS: [u8; 2] = [0, 1];

fn waker(task: usize) -> Waker {
    let data = (&raw const TASKS[task]).cast();
    // SAFETY: The vtable is never called.
    unsafe { Waker::from_raw(RawWaker::new(data, &VTABLE)) }
}

// Whether a wait completed. It never fails here; its error is forgotten
// rather than dropped, which the verifier would follow through every custom
// error's drop.
fn ready(poll: Poll<io::Result<()>>) -> bool {
    match poll {
        Poll::Ready(Ok(())) => true,
        Poll::Pending => false,
        Poll::Ready(Err(error)) => {
            std::mem::forget(error);
            unreachable!()
        }
    }
}

// A waiter arms the slot at `generation`, and may poll again with another
// task's waker, which replaces the slot's; then a notification, or none. The
// wait completes exactly when notified, the notification wakes the slot's
// waker once and nothing else does, the slot is free and empty once the
// waiter goes, the generation moves on by one a notification, and each waker
// cloned is dropped. Waiters that find the slot in use wait in the list,
// under its lock, which the loom model checks.
fn wait_at(generation: usize) {
    let notification = Notification::new();
    notification.state.store(generation, Ordering::Relaxed);
    let (first, second) = (waker(0), waker(1));
    let (first_context, second_context) = (
        &mut Context::from_waker(&first),
        &mut Context::from_waker(&second),
    );

    let mut listener = notification.listen();
    assert!(!ready(listener.poll(first_context)));
    assert_eq!(notification.state.load(Ordering::Relaxed) & ARMED, ARMED);
    let replaced = kani::any();
    if replaced {
        assert!(!ready(listener.poll(second_context)));
    }

    let notified = kani::any();
    if notified {
        notification.notify();
        assert_eq!(WOKEN.load(Ordering::Relaxed), 1);
    }
    let context = if replaced { second_context } else { first_context };
    assert_eq!(ready(listener.poll(context)), notified);
    drop(listener);

    let state = notification.state.load(Ordering::Relaxed);
    assert_eq!(state & (ARMED | REPLACING | WAKING), 0);
    let advanced = generation.wrapping_add(usize::from(notified) * (!GENERATION_MASK + 1));
    assert_eq!(state & GENERATION_MASK, advanced);
    assert_eq!(WOKEN.load(Ordering::Relaxed), usize::from(notified));
    // Every clone is dropped, so the slot keeps none; the tasks' own wakers
    // were not cloned.
    assert_eq!(CLONED.load(Ordering::Relaxed), DROPPED.load(Ordering::Relaxed));
    std::mem::forget((notification, first, second));
}

// The proofs take the first generation and the last, where the generation
// wraps, each on its own: a symbolic generation takes the verifier more
// memory than CI has.
macro_rules! waits {
    ($($name:ident: $generation:expr;)*) => {$(
        #[kani::proof]
        #[kani::stub(<Waker as std::clone::Clone>::clone, counted_clone)]
        #[kani::stub(Waker::wake, counted_wake)]
        #[kani::stub(<Waker as std::ops::Drop>::drop, counted_drop)]
        #[kani::unwind(3)]
        fn $name() {
            wait_at($generation);
        }
    )*};
}

waits! {
    a_wait_completes_once_notified: 0;
    a_wait_completes_once_notified_where_the_generation_wraps: GENERATION_MASK;
}
