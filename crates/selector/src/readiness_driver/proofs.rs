// Released under the MIT License.
// Copyright, 2027, by Samuel Williams.

// Kani proofs of a direction's packed readiness word, for every word rather
// than the ones a test reaches, as where its generation wraps. Run them with
// `cargo kani -p base-scheduler-selector -Z stubbing`.

use super::Direction;
use super::notification::Notification;
use std::sync::atomic::{AtomicUsize, Ordering};

const READY: usize = 1;
const STICKY: usize = 2 | 4;

// How many times the direction's notification was notified.
static NOTIFIED: AtomicUsize = AtomicUsize::new(0);

// Counts a notification, which the notification's own proofs and models
// follow. Kani calls it in place of `Notification::notify`, which rustc does
// not see.
#[allow(dead_code, reason = "Kani calls it as a stub")]
fn count(_notification: &Notification) {
    NOTIFIED.fetch_add(1, Ordering::Relaxed);
}

// A direction whose word is any word.
fn direction() -> Direction {
    let direction = Direction::new();
    direction.tick.store(kani::any(), Ordering::Relaxed);
    direction
}

// A read that observed the word, and then up to three notifications, each
// closing the read side or bringing urgent data or neither: the read's clear,
// whether after its `WouldBlock` or after a short read, leaves the direction
// ready, with every sticky flag, and a generation on by one each. Only the
// first notification, if the word was not ready, notifies its waiters.
#[kani::proof]
#[kani::stub(Notification::notify, count)]
#[kani::unwind(4)]
fn publishing_then_clearing_leaves_the_word_ready() {
    let direction = direction();
    let observed = direction.snapshot();
    let publications = kani::any_where(|count: &usize| (1..=3).contains(count));
    let mut sticky = observed & STICKY;
    for _ in 0..publications {
        if kani::any() {
            direction.publish();
        } else {
            let (read_closed, urgent) = (kani::any(), kani::any());
            direction.publish_readable(read_closed, urgent);
            sticky |= (usize::from(read_closed) << 1) | (usize::from(urgent) << 2);
        }
    }
    if kani::any() {
        direction.clear(observed);
    } else {
        direction.clear_after_read::<false>(observed, kani::any(), kani::any());
    }
    let tick = direction.snapshot();
    assert_eq!(tick & READY, READY);
    assert_eq!(tick & STICKY, sticky);
    assert_eq!(tick >> 3, (observed >> 3).wrapping_add(publications) & (usize::MAX >> 3));
    let notified = NOTIFIED.load(Ordering::Relaxed);
    assert_eq!(notified, usize::from(observed & READY == 0));
}

// A read that observed the word, with no notification since, clears only its
// readiness: after a `WouldBlock`, and after a short read that neither found
// the read side closed nor supports urgent data. Each keeps the sticky flags
// and the generation.
#[kani::proof]
#[kani::stub(Notification::notify, count)]
fn clearing_what_was_observed_clears_only_readiness() {
    let direction = direction();
    let observed = direction.snapshot();
    let (count, capacity) = (kani::any(), kani::any());
    let cleared = match kani::any::<u8>() % 3 {
        0 => {
            direction.clear(observed);
            true
        }
        1 => {
            direction.clear_after_read::<false>(observed, count, capacity);
            count != 0 && count < capacity && observed & 2 == 0
        }
        _ => {
            direction.clear_after_read::<true>(observed, count, capacity);
            false
        }
    };
    let expected = if cleared { observed & !READY } else { observed };
    assert_eq!(direction.snapshot(), expected);
    assert_eq!(NOTIFIED.load(Ordering::Relaxed), 0);
}
