// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// Loom models of a wait's re-poll without the lock, racing a notification on
// another thread. Run with
// `RUSTFLAGS="--cfg loom" cargo test --release --lib cancellation::event::loom`.

use super::Event;
use crate::sync::model::{block_on, model};
use crate::sync::{Arc, AtomicBool, Ordering};
use loom::thread;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;

// Hold the condition and notify, on another thread.
fn notifying(event: &Arc<Event>, holds: &Arc<AtomicBool>) -> thread::JoinHandle<()> {
    let (event, holds) = (event.clone(), holds.clone());
    thread::spawn(move || {
        holds.store(true, Ordering::SeqCst);
        event.notify();
    })
}

// A wait registered, then polled again through the same waker, as a select
// polls its other branches' waits, while the notification may take it: the
// re-poll either sees it notified, or leaves it listed for the notification to
// wake, so the wait ends either way.
#[test]
fn a_wait_polled_again_without_the_lock_is_woken_by_a_racing_notification() {
    model(3, || {
        let event = Arc::new(Event::default());
        let holds = Arc::new(AtomicBool::new(false));
        let notifier = notifying(&event, &holds);
        block_on(async {
            let mut wait = pin!(event.wait(|| holds.load(Ordering::SeqCst)));
            let mut polls = 0;
            poll_fn(|context| {
                polls += 1;
                match wait.as_mut().poll(context) {
                    Poll::Pending if polls == 1 => wait.as_mut().poll(context),
                    polled => polled,
                }
            })
            .await
        });
        notifier.join().unwrap();
    });
}

// A wait polled again without the lock, then dropped while the notification
// may be taking it: neither leaves the list pointing at it, nor drops a waker
// twice.
#[test]
fn a_wait_dropped_after_a_re_poll_leaves_the_list_intact_for_a_racing_notification() {
    model(3, || {
        let event = Arc::new(Event::default());
        let holds = Arc::new(AtomicBool::new(false));
        let notifier = notifying(&event, &holds);
        block_on(async {
            let mut wait = pin!(event.wait(|| holds.load(Ordering::SeqCst)));
            poll_fn(|context| {
                let _ = wait.as_mut().poll(context);
                let _ = wait.as_mut().poll(context);
                Poll::Ready(())
            })
            .await
        });
        notifier.join().unwrap();
        assert!(event.is_empty());
    });
}
