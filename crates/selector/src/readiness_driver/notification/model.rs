// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// The notification's own implementation, compiled against loom's primitives,
// under every interleaving of a waiter and notifications.

mod sync {
    pub(super) use loom::{
        cell::UnsafeCell,
        sync::{
            Mutex,
            atomic::{AtomicPtr, AtomicUsize, Ordering},
        },
    };
}

// The same implementation as the crate's, deliberately: this copy resolves
// `super::sync` to loom's primitives.
#[allow(clippy::duplicate_mod)]
#[path = "implementation.rs"]
mod implementation;

use implementation::Notification;
use loom::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
};
use std::task::{Context, Poll, Wake, Waker};

#[derive(Default)]
struct Count(AtomicUsize);
impl Wake for Count {
    fn wake(self: std::sync::Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &std::sync::Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}
fn counter() -> (std::sync::Arc<Count>, Waker) {
    let count = std::sync::Arc::new(Count::default());
    let waker = Waker::from(std::sync::Arc::clone(&count));
    (count, waker)
}
fn woken(count: &Count) -> usize {
    count.0.load(Ordering::Relaxed)
}
fn poll(listener: &mut implementation::Listener<'_>, waker: &Waker) -> bool {
    match listener.poll(&mut Context::from_waker(waker)) {
        Poll::Ready(result) => {
            result.unwrap();
            true
        }
        Poll::Pending => false,
    }
}

// The readiness protocol over the notification, as `Direction` uses it:
// publishing sets readiness and then notifies; a wait checks readiness,
// registers, and checks again. So a wait which stays pending after its
// recheck must be woken by the publication's notification.
fn publisher(notification: &Arc<Notification>, ready: &Arc<AtomicBool>) -> thread::JoinHandle<()> {
    let (notification, ready) = (Arc::clone(notification), Arc::clone(ready));
    thread::spawn(move || {
        ready.swap(true, Ordering::AcqRel);
        notification.notify();
    })
}
fn wait(listener: &mut implementation::Listener<'_>, ready: &AtomicBool, waker: &Waker) -> bool {
    ready.load(Ordering::Acquire) || poll(listener, waker) || ready.load(Ordering::Acquire)
}

#[test]
fn a_publication_racing_registration_is_observed_or_woken() {
    loom::model(|| {
        let notification = Arc::new(Notification::new());
        let ready = Arc::new(AtomicBool::new(false));
        let publishing = publisher(&notification, &ready);
        let (count, waker) = counter();
        let mut listener = notification.listen();
        let observed = wait(&mut listener, &ready, &waker);
        publishing.join().unwrap();
        assert!(observed || woken(&count) == 1, "a publication was lost");
    });
}

// The slot keeps a waiter's waker between waits. The next wait, with another
// waker, replaces it while a publication races, which wakes the new waker.
#[test]
fn a_waiter_which_changes_its_waker_between_waits_is_woken_by_its_new_waker() {
    loom::model(|| {
        let notification = Arc::new(Notification::new());
        let (first, first_waker) = counter();
        let mut listener = notification.listen();
        assert!(!poll(&mut listener, &first_waker));
        notification.notify();
        assert!(poll(&mut listener, &first_waker));
        drop(listener);
        let ready = Arc::new(AtomicBool::new(false));
        let publishing = publisher(&notification, &ready);
        let (second, second_waker) = counter();
        let mut listener = notification.listen();
        let observed = wait(&mut listener, &ready, &second_waker);
        publishing.join().unwrap();
        assert!(observed || woken(&second) == 1, "a publication was lost");
        assert_eq!(woken(&first), 1);
    });
}

// Within one wait too: a poll with another waker while a publication races
// either completes, or leaves the notification to wake the new waker.
#[test]
fn a_waiter_which_changes_its_waker_within_a_wait_is_woken_by_its_new_waker() {
    loom::model(|| {
        let notification = Arc::new(Notification::new());
        let ready = Arc::new(AtomicBool::new(false));
        let (first, first_waker) = counter();
        let mut listener = notification.listen();
        assert!(!poll(&mut listener, &first_waker));
        let publishing = publisher(&notification, &ready);
        let (second, second_waker) = counter();
        let completed = poll(&mut listener, &second_waker);
        publishing.join().unwrap();
        // Registered before the publication, the wait is woken at most once: by
        // the first waker only if this poll then completed, and by none if the
        // notification found the slot being replaced, which this poll observed.
        assert!(woken(&first) + woken(&second) <= 1);
        assert!(completed || woken(&second) == 1, "the new waker was not woken");
        assert!(poll(&mut listener, &second_waker));
    });
}

// A publication racing the next wait's registration, while the previous
// publication's notification may still be waking the slot's waker, so that
// the registration may find the slot busy and be listed.
#[test]
fn a_wake_racing_a_re_registration_is_not_lost() {
    loom::model(|| {
        let notification = Arc::new(Notification::new());
        let (count, waker) = counter();
        let first = Arc::new(AtomicBool::new(false));
        let second = Arc::new(AtomicBool::new(false));
        let mut listener = notification.listen();
        assert!(!wait(&mut listener, &first, &waker));
        let publishing = {
            let (notification, first, second) =
                (Arc::clone(&notification), Arc::clone(&first), Arc::clone(&second));
            thread::spawn(move || {
                first.swap(true, Ordering::AcqRel);
                notification.notify();
                second.swap(true, Ordering::AcqRel);
                notification.notify();
            })
        };
        // The first wait completes once its notification has armed nothing
        // more: the task observes it on any poll.
        while !poll(&mut listener, &waker) {
            thread::yield_now();
        }
        drop(listener);
        let mut listener = notification.listen();
        let observed = wait(&mut listener, &second, &waker);
        publishing.join().unwrap();
        // The first notification woke the first wait, armed before it; the
        // second must wake this one unless it observed the publication.
        assert!(observed || woken(&count) == 2, "a publication was lost");
    });
}

// A second waiter while the first holds the slot is listed. A publication
// racing its registration wakes the first, and wakes or is observed by the
// second.
#[test]
fn a_second_waiter_is_listed_and_woken() {
    loom::model(|| {
        let notification = Arc::new(Notification::new());
        let ready = Arc::new(AtomicBool::new(false));
        let (first, first_waker) = counter();
        let mut holder = notification.listen();
        assert!(!wait(&mut holder, &ready, &first_waker));
        assert!(matches!(holder.key, Some(implementation::Key::Slot(_))));
        let publishing = publisher(&notification, &ready);
        let (second, second_waker) = counter();
        let mut listed = notification.listen();
        let observed = wait(&mut listed, &ready, &second_waker);
        publishing.join().unwrap();
        assert_eq!(woken(&first), 1);
        assert!(observed || woken(&second) == 1, "a publication was lost");
        assert!(poll(&mut holder, &first_waker));
    });
}

// A wait abandoned while a publication races leaves the slot usable: the next
// waiter with the same waker arms it, and is woken by the next publication.
#[test]
fn an_abandoned_wait_racing_a_publication_leaves_the_slot_usable() {
    loom::model(|| {
        let notification = Arc::new(Notification::new());
        let ready = Arc::new(AtomicBool::new(false));
        let (count, waker) = counter();
        let mut listener = notification.listen();
        assert!(!wait(&mut listener, &ready, &waker));
        let publishing = publisher(&notification, &ready);
        drop(listener);
        publishing.join().unwrap();
        let before = woken(&count);
        let mut listener = notification.listen();
        assert!(!poll(&mut listener, &waker));
        notification.notify();
        assert_eq!(woken(&count), before + 1);
        assert!(poll(&mut listener, &waker));
    });
}

// A waiter which compared the slot's waker with its own must not arm the slot
// after another waiter replaced that waker and abandoned its wait, or the
// publication would wake the other waiter's task in its place.
#[test]
fn an_abandoned_replacement_does_not_let_a_stale_comparison_arm_the_slot() {
    loom::model(|| {
        let notification = Arc::new(Notification::new());
        let ready = Arc::new(AtomicBool::new(false));
        let (count, waker) = counter();
        // The slot holds this waiter's waker from an earlier wait.
        let mut listener = notification.listen();
        assert!(!poll(&mut listener, &waker));
        notification.notify();
        assert!(poll(&mut listener, &waker));
        drop(listener);
        let other = {
            let (notification, ready) = (Arc::clone(&notification), Arc::clone(&ready));
            thread::spawn(move || {
                let (_count, waker) = counter();
                let mut listener = notification.listen();
                let _ = poll(&mut listener, &waker);
                drop(listener);
                ready.swap(true, Ordering::AcqRel);
                notification.notify();
            })
        };
        let before = woken(&count);
        let mut listener = notification.listen();
        let observed = wait(&mut listener, &ready, &waker);
        other.join().unwrap();
        assert!(observed || woken(&count) == before + 1, "a publication was lost");
    });
}
