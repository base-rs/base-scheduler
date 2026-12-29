// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::{
    Listener, Notification,
    implementation::{ARMED, GENERATION_MASK, Key, REPLACING, WAKING},
};
use std::{
    io,
    mem::ManuallyDrop,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, RawWaker, RawWakerVTable, Wake, Waker},
};

// Lists every waiter, as when a notification is waking the slot's waker: a
// sticky `WAKING` keeps waiters from the slot, and notifications from reading it.
fn force_listing(notification: &Notification) {
    notification.state.fetch_or(WAKING, Ordering::Relaxed);
}
fn index(listener: &Listener<'_>) -> usize {
    match listener.key {
        Some(Key::Listed(_, index)) => index,
        key => panic!("not listed: {key:?}"),
    }
}

#[derive(Default)]
struct Count(AtomicUsize);
impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}
fn counter() -> (Arc<Count>, Waker) {
    let count = Arc::new(Count::default());
    let waker = Waker::from(Arc::clone(&count));
    (count, waker)
}
fn pending(listener: &mut Listener<'_>, waker: &Waker) {
    assert!(listener.poll(&mut Context::from_waker(waker)).is_pending());
}
fn ready(listener: &mut Listener<'_>, waker: &Waker) {
    assert!(matches!(
        listener.poll(&mut Context::from_waker(waker)),
        Poll::Ready(Ok(()))
    ));
}

#[test]
fn broadcast_replaces_wakers_and_abandonment_only_removes_its_owner() {
    let notification = Notification::new();
    let (first, first_waker) = counter();
    let (second, second_waker) = counter();
    let (replacement, replacement_waker) = counter();
    let mut one = notification.listen();
    let mut two = notification.listen();
    let mut abandoned = notification.listen();
    pending(&mut one, &first_waker);
    pending(&mut one, &first_waker);
    pending(&mut two, &second_waker);
    pending(&mut two, &replacement_waker);
    pending(&mut abandoned, &second_waker);
    drop(abandoned);
    notification.notify();
    assert_eq!(first.0.load(Ordering::Relaxed), 1);
    assert_eq!(second.0.load(Ordering::Relaxed), 0);
    assert_eq!(replacement.0.load(Ordering::Relaxed), 1);
    ready(&mut one, &first_waker);
    ready(&mut two, &replacement_waker);
}

#[test]
fn notification_cutoff_does_not_cover_new_listeners_or_reused_slots() {
    let notification = Notification::new();
    force_listing(&notification);
    let (count, waker) = counter();
    notification.notify();
    let mut old = notification.listen();
    pending(&mut old, &waker);
    notification.notify();
    let mut new = notification.listen();
    pending(&mut new, &waker);
    assert_eq!(index(&old), index(&new));
    ready(&mut old, &waker);
    drop(old);
    // The old guard cannot remove or complete the new occupant of its slot.
    pending(&mut new, &waker);
    notification.notify();
    assert_eq!(count.0.load(Ordering::Relaxed), 2);
    ready(&mut new, &waker);
}

#[test]
fn simultaneous_notifications_deliver_each_registration_once() {
    let notification = Notification::new();
    let (count, waker) = counter();
    let mut listeners = (0..8).map(|_| notification.listen()).collect::<Vec<_>>();
    for listener in &mut listeners {
        pending(listener, &waker);
    }
    let barrier = std::sync::Barrier::new(3);
    std::thread::scope(|scope| {
        for _ in 0..3 {
            scope.spawn(|| {
                barrier.wait();
                notification.notify();
            });
        }
    });
    assert_eq!(count.0.load(Ordering::Relaxed), 8);
    for listener in &mut listeners {
        ready(listener, &waker);
    }
}

// A notification after a registered listener's lock-free check, and before its lock, clears its entry: the locked recheck finds it notified rather than its entry gone.
#[test]
fn notification_before_a_repoll_s_lock_completes_the_listener() {
    let notification = Notification::new();
    force_listing(&notification);
    let (count, waker) = counter();
    let mut listener = notification.listen();
    pending(&mut listener, &waker);
    listener.before_repoll_lock = Some(Box::new(|| notification.notify()));
    ready(&mut listener, &waker);
    assert_eq!(count.0.load(Ordering::Relaxed), 1);
}

#[test]
fn notification_during_cancellation_preserves_a_reused_slot() {
    let notification = Notification::new();
    force_listing(&notification);
    let (count, waker) = counter();
    let mut replacement = notification.listen();
    {
        let mut cancelled = notification.listen();
        pending(&mut cancelled, &waker);
        let cancelled_index = index(&cancelled);
        cancelled.before_drop_lock = Some(Box::new(|| {
            notification.notify();
            pending(&mut replacement, &waker);
            assert_eq!(index(&replacement), cancelled_index);
        }));
        drop(cancelled);
    }
    assert_eq!(count.0.load(Ordering::Relaxed), 1);
    pending(&mut replacement, &waker);
    notification.notify();
    ready(&mut replacement, &waker);
    assert_eq!(count.0.load(Ordering::Relaxed), 2);
}

#[test]
fn racing_cancellation_and_notification_leave_no_stale_waiters() {
    for listing in [false, true] {
        racing_cancellation_and_notification(listing);
    }
}
fn racing_cancellation_and_notification(listing: bool) {
    let notification = Notification::new();
    if listing {
        force_listing(&notification);
    }
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        let sender = scope.spawn(|| {
            for _ in 0..1024 {
                barrier.wait();
                notification.notify();
                barrier.wait();
            }
        });
        for _ in 0..1024 {
            let mut listener = notification.listen();
            pending(&mut listener, Waker::noop());
            barrier.wait();
            drop(listener);
            barrier.wait();
        }
        sender.join().unwrap();
    });
    assert!(
        notification
            .list
            .lock()
            .unwrap()
            .entries
            .iter()
            .all(Option::is_none)
    );
    assert_eq!(notification.state.load(Ordering::Relaxed) & ARMED, 0);
    let mut listener = notification.listen();
    pending(&mut listener, Waker::noop());
    notification.notify();
    ready(&mut listener, Waker::noop());
}

type Callback = Box<dyn FnOnce() + Send>;
struct Hook {
    notification: Arc<Notification>,
    cloned: Mutex<Option<Callback>>,
    dropped: Mutex<Option<Callback>>,
    woken: Mutex<Option<Callback>>,
    // The slot's exclusive flags, which no callback may run under. A test
    // which forces listing holds `WAKING` for good, so then only `REPLACING`.
    exclusive: usize,
}
impl Hook {
    fn new(notification: &Arc<Notification>) -> Arc<Self> {
        let forced = notification.state.load(Ordering::Relaxed) & WAKING != 0;
        Arc::new(Self {
            exclusive: if forced { REPLACING } else { REPLACING | WAKING },
            notification: Arc::clone(notification),
            cloned: Mutex::new(None),
            dropped: Mutex::new(None),
            woken: Mutex::new(None),
        })
    }
    fn invoke(&self, callback: &Mutex<Option<Callback>>) {
        assert!(
            self.notification.list.try_lock().is_ok(),
            "waker callback under notifier lock"
        );
        assert_eq!(
            self.notification.state.load(Ordering::Relaxed) & self.exclusive,
            0,
            "waker callback within the slot's exclusive use"
        );
        let callback = callback.lock().unwrap().take();
        if let Some(callback) = callback {
            callback();
        }
    }
    fn waker(self: &Arc<Self>) -> Waker {
        // SAFETY: All raw wakers own exactly one Arc reference; the vtable
        // clones, consumes, or temporarily borrows that reference as required.
        unsafe {
            Waker::from_raw(RawWaker::new(
                Arc::into_raw(Arc::clone(self)).cast(),
                &VTABLE,
            ))
        }
    }
}
unsafe fn clone_hook(data: *const ()) -> RawWaker {
    // SAFETY: The caller retains its Arc reference, which is only borrowed.
    let hook = ManuallyDrop::new(unsafe { Arc::<Hook>::from_raw(data.cast()) });
    hook.invoke(&hook.cloned);
    RawWaker::new(Arc::into_raw(Arc::clone(&hook)).cast(), &VTABLE)
}
unsafe fn wake_hook(data: *const ()) {
    // SAFETY: wake consumes this raw waker's owned Arc reference.
    let hook = unsafe { Arc::<Hook>::from_raw(data.cast()) };
    hook.invoke(&hook.woken);
}
unsafe fn wake_hook_by_ref(data: *const ()) {
    // SAFETY: wake_by_ref only borrows this raw waker's Arc reference.
    let hook = ManuallyDrop::new(unsafe { Arc::<Hook>::from_raw(data.cast()) });
    hook.invoke(&hook.woken);
}
unsafe fn drop_hook(data: *const ()) {
    // SAFETY: drop consumes this raw waker's owned Arc reference.
    let hook = unsafe { Arc::<Hook>::from_raw(data.cast()) };
    hook.invoke(&hook.dropped);
}
static VTABLE: RawWakerVTable =
    RawWakerVTable::new(clone_hook, wake_hook, wake_hook_by_ref, drop_hook);

#[test]
fn waker_clone_drop_and_wake_can_reenter_notification() {
    for listing in [false, true] {
        reentrant_waker_callbacks(listing);
    }
}
fn reentrant_waker_callbacks(listing: bool) {
    let notification = Arc::new(Notification::new());
    if listing {
        force_listing(&notification);
    }
    let hook = Hook::new(&notification);
    let waker = hook.waker();
    let mut listener = notification.listen();
    pending(&mut listener, &waker);
    // A later poll with the registered waker clones nothing, so its clone hook cannot run.
    let notify = Arc::clone(&notification);
    *hook.cloned.lock().unwrap() = Some(Box::new(move || notify.notify()));
    pending(&mut listener, &waker);
    // With another waker, the clone can publish before the locked recheck.
    let moved = Hook::new(&notification);
    let notify = Arc::clone(&notification);
    *moved.cloned.lock().unwrap() = Some(Box::new(move || notify.notify()));
    ready(&mut listener, &moved.waker());
    drop(listener);
    *hook.cloned.lock().unwrap() = None;

    // Replacing a stored waker drops the old waker after releasing the lock,
    // or after the slot's exclusive use.
    let mut listener = notification.listen();
    pending(&mut listener, &waker);
    let notify = Arc::clone(&notification);
    *hook.dropped.lock().unwrap() = Some(Box::new(move || notify.notify()));
    pending(&mut listener, Waker::noop());
    ready(&mut listener, Waker::noop());
    drop(listener);

    // Cancellation drops its stored waker outside the lock too, and outside
    // the slot's exclusive use.
    let mut listener = notification.listen();
    pending(&mut listener, &waker);
    let notify = Arc::clone(&notification);
    *hook.dropped.lock().unwrap() = Some(Box::new(move || notify.notify()));
    drop(listener);

    let mut listener = notification.listen();
    pending(&mut listener, &waker);
    let notify = Arc::clone(&notification);
    *hook.woken.lock().unwrap() = Some(Box::new(move || notify.notify()));
    notification.notify();
    ready(&mut listener, &waker);
    waker.wake_by_ref();
}

#[test]
fn id_exhaustion_preserves_live_waiters_and_rejects_registration() {
    let notification = Notification::new();
    // The reachable boundary after issuing all but the final ID.
    force_listing(&notification);
    notification.list.lock().unwrap().last_id = usize::MAX - 1;
    let (count, waker) = counter();
    let mut last = notification.listen();
    pending(&mut last, &waker);
    let mut exhausted = notification.listen();
    assert!(
        matches!(exhausted.poll(&mut Context::from_waker(&waker)), Poll::Ready(Err(error)) if error.kind() == io::ErrorKind::Other)
    );
    notification.notify();
    ready(&mut last, &waker);
    assert_eq!(count.0.load(Ordering::Relaxed), 1);
    assert!(matches!(
        exhausted.poll(&mut Context::from_waker(&waker)),
        Poll::Ready(Err(_))
    ));
}

#[test]
fn lazy_registration_checks_readiness_and_closure_after_waker_clone() {
    use super::super::{Direction, create};
    use base_scheduler::Cancellation;
    use std::{future::Future, pin::pin};
    for close in [false, true] {
        let (group, _drivers) = create(1, Cancellation::new()).unwrap();
        let Some(group) = group else { return };
        let direction = Arc::new(Direction::new());
        // The hook serves only as a waker whose clone runs a callback; its own
        // notification is unrelated to the direction's.
        let hook = Hook::new(&Arc::new(Notification::new()));
        let publish = Arc::clone(&direction);
        let owner = Arc::clone(&group);
        *hook.cloned.lock().unwrap() = Some(Box::new(move || {
            if close {
                owner.close();
            } else {
                publish.publish();
            }
        }));
        let waker = hook.waker();
        let mut waiting = pin!(direction.wait(&group));
        match waiting.as_mut().poll(&mut Context::from_waker(&waker)) {
            Poll::Ready(Ok(())) => assert!(!close),
            Poll::Ready(Err(error)) => {
                assert!(close);
                assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
            }
            Poll::Pending => panic!("publication during registration must complete the wait"),
        }
    }
}

#[test]
fn a_notified_direction_wait_completes_even_after_another_reader_clears_readiness() {
    use super::super::{Direction, create};
    use base_scheduler::Cancellation;
    use std::{future::Future, pin::pin};
    let (group, _drivers) = create(1, Cancellation::new()).unwrap();
    let Some(group) = group else { return };
    let direction = Direction::new();
    let mut first = pin!(direction.wait(&group));
    let mut second = pin!(direction.wait(&group));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(first.as_mut().poll(&mut cx).is_pending());
    assert!(second.as_mut().poll(&mut cx).is_pending());
    direction.publish();
    assert!(first.as_mut().poll(&mut cx).is_ready());
    direction.clear(direction.snapshot());
    assert!(second.as_mut().poll(&mut cx).is_ready());
    let mut later = pin!(direction.wait(&group));
    assert!(later.as_mut().poll(&mut cx).is_pending());
    direction.publish();
    assert!(later.as_mut().poll(&mut cx).is_ready());
}

#[test]
fn a_waiter_polled_again_with_the_same_waker_needs_no_clone() {
    let notification = Arc::new(Notification::new());
    let hook = Hook::new(&notification);
    let waker = hook.waker();
    // Never polled, it registers nothing.
    drop(notification.listen());
    for _ in 0..2 {
        let mut listener = notification.listen();
        pending(&mut listener, &waker);
        assert!(matches!(listener.key, Some(Key::Slot(_))));
        *hook.cloned.lock().unwrap() = Some(Box::new(|| panic!("cloned the slot's waker again")));
        pending(&mut listener, &waker);
        pending(&mut listener, &waker);
        *hook.cloned.lock().unwrap() = None;
        notification.notify();
        ready(&mut listener, &waker);
    }
}

#[test]
fn a_notification_while_replacing_the_slot_s_waker_completes_the_poll_without_a_wake() {
    let notification = Notification::new();
    let (first, first_waker) = counter();
    let (second, second_waker) = counter();
    let mut listener = notification.listen();
    listener.before_replaced = Some(Box::new(|| notification.notify()));
    ready(&mut listener, &first_waker);
    drop(listener);
    assert_eq!(first.0.load(Ordering::Relaxed), 0);
    // Likewise when a registered waiter replaces its waker.
    let mut listener = notification.listen();
    pending(&mut listener, &first_waker);
    listener.before_replaced = Some(Box::new(|| notification.notify()));
    ready(&mut listener, &second_waker);
    assert_eq!(first.0.load(Ordering::Relaxed) + second.0.load(Ordering::Relaxed), 0);
    // The slot is free again, and holds the second waker.
    let mut listener = notification.listen();
    pending(&mut listener, &second_waker);
    notification.notify();
    assert_eq!(second.0.load(Ordering::Relaxed), 1);
    ready(&mut listener, &second_waker);
}

#[test]
fn a_waiter_registering_from_the_slot_s_wake_finds_the_slot_free() {
    let notification = Arc::new(Notification::new());
    let hook = Hook::new(&notification);
    let waker = hook.waker();
    let mut listener = notification.listen();
    pending(&mut listener, &waker);
    let (count, other) = counter();
    let reentrant = Arc::clone(&notification);
    let (sender, receiver) = std::sync::mpsc::channel();
    *hook.woken.lock().unwrap() = Some(Box::new(move || {
        assert_eq!(reentrant.state.load(Ordering::Relaxed) & (ARMED | REPLACING | WAKING), 0);
        let mut listener = reentrant.listen();
        pending(&mut listener, &other);
        sender.send(listener.key).unwrap();
        // Leaked to stay registered for the next notification.
        std::mem::forget(listener);
    }));
    notification.notify();
    assert!(matches!(receiver.recv().unwrap(), Some(Key::Slot(_))));
    ready(&mut listener, &waker);
    notification.notify();
    assert_eq!(count.0.load(Ordering::Relaxed), 1);
}

#[test]
fn a_listed_registration_reuses_an_abandoned_entry() {
    let notification = Notification::new();
    let (count, waker) = counter();
    let mut holder = notification.listen();
    pending(&mut holder, &waker);
    let mut abandoned = notification.listen();
    pending(&mut abandoned, &waker);
    let mut kept = notification.listen();
    pending(&mut kept, &waker);
    let reused = index(&abandoned);
    drop(abandoned);
    let mut listener = notification.listen();
    pending(&mut listener, &waker);
    assert_eq!(index(&listener), reused);
    assert_ne!(index(&kept), reused);
    notification.notify();
    assert_eq!(count.0.load(Ordering::Relaxed), 3);
    for listener in [&mut holder, &mut kept, &mut listener] {
        ready(listener, &waker);
    }
}

#[test]
fn an_abandoned_wait_releases_its_waker() {
    for listing in [false, true] {
        let notification = Notification::new();
        if listing {
            force_listing(&notification);
        }
        let (count, waker) = counter();
        let mut listener = notification.listen();
        pending(&mut listener, &waker);
        assert_eq!(Arc::strong_count(&count), 3);
        drop(listener);
        assert_eq!(Arc::strong_count(&count), 2);
        // The slot is free and empty: the next wait clones its waker again.
        let mut listener = notification.listen();
        pending(&mut listener, &waker);
        assert_eq!(Arc::strong_count(&count), 3);
        notification.notify();
        ready(&mut listener, &waker);
    }
}

#[test]
fn a_completed_wait_releases_its_waker() {
    for listing in [false, true] {
        let notification = Notification::new();
        if listing {
            force_listing(&notification);
        }
        let (count, waker) = counter();
        let mut listener = notification.listen();
        pending(&mut listener, &waker);
        assert_eq!(Arc::strong_count(&count), 3);
        notification.notify();
        assert_eq!(count.0.load(Ordering::Relaxed), 1);
        // Woken by value: nothing holds the waker once the wait completes,
        // before its listener is polled or dropped.
        assert_eq!(Arc::strong_count(&count), 2);
        ready(&mut listener, &waker);
        drop(listener);
        assert_eq!(Arc::strong_count(&count), 2);
    }
}

#[test]
fn a_notification_while_replacing_leaves_the_slot_empty() {
    let notification = Notification::new();
    let (count, waker) = counter();
    let mut listener = notification.listen();
    listener.before_replaced = Some(Box::new(|| notification.notify()));
    ready(&mut listener, &waker);
    assert_eq!(Arc::strong_count(&count), 2);
    drop(listener);
    assert_eq!(Arc::strong_count(&count), 2);
}

// A slot listener whose key names the current generation, as one kept
// through a wrapped generation would, polled or dropped while the slot's
// waiter replaces its waker: the slot stays that waiter's, so the
// notification wakes its new waker, and nothing keeps a waker afterwards.
#[test]
fn a_listener_with_a_wrapped_generation_never_shares_the_slot() {
    for abandon in [false, true] {
        let notification = Notification::new();
        let (first, first_waker) = counter();
        let (second, second_waker) = counter();
        let (stale_count, stale_waker) = counter();
        let mut listener = notification.listen();
        pending(&mut listener, &first_waker);
        let mut stale = notification.listen();
        stale.key = Some(Key::Slot(
            notification.state.load(Ordering::Relaxed) & GENERATION_MASK,
        ));
        listener.before_replaced = Some(Box::new(move || {
            // The slot is busy, so the stale listener takes its wait as
            // completed, and its drop leaves the slot alone.
            if !abandon {
                ready(&mut stale, &stale_waker);
            }
            drop(stale);
        }));
        pending(&mut listener, &second_waker);
        notification.notify();
        assert_eq!(
            [&first, &second, &stale_count].map(|count| count.0.load(Ordering::Relaxed)),
            [0, 1, 0]
        );
        ready(&mut listener, &second_waker);
        drop((listener, first_waker, second_waker));
        for count in [&first, &second, &stale_count] {
            assert_eq!(Arc::strong_count(count), 1);
        }
    }
}
