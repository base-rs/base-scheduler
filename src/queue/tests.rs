// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// The queue's races, made deterministic: a hook at a point of a send, wake or
// park stands in for another thread getting there first, and wakers that run
// test code when woken or cloned stand in for executors that poll or drop the
// queue from within a wake.

use super::shared::race::{self, Point};
use super::shared::{PARKED, WAKE_AGAIN, WAKING};
use crate::{
    Cancellation, QueueReceiver, QueueSendError, QueueSender, QueueTrySendError, bounded_queue,
};
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};

// A waker that counts its wakes, and runs a hook on a wake or a clone. Every
// waker made for one `Hooks` shares a static vtable, so that `will_wake` holds
// for its clones.
#[derive(Default)]
struct Hooks {
    wakes: AtomicUsize,
    clones: AtomicUsize,
    on_wake: Mutex<Option<Box<dyn FnMut() + Send>>>,
    on_clone: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Hooks {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn waker(self: &Arc<Self>) -> Waker {
        // SAFETY: The raw waker owns a count of the `Arc`, as the vtable expects.
        unsafe { Waker::from_raw(raw(Arc::into_raw(Arc::clone(self)))) }
    }

    fn wakes(&self) -> usize {
        self.wakes.load(Ordering::SeqCst)
    }

    fn on_wake(&self, hook: impl FnMut() + Send + 'static) {
        *self.on_wake.lock().unwrap() = Some(Box::new(hook));
    }

    // Drop the wake hook, which may hold this waker's clones.
    fn clear(&self) {
        drop(self.on_wake.lock().unwrap().take());
    }

    fn on_clone(&self, hook: impl FnOnce() + Send + 'static) {
        *self.on_clone.lock().unwrap() = Some(Box::new(hook));
    }

    fn woken(&self) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
        // Taken out while it runs, so that it may wake this waker again.
        let hook = self.on_wake.lock().unwrap().take();
        if let Some(mut hook) = hook {
            hook();
            self.on_wake.lock().unwrap().get_or_insert(hook);
        }
    }
}

static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake_by_ref, drop_waker);

fn raw(hooks: *const Hooks) -> RawWaker {
    RawWaker::new(hooks.cast(), &VTABLE)
}

unsafe fn clone(data: *const ()) -> RawWaker {
    // SAFETY: `data` is a counted `Arc<Hooks>`.
    let hooks = unsafe { &*data.cast::<Hooks>() };
    hooks.clones.fetch_add(1, Ordering::SeqCst);
    let hook = hooks.on_clone.lock().unwrap().take();
    if let Some(hook) = hook {
        hook();
    }
    // SAFETY: As above.
    unsafe { Arc::increment_strong_count(data.cast::<Hooks>()) };
    raw(data.cast())
}

unsafe fn wake(data: *const ()) {
    // SAFETY: As for `clone`; this consumes the count.
    let hooks = unsafe { Arc::from_raw(data.cast::<Hooks>()) };
    hooks.woken();
}

unsafe fn wake_by_ref(data: *const ()) {
    // SAFETY: As for `clone`.
    unsafe { &*data.cast::<Hooks>() }.woken();
}

unsafe fn drop_waker(data: *const ()) {
    // SAFETY: As for `wake`.
    drop(unsafe { Arc::from_raw(data.cast::<Hooks>()) });
}

fn state<T>(receiver: &QueueReceiver<T>) -> usize {
    receiver.shared.control().state.load(Ordering::SeqCst)
}

fn received<T>(receiver: &mut QueueReceiver<T>) -> Vec<T> {
    let mut values = Vec::new();
    receiver.try_receive(usize::MAX, |value| values.push(value));
    values
}

// Poll `receiver` once through `waker`, collecting what it takes.
fn poll_receive<T>(
    receiver: &mut QueueReceiver<T>,
    waker: &Waker,
    values: &mut Vec<T>,
) -> Poll<usize> {
    receiver.poll_receive(&mut Context::from_waker(waker), usize::MAX, |value| {
        values.push(value)
    })
}

// A receiver shared with hooks, which may run on any thread.
type Shared<T> = Arc<Mutex<Option<QueueReceiver<T>>>>;

fn shared<T>(receiver: QueueReceiver<T>) -> Shared<T> {
    Arc::new(Mutex::new(Some(receiver)))
}

#[test]
fn a_send_that_finds_its_position_taken_looks_again() {
    let (sender, mut receiver) = bounded_queue(4);
    let other = sender.clone();
    // Another sender publishes at the tail this send read, before it reads the
    // slot's stamp.
    race::on(Point::Stamp, move || other.try_send(1).unwrap());
    sender.try_send(2).unwrap();
    assert_eq!(received(&mut receiver), [1, 2]);
}

#[test]
fn a_send_that_loses_its_claim_takes_the_next_position() {
    let (sender, mut receiver) = bounded_queue(4);
    let other = sender.clone();
    race::on(Point::Claim, move || other.try_send(1).unwrap());
    sender.try_send(2).unwrap();
    assert_eq!(received(&mut receiver), [1, 2]);
}

#[test]
fn a_value_published_as_the_receiver_parks_is_found_on_its_second_look() {
    let (sender, mut receiver) = bounded_queue(4);
    let hooks = Hooks::new();
    race::on(Point::Parked, move || sender.try_send(5).unwrap());
    let mut values = Vec::new();
    assert_eq!(
        poll_receive(&mut receiver, &hooks.waker(), &mut values),
        Poll::Ready(1)
    );
    assert_eq!(values, [5]);
    // The sender found it parked, and woke it once, needlessly.
    assert_eq!(hooks.wakes(), 1);
    assert_eq!(state(&receiver) & (PARKED | WAKING), 0);
}

#[test]
fn a_receiver_that_parks_again_while_it_is_woken_stays_parked() {
    let (sender, receiver) = bounded_queue(4);
    let hooks = Hooks::new();
    let waker = hooks.waker();
    let receiver = shared(receiver);
    let mut values = Vec::new();
    assert!(
        poll_receive(
            receiver.lock().unwrap().as_mut().unwrap(),
            &waker,
            &mut values
        )
        .is_pending()
    );
    // Its wake polls it at once, as an executor on another thread may: it
    // takes the value, then parks again with the same waker, while the sender
    // still holds the wake.
    let polled = Arc::clone(&receiver);
    let again = waker.clone();
    let hooked = Arc::clone(&hooks);
    hooks.on_wake(move || {
        if hooked.wakes() != 1 {
            return;
        }
        let mut values = Vec::new();
        let mut receiver = polled.lock().unwrap();
        let receiver = receiver.as_mut().unwrap();
        assert_eq!(poll_receive(receiver, &again, &mut values), Poll::Ready(1));
        assert!(poll_receive(receiver, &again, &mut values).is_pending());
        assert_eq!(state(receiver) & (PARKED | WAKING), PARKED | WAKING);
    });
    sender.try_send(1).unwrap();
    // The value it published was there for the second park's look, so it
    // left the receiver parked.
    assert_eq!(hooks.wakes(), 1);
    assert_eq!(
        state(receiver.lock().unwrap().as_ref().unwrap()) & (PARKED | WAKING),
        PARKED
    );
    // The next value wakes it.
    sender.try_send(2).unwrap();
    assert_eq!(hooks.wakes(), 2);
    assert_eq!(
        state(receiver.lock().unwrap().as_ref().unwrap()) & (PARKED | WAKING),
        0
    );
    hooks.clear();
}

#[test]
fn a_send_left_to_the_waking_sender_wakes_the_receiver_again() {
    let (sender, receiver) = bounded_queue(4);
    let other = sender.clone();
    let hooks = Hooks::new();
    let waker = hooks.waker();
    let receiver = shared(receiver);
    let mut values = Vec::new();
    assert!(
        poll_receive(
            receiver.lock().unwrap().as_mut().unwrap(),
            &waker,
            &mut values
        )
        .is_pending()
    );
    // Its wake polls it at once, and it parks again; then another sender
    // publishes, finds it parked and the first sender waking it, and leaves
    // the wake to that sender.
    let polled = Arc::clone(&receiver);
    let again = waker.clone();
    let hooked = Arc::clone(&hooks);
    hooks.on_wake(move || {
        if hooked.wakes() != 1 {
            return;
        }
        let mut values = Vec::new();
        let mut receiver = polled.lock().unwrap();
        let receiver = receiver.as_mut().unwrap();
        assert_eq!(poll_receive(receiver, &again, &mut values), Poll::Ready(1));
        assert!(poll_receive(receiver, &again, &mut values).is_pending());
        other.try_send(2).unwrap();
        assert_eq!(
            state(receiver) & (PARKED | WAKING | WAKE_AGAIN),
            PARKED | WAKING | WAKE_AGAIN
        );
    });
    sender.try_send(1).unwrap();
    assert_eq!(hooks.wakes(), 2);
    let mut receiver = receiver.lock().unwrap();
    let receiver = receiver.as_mut().unwrap();
    assert_eq!(state(receiver) & (PARKED | WAKING | WAKE_AGAIN), 0);
    assert_eq!(poll_receive(receiver, &waker, &mut values), Poll::Ready(1));
    assert_eq!(values, [2]);
    hooks.clear();
}

#[test]
fn a_receiver_polled_by_another_task_while_it_is_woken_wakes_that_task() {
    let (sender, receiver) = bounded_queue(4);
    let first = Hooks::new();
    let second = Hooks::new();
    let receiver = shared(receiver);
    let mut values = Vec::new();
    assert!(
        poll_receive(
            receiver.lock().unwrap().as_mut().unwrap(),
            &first.waker(),
            &mut values
        )
        .is_pending()
    );
    let polled = Arc::clone(&receiver);
    let other = second.waker();
    first.on_wake(move || {
        let mut values = Vec::new();
        let mut receiver = polled.lock().unwrap();
        let receiver = receiver.as_mut().unwrap();
        assert_eq!(poll_receive(receiver, &other, &mut values), Poll::Ready(1));
        // The stored waker is the first task's, which the sender is waking,
        // so this one cannot be stored: it is woken to look again.
        assert!(poll_receive(receiver, &other, &mut values).is_pending());
    });
    sender.try_send(1).unwrap();
    assert_eq!(first.wakes(), 1);
    assert_eq!(second.wakes(), 1);
    // Once the wake is over, the second task parks.
    let mut receiver = receiver.lock().unwrap();
    let receiver = receiver.as_mut().unwrap();
    assert!(poll_receive(receiver, &second.waker(), &mut values).is_pending());
    sender.try_send(2).unwrap();
    assert_eq!(second.wakes(), 2);
    assert_eq!(first.wakes(), 1);
    first.clear();
}

#[test]
fn a_receiver_dropped_while_it_is_woken_leaves_the_waker_to_the_ring() {
    let (sender, receiver) = bounded_queue(4);
    let hooks = Hooks::new();
    let receiver = shared(receiver);
    let mut values = Vec::new();
    assert!(
        poll_receive(
            receiver.lock().unwrap().as_mut().unwrap(),
            &hooks.waker(),
            &mut values
        )
        .is_pending()
    );
    let dropped = Arc::clone(&receiver);
    hooks.on_wake(move || drop(dropped.lock().unwrap().take()));
    sender.try_send(1).unwrap();
    assert!(receiver.lock().unwrap().is_none());
    assert!(sender.is_closed());
    assert_eq!(hooks.wakes(), 1);
    // The ring holds the last count of the waker until it goes.
    assert_eq!(Arc::strong_count(&hooks), 2);
    drop(sender);
    assert_eq!(Arc::strong_count(&hooks), 1);
}

// Counts its drops.
struct Counted(Arc<AtomicUsize>);

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn a_value_sent_as_the_receiver_goes_is_dropped_with_the_ring() {
    let drops = Arc::new(AtomicUsize::new(0));
    let (sender, receiver) = bounded_queue(2);
    // The receiver goes after the send checked for it, and before it claims.
    let mut receiver = Some(receiver);
    let dropped = Mutex::new(receiver.take());
    race::on(Point::Stamp, move || drop(dropped.lock().unwrap().take()));
    assert!(sender.try_send(Counted(Arc::clone(&drops))).is_ok());
    assert!(sender.is_closed());
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(sender);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn a_dropping_receiver_makes_no_room_for_a_send_racing_it() {
    let drops = Arc::new(AtomicUsize::new(0));
    let (sender, receiver) = bounded_queue(2);
    for _ in 0..2 {
        sender.try_send(Counted(Arc::clone(&drops))).unwrap();
    }
    // The receiver goes, dropping what is queued, after the send checked for
    // it and before it reads the tail's stamp: the slots it emptied are a lap
    // behind, still full to senders.
    let dropped = Mutex::new(Some(receiver));
    race::on(Point::Stamp, move || drop(dropped.lock().unwrap().take()));
    assert!(matches!(
        sender.try_send(Counted(Arc::clone(&drops))),
        Err(QueueTrySendError::Full(_))
    ));
    // Nothing stays in the ring.
    assert_eq!(drops.load(Ordering::SeqCst), 3);
    assert!(sender.is_closed());
}

// Poll a send once through `waker`.
fn poll_send<F: Future>(send: std::pin::Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
    send.poll(&mut Context::from_waker(waker))
}

#[test]
fn a_send_notified_while_it_clones_a_new_waker_takes_the_room() {
    let (sender, receiver) = bounded_queue(1);
    sender.try_send(0).unwrap();
    let receiver = shared(receiver);
    let first = Hooks::new();
    let second = Hooks::new();
    let never = Cancellation::never();
    let mut send = pin!(sender.send(1, &never));
    assert!(poll_send(send.as_mut(), &first.waker()).is_pending());
    // Polled through another waker, whose clone, made outside the lock, races
    // a drain that takes the send off the list.
    let drained = Arc::clone(&receiver);
    second.on_clone(move || {
        let mut receiver = drained.lock().unwrap();
        assert_eq!(received(receiver.as_mut().unwrap()), [0]);
    });
    assert_eq!(
        poll_send(send.as_mut(), &second.waker()),
        Poll::Ready(Ok(()))
    );
    // The drain took the first waker, and woke it.
    assert_eq!(first.wakes(), 1);
    assert_eq!(received(receiver.lock().unwrap().as_mut().unwrap()), [1]);
}

#[test]
fn a_send_whose_receiver_goes_as_it_lists_itself_returns_its_value() {
    let (sender, receiver) = bounded_queue(1);
    sender.try_send(0).unwrap();
    let hooks = Hooks::new();
    let mut receiver = Some(receiver);
    let dropped = Mutex::new(receiver.take());
    // The receiver goes while the send clones its waker to list itself.
    hooks.on_clone(move || drop(dropped.lock().unwrap().take()));
    let never = Cancellation::never();
    let mut send = pin!(sender.send(1, &never));
    assert!(matches!(
        poll_send(send.as_mut(), &hooks.waker()),
        Poll::Ready(Err(QueueSendError::Closed(1)))
    ));
}

#[test]
fn a_send_that_finds_room_once_listed_takes_itself_off() {
    let (sender, receiver) = bounded_queue(1);
    sender.try_send(0).unwrap();
    let hooks = Hooks::new();
    let receiver = shared(receiver);
    // The room is made after the send last looked, before it lists itself.
    let drained = Arc::clone(&receiver);
    hooks.on_clone(move || {
        assert_eq!(received(drained.lock().unwrap().as_mut().unwrap()), [0]);
    });
    let never = Cancellation::never();
    let mut send = pin!(sender.send(1, &never));
    assert_eq!(
        poll_send(send.as_mut(), &hooks.waker()),
        Poll::Ready(Ok(()))
    );
    let receiver = receiver.lock().unwrap();
    let registry = &receiver.as_ref().unwrap().shared.control().registry;
    assert!(!registry.is_room_awaited());
}

#[test]
fn a_send_notified_after_listing_itself_passes_the_notification_on() {
    let (sender, receiver) = bounded_queue(1);
    sender.try_send(0).unwrap();
    let hooks = Hooks::new();
    let receiver = shared(receiver);
    let drained = Arc::clone(&receiver);
    // Its look after listing itself: a drain makes room, and takes it off the
    // list, before it reads the tail's stamp.
    hooks.on_clone(move || {
        race::on(Point::Stamp, move || {
            assert_eq!(received(drained.lock().unwrap().as_mut().unwrap()), [0]);
        });
    });
    let never = Cancellation::never();
    let mut send = pin!(sender.send(1, &never));
    assert_eq!(
        poll_send(send.as_mut(), &hooks.waker()),
        Poll::Ready(Ok(()))
    );
    // Woken by the drain, needlessly, and passing the notification on to
    // nobody.
    assert_eq!(hooks.wakes(), 1);
    let mut receiver = receiver.lock().unwrap();
    let receiver = receiver.as_mut().unwrap();
    assert!(!receiver.shared.control().registry.is_room_awaited());
    assert_eq!(received(receiver), [1]);
}

#[test]
fn a_notification_spent_on_another_slot_wakes_the_send_behind() {
    type Send = Pin<Box<dyn Future<Output = Result<(), QueueSendError<u32>>> + std::marker::Send>>;
    let (sender, receiver) = bounded_queue::<u32>(2);
    // Borrowed for `'static` by the hooks, and freed at the end through these.
    let (sender_box, never_box) = (
        Box::into_raw(Box::new(sender)),
        Box::into_raw(Box::new(Cancellation::never())),
    );
    // SAFETY: Both stay allocated until the end, after the sends that borrow
    // them are dropped.
    let (sender, never): (&'static QueueSender<u32>, &'static Cancellation) =
        unsafe { (&*sender_box, &*never_box) };
    let receiver_hooks = Hooks::new();
    let mut receiver = receiver;
    let mut values = Vec::new();
    // Store the receiver's waker, so that a hook can run on a send's wake.
    assert!(poll_receive(&mut receiver, &receiver_hooks.waker(), &mut values).is_pending());
    sender.try_send(0).unwrap();
    sender.try_send(1).unwrap();
    let receiver = shared(receiver);
    let first = Hooks::new();
    let second = Hooks::new();
    let behind: Arc<Mutex<Send>> = Arc::new(Mutex::new(Box::pin(sender.send(20, never))));
    // The first send has found the queue full; before it lists itself, a
    // drain frees slot 0 with nobody listed, and the receiver parks again.
    let drained = Arc::clone(&receiver);
    first.on_clone(move || {
        let mut receiver = drained.lock().unwrap();
        let receiver = receiver.as_mut().unwrap();
        assert_eq!(receiver.try_receive(1, drop), 1);
        receiver
            .shared
            .control()
            .state
            .fetch_or(PARKED, Ordering::SeqCst);
    });
    // Listed, it takes slot 0; before it takes itself off the list, the
    // second send lists itself, and a drain frees slot 1, notifying the
    // oldest wait, the first.
    let polled = Arc::clone(&behind);
    let waker = second.waker();
    let drained = Arc::clone(&receiver);
    let once = Arc::new(AtomicUsize::new(0));
    receiver_hooks.on_wake(move || {
        if once.fetch_add(1, Ordering::SeqCst) != 0 {
            return;
        }
        let mut context = Context::from_waker(&waker);
        assert!(
            polled
                .lock()
                .unwrap()
                .as_mut()
                .poll(&mut context)
                .is_pending()
        );
        let mut receiver = drained.lock().unwrap();
        assert_eq!(receiver.as_mut().unwrap().try_receive(1, drop), 1);
    });
    let mut send: Send = Box::pin(sender.send(10, never));
    assert!(matches!(
        send.as_mut().poll(&mut Context::from_waker(&first.waker())),
        Poll::Ready(Ok(()))
    ));
    assert_eq!(first.wakes(), 1);
    // The first passed the notification for slot 1 on to the second, which
    // takes it.
    assert_eq!(second.wakes(), 1);
    let waker = second.waker();
    let mut context = Context::from_waker(&waker);
    assert!(matches!(
        behind.lock().unwrap().as_mut().poll(&mut context),
        Poll::Ready(Ok(()))
    ));
    receiver_hooks.clear();
    {
        let mut receiver = receiver.lock().unwrap();
        let receiver = receiver.as_mut().unwrap();
        assert!(!receiver.shared.control().registry.is_room_awaited());
        assert_eq!(received(receiver), [10, 20]);
    }
    // Free the sender and the cancellation, once nothing borrows them.
    drop(send);
    drop(Arc::into_inner(behind).expect("the hook that polled the send is gone"));
    // SAFETY: Made by `Box::into_raw` above, and no longer borrowed.
    unsafe {
        drop(Box::from_raw(sender_box));
        drop(Box::from_raw(never_box));
    }
}

#[test]
fn a_woken_send_whose_room_is_taken_keeps_its_place() {
    let (sender, mut receiver) = bounded_queue(1);
    sender.try_send(0).unwrap();
    let first = Hooks::new();
    let second = Hooks::new();
    let never = Cancellation::never();
    let mut oldest = pin!(sender.send(1, &never));
    let mut behind = pin!(sender.send(2, &never));
    assert!(poll_send(oldest.as_mut(), &first.waker()).is_pending());
    assert!(poll_send(behind.as_mut(), &second.waker()).is_pending());
    // The drain wakes the oldest send, and a send that had not waited takes
    // the slot before it runs.
    assert_eq!(received(&mut receiver), [0]);
    assert_eq!((first.wakes(), second.wakes()), (1, 0));
    sender.try_send(3).unwrap();
    assert!(poll_send(oldest.as_mut(), &first.waker()).is_pending());
    // The oldest send is still first: the next drain wakes it, not the one
    // behind.
    assert_eq!(received(&mut receiver), [3]);
    assert_eq!((first.wakes(), second.wakes()), (2, 0));
    assert_eq!(
        poll_send(oldest.as_mut(), &first.waker()),
        Poll::Ready(Ok(()))
    );
    assert_eq!(received(&mut receiver), [1]);
    assert_eq!(second.wakes(), 1);
    assert_eq!(
        poll_send(behind.as_mut(), &second.waker()),
        Poll::Ready(Ok(()))
    );
    assert_eq!(received(&mut receiver), [2]);
}

#[test]
fn a_wait_leaves_from_behind_another_and_rejoins_an_empty_list() {
    let (sender, mut receiver) = bounded_queue(1);
    sender.try_send(0).unwrap();
    let first = Hooks::new();
    let second = Hooks::new();
    let never = Cancellation::never();
    let mut oldest = pin!(sender.send(1, &never));
    let mut behind = Box::pin(sender.send(2, &never));
    assert!(poll_send(oldest.as_mut(), &first.waker()).is_pending());
    assert!(poll_send(behind.as_mut(), &second.waker()).is_pending());
    // Dropped while listed behind the oldest, it unlinks itself as the tail.
    drop(behind);
    assert_eq!(received(&mut receiver), [0]);
    assert_eq!((first.wakes(), second.wakes()), (1, 0));
    // Woken, its room taken, and listed again on its own.
    sender.try_send(3).unwrap();
    assert!(poll_send(oldest.as_mut(), &first.waker()).is_pending());
    assert_eq!(received(&mut receiver), [3]);
    assert_eq!(first.wakes(), 2);
    assert_eq!(
        poll_send(oldest.as_mut(), &first.waker()),
        Poll::Ready(Ok(()))
    );
    assert!(!receiver.shared.control().registry.is_room_awaited());
    assert_eq!(received(&mut receiver), [1]);
}

#[test]
fn a_wait_listed_after_one_that_rejoined_an_empty_list_waits_behind_it() {
    let (sender, mut receiver) = bounded_queue(1);
    sender.try_send(0).unwrap();
    let first = Hooks::new();
    let second = Hooks::new();
    let never = Cancellation::never();
    let mut oldest = pin!(sender.send(1, &never));
    assert!(poll_send(oldest.as_mut(), &first.waker()).is_pending());
    assert_eq!(received(&mut receiver), [0]);
    sender.try_send(3).unwrap();
    // Alone on the list again, and then a send listed behind it.
    assert!(poll_send(oldest.as_mut(), &first.waker()).is_pending());
    let mut behind = pin!(sender.send(2, &never));
    assert!(poll_send(behind.as_mut(), &second.waker()).is_pending());
    assert_eq!(received(&mut receiver), [3]);
    assert_eq!((first.wakes(), second.wakes()), (2, 0));
    assert_eq!(
        poll_send(oldest.as_mut(), &first.waker()),
        Poll::Ready(Ok(()))
    );
    assert_eq!(received(&mut receiver), [1]);
    assert_eq!(second.wakes(), 1);
    assert_eq!(
        poll_send(behind.as_mut(), &second.waker()),
        Poll::Ready(Ok(()))
    );
    assert_eq!(received(&mut receiver), [2]);
}

#[test]
fn a_woken_send_listing_again_goes_between_older_and_younger_waits() {
    let (sender, mut receiver) = bounded_queue(2);
    sender.try_send(0).unwrap();
    sender.try_send(0).unwrap();
    let first = Hooks::new();
    let second = Hooks::new();
    let third = Hooks::new();
    let never = Cancellation::never();
    let mut oldest = pin!(sender.send(1, &never));
    let mut middle = pin!(sender.send(2, &never));
    let mut youngest = pin!(sender.send(5, &never));
    assert!(poll_send(oldest.as_mut(), &first.waker()).is_pending());
    assert!(poll_send(middle.as_mut(), &second.waker()).is_pending());
    assert!(poll_send(youngest.as_mut(), &third.waker()).is_pending());
    // One drain wakes the two oldest, and two sends that had not waited take
    // both slots.
    assert_eq!(received(&mut receiver), [0, 0]);
    assert_eq!((first.wakes(), second.wakes(), third.wakes()), (1, 1, 0));
    sender.try_send(3).unwrap();
    sender.try_send(4).unwrap();
    // The oldest lists itself again at the front, and the middle one between
    // it and the youngest.
    assert!(poll_send(oldest.as_mut(), &first.waker()).is_pending());
    assert!(poll_send(middle.as_mut(), &second.waker()).is_pending());
    assert_eq!(receiver.try_receive(1, drop), 1);
    assert_eq!((first.wakes(), second.wakes(), third.wakes()), (2, 1, 0));
    assert_eq!(
        poll_send(oldest.as_mut(), &first.waker()),
        Poll::Ready(Ok(()))
    );
    assert_eq!(receiver.try_receive(1, drop), 1);
    assert_eq!((first.wakes(), second.wakes(), third.wakes()), (2, 2, 0));
    assert_eq!(
        poll_send(middle.as_mut(), &second.waker()),
        Poll::Ready(Ok(()))
    );
    assert_eq!(received(&mut receiver), [1, 2]);
    assert_eq!(third.wakes(), 1);
    assert_eq!(
        poll_send(youngest.as_mut(), &third.waker()),
        Poll::Ready(Ok(()))
    );
    assert_eq!(received(&mut receiver), [5]);
}

#[test]
fn woken_sends_whose_room_is_taken_keep_their_order() {
    // The younger listing itself again first, and then the oldest.
    for younger_first in [true, false] {
        let (sender, mut receiver) = bounded_queue(2);
        sender.try_send(0).unwrap();
        sender.try_send(0).unwrap();
        let first = Hooks::new();
        let second = Hooks::new();
        let never = Cancellation::never();
        let mut oldest = pin!(sender.send(1, &never));
        let mut behind = pin!(sender.send(2, &never));
        assert!(poll_send(oldest.as_mut(), &first.waker()).is_pending());
        assert!(poll_send(behind.as_mut(), &second.waker()).is_pending());
        // One drain wakes both, and two sends that had not waited take both
        // slots before either runs.
        assert_eq!(received(&mut receiver), [0, 0]);
        assert_eq!((first.wakes(), second.wakes()), (1, 1));
        sender.try_send(3).unwrap();
        sender.try_send(4).unwrap();
        if younger_first {
            assert!(poll_send(behind.as_mut(), &second.waker()).is_pending());
        }
        assert!(poll_send(oldest.as_mut(), &first.waker()).is_pending());
        if !younger_first {
            assert!(poll_send(behind.as_mut(), &second.waker()).is_pending());
        }
        // A slot at a time, the oldest first.
        assert_eq!(receiver.try_receive(1, drop), 1);
        assert_eq!((first.wakes(), second.wakes()), (2, 1), "{younger_first}");
        assert_eq!(
            poll_send(oldest.as_mut(), &first.waker()),
            Poll::Ready(Ok(()))
        );
        assert_eq!(receiver.try_receive(1, drop), 1);
        assert_eq!((first.wakes(), second.wakes()), (2, 2), "{younger_first}");
        assert_eq!(
            poll_send(behind.as_mut(), &second.waker()),
            Poll::Ready(Ok(()))
        );
        assert_eq!(received(&mut receiver), [1, 2]);
    }
}

#[test]
fn a_notified_send_dropped_unsent_passes_the_room_on() {
    let (sender, mut receiver) = bounded_queue(1);
    sender.try_send(0).unwrap();
    let first = Hooks::new();
    let second = Hooks::new();
    let never = Cancellation::never();
    let mut dropped = Box::pin(sender.send(1, &never));
    let mut waiting = pin!(sender.send(2, &never));
    assert!(poll_send(dropped.as_mut(), &first.waker()).is_pending());
    assert!(poll_send(waiting.as_mut(), &second.waker()).is_pending());
    // The drain notifies the oldest send, which is dropped without trying.
    assert_eq!(received(&mut receiver), [0]);
    assert_eq!((first.wakes(), second.wakes()), (1, 0));
    drop(dropped);
    assert_eq!(second.wakes(), 1);
    assert_eq!(
        poll_send(waiting.as_mut(), &second.waker()),
        Poll::Ready(Ok(()))
    );
    assert_eq!(received(&mut receiver), [2]);
}

#[test]
fn drains_and_closes_wake_more_waits_than_a_batch_holds() {
    const SENDS: usize = 40;
    let (sender, mut receiver) = bounded_queue(SENDS);
    for value in 0..SENDS {
        sender.try_send(value).unwrap();
    }
    let hooks = Hooks::new();
    let waker = hooks.waker();
    let never = Cancellation::never();
    let mut sends: Vec<_> = (0..2 * SENDS)
        .map(|value| Box::pin(sender.send(value, &never)))
        .collect();
    for send in &mut sends {
        assert!(poll_send(send.as_mut(), &waker).is_pending());
    }
    // One drain frees every slot, and wakes as many sends.
    assert_eq!(received(&mut receiver).len(), SENDS);
    assert_eq!(hooks.wakes(), SENDS);
    // The receiver going wakes the rest.
    drop(receiver);
    assert_eq!(hooks.wakes(), 2 * SENDS);
    for (index, send) in sends.iter_mut().enumerate() {
        match poll_send(send.as_mut(), &waker) {
            Poll::Ready(Err(QueueSendError::Closed(value))) => assert_eq!(value, index),
            other => panic!("send {index}: {other:?}"),
        }
    }
}

#[test]
fn a_waiting_send_polled_again_with_its_waker_stays_listed() {
    let (sender, mut receiver) = bounded_queue(1);
    sender.try_send(0).unwrap();
    let hooks = Hooks::new();
    let waker = hooks.waker();
    let never = Cancellation::never();
    let mut send = pin!(sender.send(1, &never));
    assert!(poll_send(send.as_mut(), &waker).is_pending());
    let clones = hooks.clones.load(Ordering::SeqCst);
    assert!(poll_send(send.as_mut(), &waker).is_pending());
    // The same waker, so nothing was cloned.
    assert_eq!(hooks.clones.load(Ordering::SeqCst), clones);
    // Another waker replaces it.
    let other = Hooks::new();
    assert!(poll_send(send.as_mut(), &other.waker()).is_pending());
    assert_eq!(received(&mut receiver), [0]);
    assert_eq!((hooks.wakes(), other.wakes()), (0, 1));
    assert_eq!(
        poll_send(send.as_mut(), &other.waker()),
        Poll::Ready(Ok(()))
    );
}

#[test]
fn a_parked_receiver_keeps_its_waker_across_parks() {
    let (sender, mut receiver) = bounded_queue::<u32>(4);
    let hooks = Hooks::new();
    let waker = hooks.waker();
    let mut values = Vec::new();
    assert!(poll_receive(&mut receiver, &waker, &mut values).is_pending());
    let clones = hooks.clones.load(Ordering::SeqCst);
    for value in 0..8 {
        sender.try_send(value).unwrap();
        assert_eq!(
            poll_receive(&mut receiver, &waker, &mut values),
            Poll::Ready(1)
        );
        assert!(poll_receive(&mut receiver, &waker, &mut values).is_pending());
    }
    assert_eq!(hooks.clones.load(Ordering::SeqCst), clones);
    assert_eq!(hooks.wakes(), 8);
}

#[test]
fn a_waker_that_panics_leaves_the_receiver_able_to_park() {
    let (sender, mut receiver) = bounded_queue(4);
    let hooks = Hooks::new();
    let waker = hooks.waker();
    let mut values = Vec::new();
    assert!(poll_receive(&mut receiver, &waker, &mut values).is_pending());
    hooks.on_wake(|| panic!("the executor failed"));
    let sent = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| sender.try_send(1)));
    assert!(sent.is_err());
    // The value was queued, and the wake handed the waker back.
    assert_eq!(state(&receiver) & (PARKED | WAKING), 0);
    assert_eq!(
        poll_receive(&mut receiver, &waker, &mut values),
        Poll::Ready(1)
    );
    assert!(poll_receive(&mut receiver, &waker, &mut values).is_pending());
    sender.try_send(2).unwrap();
    assert_eq!(hooks.wakes(), 2);
}

#[test]
fn hooks_run_only_at_their_point() {
    let (sender, mut receiver) = bounded_queue(4);
    let other: QueueSender<u32> = sender.clone();
    race::on(Point::Parked, move || other.try_send(9).unwrap());
    // A send passes other points without running it.
    sender.try_send(1).unwrap();
    assert_eq!(received(&mut receiver), [1]);
    let hooks = Hooks::new();
    let mut values = Vec::new();
    assert_eq!(
        poll_receive(&mut receiver, &hooks.waker(), &mut values),
        Poll::Ready(1)
    );
    assert_eq!(values, [9]);
}

#[test]
fn a_send_that_loses_twice_backs_off_and_takes_the_third_position() {
    let (sender, mut receiver) = bounded_queue(4);
    let (first, second) = (sender.clone(), sender.clone());
    // Another sender claims the position at this one's first try, and
    // another at its second, which the cold path makes.
    race::on(Point::Stamp, move || {
        first.try_send(1).unwrap();
        race::on(Point::Stamp, move || second.try_send(2).unwrap());
    });
    sender.try_send(3).unwrap();
    assert_eq!(received(&mut receiver), [1, 2, 3]);
}

#[test]
fn a_contended_send_that_finds_the_queue_full_returns_its_value() {
    let (sender, mut receiver) = bounded_queue(2);
    let (first, second) = (sender.clone(), sender.clone());
    // The two other sends fill the queue, the second during the cold path's
    // retry, which then finds it full.
    race::on(Point::Stamp, move || {
        first.try_send(1).unwrap();
        race::on(Point::Stamp, move || second.try_send(2).unwrap());
    });
    assert!(matches!(
        sender.try_send(3),
        Err(QueueTrySendError::Full(3))
    ));
    assert_eq!(received(&mut receiver), [1, 2]);
}

#[test]
fn the_longest_ring_tells_a_lap_ahead_from_a_lap_behind() {
    use super::shared::{behind, one_lap};
    assert_eq!(one_lap(1), 2);
    assert_eq!(one_lap(3), 4);
    assert_eq!(one_lap(4), 8);
    let longest = one_lap(crate::QUEUE_LENGTH_LIMIT);
    assert_eq!(longest, 1 << (usize::BITS - 2));
    for tail in [0, 1, usize::MAX, usize::MAX / 2, usize::MAX / 2 + 1] {
        // A slot whose sender published and whose value was taken is a lap
        // ahead; one holding the value of the position a length before is
        // a lap behind.
        assert!(!behind(tail.wrapping_add(longest), tail));
        assert!(!behind(tail.wrapping_add(1), tail));
        assert!(behind(tail.wrapping_sub(longest - 1), tail));
        // A lap twice as long, the next power of two, would read a lap
        // ahead as behind.
        assert!(behind(tail.wrapping_add(longest * 2), tail));
    }
}
