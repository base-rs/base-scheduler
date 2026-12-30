// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// Loom models of the queue's races: every interleaving of its atomics, under
// the C++ memory model that Rust's atomics follow, for a few threads at a time.
// Run with `RUSTFLAGS="--cfg loom" cargo test --release --lib queue::loom`.

use super::sync::{Arc, AtomicUsize, Ordering};
use crate::{Cancellation, QueueSendError, QueueTrySendError, queue};
use loom::sync::Notify;
use loom::thread;
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};

// Drive `future` on this loom thread. Unlike loom's own `block_on`, whose
// waker's clones may carry another copy of its vtable, every waker it makes
// shares one, so that `will_wake` holds for them as it does for a real
// executor's.
fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    let notify = Arc::new(Notify::new());
    // SAFETY: The raw waker owns a count of the `Arc`, as the vtable expects.
    let waker = unsafe { Waker::from_raw(raw_waker(Arc::into_raw(notify.clone()))) };
    let mut context = Context::from_waker(&waker);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return output;
        }
        notify.wait();
    }
}

static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake_by_ref, drop_waker);

fn raw_waker(notify: *const Notify) -> RawWaker {
    RawWaker::new(notify.cast(), &VTABLE)
}

unsafe fn clone(data: *const ()) -> RawWaker {
    // SAFETY: `data` is a counted `Arc<Notify>`.
    unsafe { Arc::increment_strong_count(data.cast::<Notify>()) };
    raw_waker(data.cast())
}

unsafe fn wake(data: *const ()) {
    // SAFETY: As for `clone`; this consumes the count.
    unsafe { Arc::from_raw(data.cast::<Notify>()) }.notify();
}

unsafe fn wake_by_ref(data: *const ()) {
    // SAFETY: As for `clone`.
    unsafe { &*data.cast::<Notify>() }.notify();
}

unsafe fn drop_waker(data: *const ()) {
    // SAFETY: As for `wake`.
    drop(unsafe { Arc::from_raw(data.cast::<Notify>()) });
}

// Explore `body` with at most `preemptions` forced switches between threads
// in each interleaving, bounding models of three threads to minutes.
fn model(preemptions: usize, body: impl Fn() + Sync + Send + 'static) {
    let mut builder = loom::model::Builder::new();
    builder.preemption_bound = Some(preemptions);
    builder.check(body);
}

// Receive until the queue ends, returning the values in order.
fn receive_all<T>(receiver: &mut crate::QueueReceiver<T>) -> Vec<T> {
    let mut values = Vec::new();
    block_on(async {
        while receiver
            .receive(8, |value| values.push(value), &Cancellation::never())
            .await
            .unwrap()
            != 0
        {}
    });
    values
}

#[test]
fn a_parked_receiver_is_woken_by_a_send() {
    model(3, || {
        let (sender, mut receiver) = queue(2);
        let producer = thread::spawn(move || {
            sender.try_send(1).unwrap();
            sender.try_send(2).unwrap();
        });
        assert_eq!(receive_all(&mut receiver), [1, 2]);
        producer.join().unwrap();
    });
}

#[test]
fn two_senders_race_for_slots() {
    model(2, || {
        let (sender, mut receiver) = queue(2);
        let other = sender.clone();
        let first = thread::spawn(move || sender.try_send(1).unwrap());
        let second = thread::spawn(move || other.try_send(2).unwrap());
        // Two values, not until the queue ends, which bounds the model.
        let mut values = Vec::new();
        block_on(async {
            while values.len() < 2 {
                receiver
                    .receive(1, |value| values.push(value), &Cancellation::never())
                    .await
                    .unwrap();
            }
        });
        values.sort_unstable();
        assert_eq!(values, [1, 2]);
        first.join().unwrap();
        second.join().unwrap();
    });
}

#[test]
fn a_sender_waits_for_room_and_is_woken_by_a_drain() {
    model(3, || {
        let (sender, mut receiver) = queue(1);
        let producer = thread::spawn(move || {
            block_on(async {
                for value in 0..3 {
                    sender.send(value, &Cancellation::never()).await.unwrap();
                }
            });
        });
        assert_eq!(receive_all(&mut receiver), [0, 1, 2]);
        producer.join().unwrap();
    });
}

#[test]
fn two_senders_wait_for_room() {
    model(2, || {
        let (sender, mut receiver) = queue(1);
        let other = sender.clone();
        let first = thread::spawn(move || {
            block_on(sender.send(1, &Cancellation::never())).unwrap();
        });
        let second = thread::spawn(move || {
            block_on(other.send(2, &Cancellation::never())).unwrap();
        });
        // Two values, not until the queue ends, which bounds the model.
        let mut values = Vec::new();
        block_on(async {
            while values.len() < 2 {
                receiver
                    .receive(1, |value| values.push(value), &Cancellation::never())
                    .await
                    .unwrap();
            }
        });
        values.sort_unstable();
        assert_eq!(values, [1, 2]);
        first.join().unwrap();
        second.join().unwrap();
    });
}

#[test]
fn the_last_sender_going_ends_a_parked_receive() {
    model(3, || {
        let (sender, mut receiver) = queue::<i32>(1);
        let producer = thread::spawn(move || drop(sender));
        assert_eq!(receive_all(&mut receiver), []);
        producer.join().unwrap();
    });
}

#[test]
fn the_receiver_going_fails_a_waiting_send() {
    model(3, || {
        let (sender, receiver) = queue(1);
        sender.try_send(0).unwrap();
        let consumer = thread::spawn(move || drop(receiver));
        let result = block_on(sender.send(1, &Cancellation::never()));
        assert!(matches!(result, Err(QueueSendError::Closed(1))));
        consumer.join().unwrap();
    });
}

#[test]
fn closed_wakes_once_the_receiver_goes() {
    model(3, || {
        let (sender, receiver) = queue::<i32>(1);
        let consumer = thread::spawn(move || drop(receiver));
        block_on(sender.closed());
        assert!(sender.is_closed());
        consumer.join().unwrap();
    });
}

// Counts its drops.
struct Counted(Arc<AtomicUsize>);

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn values_racing_the_receivers_drop_are_dropped_once() {
    model(3, || {
        let drops = Arc::new(AtomicUsize::new(0));
        let (sender, mut receiver) = queue(2);
        sender.try_send(Counted(drops.clone())).unwrap();
        let other = sender.clone();
        let racing = drops.clone();
        let producer = thread::spawn(move || {
            // Queued, or returned and dropped here.
            let _ = other.try_send(Counted(racing));
        });
        receiver.try_receive(1, drop);
        drop(receiver);
        producer.join().unwrap();
        drop(sender);
        assert_eq!(drops.load(Ordering::Relaxed), 2);
    });
}

#[test]
fn a_send_racing_a_park_is_never_missed() {
    // The receiver parks through `poll_receive`, while a sender publishes; the
    // receiver is then woken, or finds the value on its second look.
    model(3, || {
        let (sender, mut receiver) = queue(1);
        let woken = Arc::new(AtomicUsize::new(0));
        let waker = Waker::from(std::sync::Arc::new(Flag(woken.clone())));
        let producer = thread::spawn(move || sender.try_send(7).unwrap());
        let mut value = None;
        let mut context = Context::from_waker(&waker);
        if receiver
            .poll_receive(&mut context, 1, |received| value = Some(received))
            .is_pending()
        {
            producer.join().unwrap();
            // Pending: the send that came after must have woken it.
            assert_eq!(woken.load(Ordering::Relaxed), 1);
            assert!(
                receiver
                    .poll_receive(&mut context, 1, |received| value = Some(received))
                    .is_ready()
            );
        } else {
            producer.join().unwrap();
        }
        assert_eq!(value, Some(7));
    });
}

struct Flag(Arc<AtomicUsize>);

impl std::task::Wake for Flag {
    fn wake(self: std::sync::Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &std::sync::Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn a_notified_send_dropped_unsent_passes_the_room_on() {
    model(2, || {
        let (sender, mut receiver) = queue(1);
        sender.try_send(0).unwrap();
        let other = sender.clone();
        let woken = Arc::new(AtomicUsize::new(0));
        let waker = Waker::from(std::sync::Arc::new(Flag(woken.clone())));
        let mut context = Context::from_waker(&waker);
        let never = Cancellation::never();
        {
            // Listed first, and dropped as the drain notifies it. Boxed, so
            // that dropping it drops the future rather than a pinned reference.
            let mut dropped = Box::pin(sender.send(1, &never));
            assert!(dropped.as_mut().poll(&mut context).is_pending());
            let waiting = thread::spawn(move || {
                block_on(other.send(2, &Cancellation::never())).unwrap();
            });
            let consumer = thread::spawn(move || {
                let mut values = Vec::new();
                block_on(async {
                    while values.len() < 2 {
                        receiver
                            .receive(1, |value| values.push(value), &Cancellation::never())
                            .await
                            .unwrap();
                    }
                });
                values
            });
            drop(dropped);
            waiting.join().unwrap();
            assert_eq!(consumer.join().unwrap(), [0, 2]);
        }
        assert!(matches!(
            sender.try_send(3),
            Err(QueueTrySendError::Closed(3))
        ));
    });
}
