// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::support::{Counted, WakeCounter, poll};
use base_scheduler::{
    Cancellation, Cancelled, QUEUE_LENGTH_LIMIT, QueueReceiver, QueueSendError, QueueSender,
    QueueTrySendError, SharedBuffer, bounded_queue, budget,
};
use futures_lite::future::block_on;
use std::cell::Cell;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};

fn received<T>(receiver: &mut QueueReceiver<T>) -> Vec<T> {
    let mut values = Vec::new();
    receiver.try_receive(usize::MAX, |value| values.push(value));
    values
}

#[test]
fn values_arrive_in_order_and_batches_keep_to_their_limit() {
    let (sender, mut receiver) = bounded_queue(8);
    for value in 0..6 {
        sender.try_send(value).unwrap();
    }
    let mut values = Vec::new();
    assert_eq!(receiver.try_receive(4, |value| values.push(value)), 4);
    assert_eq!(values, [0, 1, 2, 3]);
    assert_eq!(receiver.try_receive(0, |value| values.push(value)), 0);
    assert_eq!(receiver.try_receive(4, |value| values.push(value)), 2);
    assert_eq!(receiver.try_receive(4, |value| values.push(value)), 0);
    assert_eq!(values, [0, 1, 2, 3, 4, 5]);
}

#[test]
fn a_queue_holds_exactly_its_length_limit_lap_after_lap() {
    // Lengths that are not powers of two, around them, and one.
    for length in [1, 2, 3, 5, 7, 8, 9] {
        let (sender, mut receiver) = bounded_queue(length);
        let mut next = 0;
        let mut expected = 0;
        for _ in 0..50 {
            while sender.try_send(next).is_ok() {
                next += 1;
            }
            assert_eq!(next - expected, length);
            assert!(
                matches!(sender.try_send(next), Err(QueueTrySendError::Full(value)) if value == next)
            );
            // Take part of what is queued, so laps start at every index.
            let taken = receiver.try_receive(length / 2 + 1, |value| {
                assert_eq!(value, expected);
                expected += 1;
            });
            assert_eq!(taken, length / 2 + 1);
        }
    }
}

#[test]
#[should_panic(expected = "a send holds its value until it completes")]
fn a_send_polled_after_it_completed_panics() {
    let (sender, _receiver) = bounded_queue(1);
    let (_, waker) = WakeCounter::waker();
    let never = Cancellation::never();
    let mut send = pin!(sender.send(1, &never));
    assert!(poll(send.as_mut(), &waker).is_ready());
    let _ = poll(send.as_mut(), &waker);
}

#[test]
#[should_panic(expected = "a queue holds at least one value")]
fn a_queue_of_no_values_panics() {
    let _ = bounded_queue::<u8>(0);
}

#[test]
#[should_panic(expected = "the queue's length limit is too large")]
fn a_queue_too_large_to_number_panics() {
    let _ = bounded_queue::<u8>(QUEUE_LENGTH_LIMIT + 1);
}

#[test]
fn try_send_returns_its_value_when_full_or_closed() {
    let (sender, receiver) = bounded_queue(1);
    sender.try_send("first").unwrap();
    let full = sender.try_send("second").unwrap_err();
    assert!(matches!(full, QueueTrySendError::Full("second")));
    assert_eq!(full.to_string(), "queue is full");
    assert_eq!(format!("{full:?}"), "Full(..)");
    assert_eq!(full.into_inner(), "second");
    assert!(!sender.is_closed());
    drop(receiver);
    assert!(sender.is_closed());
    let closed = sender.try_send("third").unwrap_err();
    assert_eq!(closed.to_string(), "queue's receiver is gone");
    assert_eq!(format!("{closed:?}"), "Closed(..)");
    assert_eq!(closed.into_inner(), "third");
    let error: &dyn std::error::Error = &closed;
    assert!(error.source().is_none());
}

#[test]
fn send_returns_its_value_when_closed_or_cancelled() {
    let (sender, receiver) = bounded_queue(1);
    let cancellation = Cancellation::new();
    cancellation.cancel();
    // Pre-cancelled, it queues nothing, though there is room.
    let cancelled = block_on(sender.send(1, &cancellation)).unwrap_err();
    assert!(matches!(cancelled, QueueSendError::Cancelled(1)));
    assert_eq!(cancelled.to_string(), "operation cancelled");
    assert_eq!(format!("{cancelled:?}"), "Cancelled(..)");
    assert_eq!(cancelled.into_inner(), 1);
    drop(receiver);
    let closed = block_on(sender.send(2, &Cancellation::never())).unwrap_err();
    assert!(matches!(closed, QueueSendError::Closed(2)));
    assert_eq!(closed.to_string(), "queue's receiver is gone");
    assert_eq!(format!("{closed:?}"), "Closed(..)");
    assert_eq!(closed.into_inner(), 2);
    let error: &dyn std::error::Error = &closed;
    assert!(error.source().is_none());
}

#[test]
fn a_send_waiting_for_room_is_cancelled_with_its_value() {
    let (sender, mut receiver) = bounded_queue(1);
    sender.try_send(0).unwrap();
    let cancellation = Cancellation::new();
    let (counter, waker) = WakeCounter::waker();
    let mut send = pin!(sender.send(1, &cancellation));
    assert!(poll(send.as_mut(), &waker).is_pending());
    cancellation.cancel();
    assert_eq!(counter.count(), 1);
    assert!(matches!(
        poll(send.as_mut(), &waker),
        Poll::Ready(Err(QueueSendError::Cancelled(1)))
    ));
    // Nothing was queued, and nothing waits.
    assert_eq!(received(&mut receiver), [0]);
    assert_eq!(counter.count(), 1);
}

#[test]
fn waiting_sends_are_woken_oldest_first_as_room_is_made() {
    let (sender, mut receiver) = bounded_queue(2);
    sender.try_send(0).unwrap();
    sender.try_send(1).unwrap();
    let never = Cancellation::never();
    let counters: Vec<_> = (0..3).map(|_| WakeCounter::waker()).collect();
    let mut sends: Vec<_> = (2..5)
        .map(|value| Box::pin(sender.send(value, &never)))
        .collect();
    for (send, (_, waker)) in sends.iter_mut().zip(&counters) {
        assert!(poll(send.as_mut(), waker).is_pending());
    }
    // One slot freed wakes the oldest send only.
    assert_eq!(receiver.try_receive(1, drop), 1);
    let wakes = || {
        counters
            .iter()
            .map(|(counter, _)| counter.count())
            .collect::<Vec<_>>()
    };
    assert_eq!(wakes(), [1, 0, 0]);
    assert!(poll(sends[0].as_mut(), &counters[0].1).is_ready());
    // Two freed wake the next two.
    assert_eq!(receiver.try_receive(2, drop), 2);
    assert_eq!(wakes(), [1, 1, 1]);
    for (send, (_, waker)) in sends.iter_mut().zip(&counters).skip(1) {
        assert!(poll(send.as_mut(), waker).is_ready());
    }
    assert_eq!(received(&mut receiver), [3, 4]);
}

#[test]
fn a_send_waiting_for_room_fails_once_the_receiver_goes() {
    let (sender, receiver) = bounded_queue(1);
    sender.try_send(0).unwrap();
    let never = Cancellation::never();
    let (counter, waker) = WakeCounter::waker();
    let mut send = pin!(sender.send(1, &never));
    assert!(poll(send.as_mut(), &waker).is_pending());
    drop(receiver);
    assert_eq!(counter.count(), 1);
    assert!(matches!(
        poll(send.as_mut(), &waker),
        Poll::Ready(Err(QueueSendError::Closed(1)))
    ));
}

#[test]
fn the_receiver_takes_what_was_sent_then_finds_the_queue_ended() {
    let (sender, mut receiver) = bounded_queue(4);
    let other = sender.clone();
    sender.try_send(1).unwrap();
    other.try_send(2).unwrap();
    drop(sender);
    assert!(!receiver.is_closed());
    drop(other);
    assert!(receiver.is_closed());
    let never = Cancellation::never();
    let mut values = Vec::new();
    assert_eq!(
        block_on(receiver.receive(8, |value| values.push(value), &never)),
        Ok(2)
    );
    assert_eq!(
        block_on(receiver.receive(8, |value| values.push(value), &never)),
        Ok(0)
    );
    assert_eq!(values, [1, 2]);
}

#[test]
fn the_last_sender_going_wakes_a_parked_receiver() {
    let (sender, mut receiver) = bounded_queue::<u8>(4);
    let (counter, waker) = WakeCounter::waker();
    let mut context = Context::from_waker(&waker);
    assert!(receiver.poll_receive(&mut context, 4, drop).is_pending());
    let other = sender.clone();
    drop(sender);
    assert_eq!(counter.count(), 0);
    drop(other);
    assert_eq!(counter.count(), 1);
    assert_eq!(receiver.poll_receive(&mut context, 4, drop), Poll::Ready(0));
}

#[test]
fn a_receiver_parked_before_the_last_sender_goes_finds_the_end_as_it_parks() {
    let (sender, mut receiver) = bounded_queue::<u8>(4);
    drop(sender);
    let (counter, waker) = WakeCounter::waker();
    let mut context = Context::from_waker(&waker);
    assert_eq!(receiver.poll_receive(&mut context, 4, drop), Poll::Ready(0));
    assert_eq!(counter.count(), 0);
}

#[test]
fn a_parked_receiver_is_woken_once_however_many_values_arrive() {
    let (sender, mut receiver) = bounded_queue(16);
    let (counter, waker) = WakeCounter::waker();
    let mut context = Context::from_waker(&waker);
    assert!(receiver.poll_receive(&mut context, 16, drop).is_pending());
    for value in 0..10 {
        sender.try_send(value).unwrap();
    }
    assert_eq!(counter.count(), 1);
    let mut values = Vec::new();
    assert_eq!(
        receiver.poll_receive(&mut context, 16, |value| values.push(value)),
        Poll::Ready(10)
    );
    assert_eq!(values, (0..10).collect::<Vec<_>>());
    // A receiver that is not parked is not woken.
    sender.try_send(10).unwrap();
    assert_eq!(counter.count(), 1);
    // Polled again while parked, as after another wake, it parks once more.
    assert_eq!(
        receiver.poll_receive(&mut context, 16, drop),
        Poll::Ready(1)
    );
    assert!(receiver.poll_receive(&mut context, 16, drop).is_pending());
    assert!(receiver.poll_receive(&mut context, 16, drop).is_pending());
    sender.try_send(11).unwrap();
    sender.try_send(12).unwrap();
    assert_eq!(counter.count(), 2);
}

#[test]
fn a_zero_limit_receives_nothing_at_once() {
    let (sender, mut receiver) = bounded_queue(2);
    sender.try_send(1).unwrap();
    let (counter, waker) = WakeCounter::waker();
    let mut context = Context::from_waker(&waker);
    assert_eq!(receiver.poll_receive(&mut context, 0, drop), Poll::Ready(0));
    assert_eq!(
        block_on(receiver.receive(0, drop, &Cancellation::never())),
        Ok(0)
    );
    assert_eq!(received(&mut receiver), [1]);
    assert_eq!(counter.count(), 0);
}

#[test]
fn a_receive_is_cancelled_before_it_starts_and_while_it_waits() {
    let (sender, mut receiver) = bounded_queue(2);
    sender.try_send(1).unwrap();
    let cancellation = Cancellation::new();
    cancellation.cancel();
    // Pre-cancelled, it takes nothing, though a value is ready.
    assert_eq!(
        block_on(receiver.receive(2, drop, &cancellation)),
        Err(Cancelled)
    );
    assert_eq!(received(&mut receiver), [1]);
    let cancellation = Cancellation::new();
    let (counter, waker) = WakeCounter::waker();
    {
        let mut receive = pin!(receiver.receive(2, drop, &cancellation));
        assert!(poll(receive.as_mut(), &waker).is_pending());
        cancellation.cancel();
        assert!(counter.count() >= 1);
        assert_eq!(poll(receive.as_mut(), &waker), Poll::Ready(Err(Cancelled)));
    }
    // Values ready when a waiting receive is polled win over its cancellation.
    let cancellation = Cancellation::new();
    let mut values = Vec::new();
    {
        let mut receive = pin!(receiver.receive(2, |value| values.push(value), &cancellation));
        assert!(poll(receive.as_mut(), &waker).is_pending());
        sender.try_send(2).unwrap();
        cancellation.cancel();
        assert_eq!(poll(receive.as_mut(), &waker), Poll::Ready(Ok(1)));
    }
    assert_eq!(values, [2]);
}

#[test]
fn a_batch_spends_one_unit_of_the_budget_and_gives_way_when_none_remain() {
    let (sender, mut receiver) = bounded_queue(4);
    let (counter, waker) = WakeCounter::waker();
    let mut context = Context::from_waker(&waker);
    budget::budget(|| {
        for round in 0..budget::BUDGET_COUNT {
            sender.try_send(round).unwrap();
            sender.try_send(round).unwrap();
            assert_eq!(receiver.poll_receive(&mut context, 4, drop), Poll::Ready(2));
        }
        sender.try_send(0).unwrap();
        assert!(receiver.poll_receive(&mut context, 4, drop).is_pending());
        assert_eq!(counter.count(), 1);
        // A receive that waits gives its unit back.
    });
    budget::budget(|| {
        assert_eq!(receiver.poll_receive(&mut context, 4, drop), Poll::Ready(1));
        for _ in 0..budget::BUDGET_COUNT {
            assert!(receiver.poll_receive(&mut context, 4, drop).is_pending());
        }
        sender.try_send(0).unwrap();
        assert_eq!(receiver.poll_receive(&mut context, 4, drop), Poll::Ready(1));
    });
}

#[test]
fn a_send_that_finds_room_spends_a_unit_of_the_budget() {
    let (sender, mut receiver) = bounded_queue(usize::from(u8::MAX));
    let (counter, waker) = WakeCounter::waker();
    let never = Cancellation::never();
    budget::budget(|| {
        for value in 0..budget::BUDGET_COUNT {
            assert!(poll(pin!(sender.send(value, &never)), &waker).is_ready());
        }
        let mut send = pin!(sender.send(0, &never));
        assert!(poll(send.as_mut(), &waker).is_pending());
        assert_eq!(counter.count(), 1);
    });
    assert_eq!(received(&mut receiver).len(), budget::BUDGET_COUNT as usize);
    // A send that waits for room gives its unit back.
    let (sender, mut receiver) = bounded_queue(1);
    sender.try_send(0).unwrap();
    budget::budget(|| {
        let mut sends: Vec<_> = (0..budget::BUDGET_COUNT)
            .map(|value| Box::pin(sender.send(value, &never)))
            .collect();
        for send in &mut sends {
            assert!(poll(send.as_mut(), &waker).is_pending());
        }
        drop(sends);
        assert_eq!(received(&mut receiver), [0]);
        assert!(poll(pin!(sender.send(1, &never)), &waker).is_ready());
    });
}

#[test]
fn a_send_woken_by_room_spends_none_of_the_budget() {
    // Room for the woken send and a budget's worth more, so that only the
    // budget can make a send wait.
    let length = 2 * budget::BUDGET_COUNT as usize + 1;
    let (sender, mut receiver) = bounded_queue(length);
    let (_, waker) = WakeCounter::waker();
    let never = Cancellation::never();
    for value in 0..length as u32 {
        sender.try_send(value).unwrap();
    }
    budget::budget(|| {
        let mut waiting = pin!(sender.send(0, &never));
        assert!(poll(waiting.as_mut(), &waker).is_pending());
        assert_eq!(received(&mut receiver).len(), length);
        assert!(poll(waiting.as_mut(), &waker).is_ready());
        // The whole budget remains for sends that find room at once.
        for value in 0..budget::BUDGET_COUNT {
            assert!(poll(pin!(sender.send(value, &never)), &waker).is_ready());
        }
        assert!(poll(pin!(sender.send(0, &never)), &waker).is_pending());
    });
}

#[test]
fn ready_values_lends_what_a_batch_would_take() {
    let (sender, mut receiver) = bounded_queue(4);
    assert_eq!(receiver.ready_values().count(), 0);
    for value in [3, 4, 5] {
        sender.try_send(value).unwrap();
    }
    assert_eq!(
        receiver.ready_values().copied().collect::<Vec<_>>(),
        [3, 4, 5]
    );
    assert_eq!(receiver.try_receive(1, drop), 1);
    assert_eq!(receiver.ready_values().copied().collect::<Vec<_>>(), [4, 5]);
}

#[test]
fn closed_waits_until_the_receiver_goes() {
    let (sender, receiver) = bounded_queue::<u8>(1);
    let (counter, waker) = WakeCounter::waker();
    let mut closed = pin!(sender.closed());
    assert!(poll(closed.as_mut(), &waker).is_pending());
    assert!(poll(closed.as_mut(), &waker).is_pending());
    drop(receiver);
    assert_eq!(counter.count(), 1);
    assert!(poll(closed.as_mut(), &waker).is_ready());
    // Once it is gone, at once.
    assert!(poll(pin!(sender.closed()), &waker).is_ready());
    // A wait dropped while listed takes itself off.
    let (sender, receiver) = bounded_queue::<u8>(1);
    assert!(poll(pin!(sender.closed()), &waker).is_pending());
    drop(receiver);
    assert_eq!(counter.count(), 1);
}

#[test]
fn dropping_the_receiver_drops_what_is_queued() {
    let drops = Arc::new(AtomicUsize::new(0));
    let (sender, receiver) = bounded_queue(4);
    for _ in 0..3 {
        sender.try_send(Counted(Arc::clone(&drops))).unwrap();
    }
    drop(receiver);
    assert_eq!(drops.load(Ordering::SeqCst), 3);
    // A send after the receiver's drop fails with its value.
    assert!(matches!(
        sender.try_send(Counted(Arc::clone(&drops))),
        Err(QueueTrySendError::Closed(_))
    ));
    assert_eq!(drops.load(Ordering::SeqCst), 4);
    drop(sender);
    assert_eq!(drops.load(Ordering::SeqCst), 4);
}

#[test]
fn shared_buffers_cross_without_copying_their_payload() {
    let (sender, mut receiver) = bounded_queue(2);
    let buffer = SharedBuffer::from(vec![7u8; 64 * 1024]);
    let address = buffer.as_ptr();
    std::thread::scope(|scope| {
        scope.spawn(|| block_on(sender.send(buffer, &Cancellation::never())).unwrap());
    });
    let mut values = Vec::new();
    assert_eq!(
        block_on(receiver.receive(2, |value| values.push(value), &Cancellation::never())),
        Ok(1)
    );
    assert_eq!(values[0].as_ptr(), address);
}

#[test]
fn producers_on_many_threads_feed_one_receiver() {
    const PRODUCERS: u64 = 4;
    const VALUES: u64 = if cfg!(miri) { 100 } else { 20_000 };
    let (sender, mut receiver) = bounded_queue(7);
    let never = Cancellation::never();
    std::thread::scope(|scope| {
        for producer in 0..PRODUCERS {
            let sender = sender.clone();
            let never = &never;
            scope.spawn(move || {
                block_on(async {
                    for value in 0..VALUES {
                        sender.send(producer * VALUES + value, never).await.unwrap();
                    }
                })
            });
        }
        drop(sender);
        let mut next = [0; PRODUCERS as usize];
        let mut count = 0;
        block_on(async {
            while receiver
                .receive(
                    16,
                    |value| {
                        // Each producer's values arrive in its order.
                        let producer = (value / VALUES) as usize;
                        assert_eq!(value % VALUES, next[producer]);
                        next[producer] += 1;
                        count += 1;
                    },
                    &never,
                )
                .await
                .unwrap()
                != 0
            {}
        });
        assert_eq!(count, PRODUCERS * VALUES);
    });
}

#[test]
fn handles_are_debug_and_move_between_threads() {
    let (sender, receiver) = bounded_queue::<Cell<u8>>(3);
    assert_eq!(
        format!("{sender:?}"),
        "QueueSender { length_limit: 3, is_closed: false }"
    );
    assert_eq!(
        format!("{receiver:?}"),
        "QueueReceiver { length_limit: 3, is_closed: false }"
    );
    fn send<T: Send>(_: &T) {}
    fn sync<T: Sync>(_: &T) {}
    // `Cell` is `Send` but not `Sync`: senders are both, and the receiver,
    // which lends values out, is `Send` only.
    send(&sender);
    sync(&sender);
    send(&receiver);
    let (sender, mut receiver) = bounded_queue::<SharedBuffer>(1);
    let never = Cancellation::never();
    send(&sender.send(SharedBuffer::from(vec![1]), &never));
    send(&receiver.receive(1, drop, &never));
    send(&sender.closed());
    let _: (QueueSender<SharedBuffer>, QueueReceiver<SharedBuffer>) = (sender.clone(), receiver);
}
