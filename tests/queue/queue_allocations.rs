// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::support::{WakeCounter, poll};
use base_scheduler::{Cancellation, SharedBuffer, bounded_queue};
use std::pin::pin;
use std::task::Context;

#[test]
fn sending_receiving_parking_waking_and_waiting_do_not_allocate() {
    let (sender, mut receiver) = bounded_queue(4);
    let other = sender.clone();
    let payload = SharedBuffer::from(vec![1u8; 4096]);
    let (_, waker) = WakeCounter::waker();
    let never = Cancellation::never();
    // Warm the receiver's waker cell, which clones the waker once.
    assert!(
        receiver
            .poll_receive(&mut Context::from_waker(&waker), 4, drop)
            .is_pending()
    );
    let allocations = allocation_counter::measure(|| {
        let mut context = Context::from_waker(&waker);
        for _ in 0..64 {
            // Wake a parked receiver, take a batch, and park again.
            sender.try_send(payload.clone()).unwrap();
            other.try_send(payload.clone()).unwrap();
            assert!(receiver.poll_receive(&mut context, 4, drop).is_ready());
            assert!(receiver.poll_receive(&mut context, 4, drop).is_pending());
            // Fill the queue, wait for room, and be woken by a drain.
            for _ in 0..4 {
                sender.try_send(payload.clone()).unwrap();
            }
            let mut send = pin!(sender.send(payload.clone(), &never));
            assert!(poll(send.as_mut(), &waker).is_pending());
            assert_eq!(receiver.try_receive(4, drop), 4);
            assert!(poll(send.as_mut(), &waker).is_ready());
            assert_eq!(receiver.try_receive(4, drop), 1);
        }
    });
    assert_eq!(allocations.count_total, 0, "{allocations:?}");
}
