// Released under the MIT License.
// Copyright, 2027, by Samuel Williams.

// Kani proofs of the ring's position arithmetic, on which its unchecked slot
// index and its stamps rely, for every length limit the queue accepts and
// every position, also where positions wrap, rather than the positions a test
// reaches; and, for rings of one to three slots, that each send or receive
// from any state the ring reaches leads to another, so every sequence of them
// keeps the ring's values in order, each dropped once. Run them with
// `cargo kani -p base-scheduler -Z function-contracts -Z stubbing`.

use super::shared::{Shared, advance, behind, one_lap};
use super::waiters::Registry;
use super::{QUEUE_LENGTH_LIMIT, QueueTrySendError, bounded_queue};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Waker;

// A length limit the queue accepts, and its lap.
fn ring() -> (usize, usize) {
    let length = kani::any_where(|length: &usize| (1..=QUEUE_LENGTH_LIMIT).contains(length));
    (length, one_lap(length))
}

// A position whose index is below `length`, anywhere in the positions.
fn position(length: usize, one_lap: usize) -> usize {
    kani::any_where(|position: &usize| position % one_lap < length)
}

// The index of a position is below the length, and so is the next position's,
// so that from position zero every position the ring reaches has its slot.
#[kani::proof_for_contract(advance)]
fn advance_keeps_each_position_in_the_ring() {
    advance(kani::any(), kani::any(), kani::any());
}

// Every length limit's lap is a power of two above it, so that a position's
// index is its low bits, and at most a quarter of the positions.
#[kani::proof]
fn each_length_limit_has_a_lap() {
    let (length, one_lap) = ring();
    assert!(one_lap.is_power_of_two());
    assert!(length < one_lap && one_lap / 2 <= length);
    assert!(one_lap <= 1 << (usize::BITS - 2));
}

// What a slot's stamp tells a sender at a position whose index it has, for
// each stamp at the distances below from the position, at every position,
// also where positions wrap: `behind`, the one function of the ring this
// proof runs, tells a full slot from a free one or one another sender took,
// by the distance, not the stamp's value. The rest checks the index
// arithmetic on which the receiver and the ring's drop tell their cases
// apart; the proofs of a step below run them.
#[kani::proof]
fn each_stamp_has_one_meaning() {
    let (length, one_lap) = ring();
    let position = position(length, one_lap);
    let index = position % one_lap;
    let mask = one_lap - 1;

    // A sender at the position finds its slot free, with the stamp the
    // receiver left a lap on: claimable, as the position itself.
    let free = position;
    assert!(!behind(free, position));
    // Or full, a lap behind: holding the value of the position a lap before,
    // or claimed for it and not yet published.
    let full = kani::any_where(|stamp: &usize| {
        let distance = position.wrapping_sub(*stamp);
        distance == one_lap || distance == one_lap - 1
    });
    // That takes a lap of at most half the positions.
    assert!(behind(full, position));
    // Or ahead: another sender claimed the position since this one read the
    // tail, and has published its value, which the receiver may have taken,
    // and the next lap's sender may have published again: up to a lap and one
    // ahead, which this proof checks. A sender stalled for longer laps finds
    // a stamp further ahead, which `behind` tells by its sign too, up to half
    // the positions. This sender then reads the tail again.
    let ahead =
        kani::any_where(|stamp: &usize| (1..=one_lap + 1).contains(&stamp.wrapping_sub(position)));
    assert!(!behind(ahead, position));

    // The receiver at the position finds the stamp one on once the value is
    // published, and the position itself until then.
    let ready = position.wrapping_add(1);

    // The ring's drop finds a published value by the stamp's index, one past
    // the slot's, and a free or claimed slot by the slot's own, a lap on or
    // not; the two never agree, also for the last slot, as the length is
    // below the lap.
    assert_eq!(ready & mask, index + 1);
    assert_eq!(free & mask, index);
    assert_eq!(free.wrapping_add(one_lap) & mask, index);
    assert_eq!(position.wrapping_sub(one_lap) & mask, index);
}

// Each value made in the proof below, and each dropped.
static MADE: AtomicUsize = AtomicUsize::new(0);
static DROPPED: AtomicUsize = AtomicUsize::new(0);

// A value that counts its drops.
struct Value(usize);

impl Value {
    fn new(order: usize) -> Self {
        MADE.fetch_add(1, Ordering::Relaxed);
        Self(order)
    }
}

impl Drop for Value {
    fn drop(&mut self) {
        DROPPED.fetch_add(1, Ordering::Relaxed);
    }
}

// A ring of `LENGTH` slots, in any state that sends and receives reach: the
// receiver's head at any position, also in the last lap before the positions
// wrap, and any number of values queued, up to the length. One send, or one
// receive of up to the length, leads to another such state, as `arrange` and
// `is_arranged` describe them; a new queue is in one. So by induction, every
// sequence of sends and receives on one thread that neither waits nor parks,
// which the stubs below fail, reaches only slots in the ring, each send
// finds room exactly when fewer than the length are queued, and the receiver
// takes every value in the order sent. Then both sides' drops, in either
// order, with a send after the receiver's drop that passed its check of the
// receiver first, drop each value once.
fn step<const LENGTH: usize>() {
    let (sender, mut receiver) = bounded_queue::<Value>(LENGTH);
    let one_lap = one_lap(LENGTH);
    assert!(receiver.shared.is_arranged(0, 0, |_, _| false));

    let head = position(LENGTH, one_lap);
    let mut queued = kani::any_where(|queued: &usize| *queued <= LENGTH);
    receiver.shared.arrange(head, queued, Value::new);
    receiver.head = head;
    // The order of the first value queued after the step.
    let first = if kani::any() {
        match sender.try_send(Value::new(queued)) {
            Ok(()) => {
                assert!(queued < LENGTH);
                queued += 1;
            }
            Err(QueueTrySendError::Full(value)) => {
                assert_eq!(queued, LENGTH);
                assert_eq!(value.0, queued);
            }
            Err(QueueTrySendError::Closed(_)) => unreachable!(),
        }
        0
    } else {
        let limit = kani::any_where(|limit: &usize| *limit <= LENGTH);
        let mut received = 0;
        let count = receiver.try_receive(limit, |value| {
            assert_eq!(value.0, received);
            received += 1;
        });
        assert_eq!(count, limit.min(queued));
        queued -= count;
        let mut expected = head;
        for _ in 0..count {
            expected = advance(expected, one_lap, LENGTH);
        }
        assert_eq!(receiver.head, expected);
        count
    };
    let head = receiver.head;
    assert!(
        receiver
            .shared
            .is_arranged(head, queued, |order, value| value.0 == first + order)
    );

    if kani::any() {
        let shared = std::sync::Arc::clone(&receiver.shared);
        drop(receiver);
        let racing = shared.push(Value::new(first + queued));
        assert_eq!(racing.is_ok(), queued < LENGTH);
        drop(racing);
        drop(sender);
        drop(shared);
    } else {
        drop(sender);
        drop(receiver);
    }
    assert_eq!(
        DROPPED.load(Ordering::Relaxed),
        MADE.load(Ordering::Relaxed)
    );
}

// No sender waits and the receiver never parks, so what would wake either is
// replaced by what fails the proof if it is reached, as is the drop of the
// receiver's waker, which is never stored. Each also keeps the verifier from
// following a waker's function pointers to every function of their type.
// Kani calls them in place of the functions the harnesses name, which rustc
// does not see.
#[allow(dead_code, reason = "Kani calls it as a stub")]
fn no_room_wait(_registry: &Registry, _count: usize) {
    unreachable!()
}

#[allow(dead_code, reason = "Kani calls it as a stub")]
fn close_without_waits(registry: &Registry) {
    assert!(!registry.is_room_awaited());
}

#[allow(dead_code, reason = "Kani calls it as a stub")]
fn no_park<T>(_shared: &Shared<T>, _state: usize) {
    unreachable!()
}

#[allow(dead_code, reason = "Kani calls it as a stub")]
fn no_waker(_waker: &mut Waker) {
    unreachable!()
}

// One harness a length: a ring whose length is symbolic has a symbolic
// allocation, which takes the verifier more memory than CI has. Three slots
// take about 20 seconds, four nearly a minute, and seven over six minutes. `advance`
// is replaced by its contract, proved above.
macro_rules! steps {
    ($($name:ident: $length:literal;)*) => {$(
        #[kani::proof]
        #[kani::stub_verified(advance)]
        #[kani::stub(Registry::notify_room, no_room_wait)]
        #[kani::stub(Registry::close, close_without_waits)]
        #[kani::stub(Shared::wake_parked, no_park)]
        #[kani::stub(<Waker as std::ops::Drop>::drop, no_waker)]
        #[kani::unwind(5)]
        fn $name() {
            step::<$length>();
        }
    )*};
}

steps! {
    each_step_keeps_a_ring_of_one_in_order: 1;
    each_step_keeps_a_ring_of_two_in_order: 2;
    each_step_keeps_a_ring_of_three_in_order: 3;
}
