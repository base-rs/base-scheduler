// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::*;
use std::panic::{AssertUnwindSafe, catch_unwind};

fn addresses(pool: &CancellationPool) -> Vec<*const ()> {
    pool.spares.iter().map(Cancellation::node_address).collect()
}

#[test]
fn a_renewed_child_is_fresh_and_keeps_its_place() {
    let root = Cancellation::new();
    let mut pool = CancellationPool::new(root.clone(), 4);
    let first = pool.child();
    let address = first.node_address();
    let handler = first.clone();
    let grandchild = first.child();
    pool.recycle(first);
    drop((handler, grandchild));
    let mut renewed = pool.child();
    assert_eq!(renewed.node_address(), address);
    assert!(pool.spares.is_empty());
    // Fresh: active, with no deadline, unwatched, and held by nothing else.
    assert!(!renewed.is_cancelled());
    assert_eq!(renewed.deadline(), None);
    assert!(!renewed.is_watched());
    assert!(renewed.renew());
    // It kept its one place among its parent's children.
    assert_eq!(root.registered_child_count(), 1);
}

#[test]
fn a_spare_still_held_is_tried_once_and_again_later() {
    let root = Cancellation::new();
    let mut pool = CancellationPool::new(root.clone(), 4);
    let (held, free) = (pool.child(), pool.child());
    let (held_address, free_address) = (held.node_address(), free.node_address());
    let handler = held.clone();
    pool.recycle(held);
    pool.recycle(free);
    // The oldest is still held: it goes to the back, and the job gets a new child, without trying the free spare.
    let new = pool.child();
    assert_ne!(new.node_address(), held_address);
    assert_ne!(new.node_address(), free_address);
    assert_eq!(addresses(&pool), [free_address, held_address]);
    // Then the free spare, which trying the newest first would have skipped for the held one.
    assert_eq!(pool.child().node_address(), free_address);
    drop(handler);
    assert_eq!(pool.child().node_address(), held_address);
    assert!(pool.spares.is_empty());
    drop(new);
}

#[test]
fn a_full_pool_drops_its_oldest_spare() {
    let root = Cancellation::new();
    let mut pool = CancellationPool::new(root.clone(), 2);
    let signals: Vec<_> = (0..3).map(|_| pool.child()).collect();
    let kept: Vec<_> = signals[1..]
        .iter()
        .map(Cancellation::node_address)
        .collect();
    for signal in signals {
        pool.recycle(signal);
    }
    assert_eq!(addresses(&pool), kept);
    // The dropped spare left its parent's children.
    assert_eq!(root.registered_child_count(), 2);
    assert_eq!(pool.child().node_address(), kept[0]);
    assert_eq!(pool.child().node_address(), kept[1]);
}

#[test]
fn a_limit_of_zero_keeps_nothing() {
    let root = Cancellation::new();
    let mut pool = CancellationPool::new(root.clone(), 0);
    let first = pool.child();
    pool.recycle(first);
    assert!(pool.spares.is_empty());
    assert_eq!(root.registered_child_count(), 0);
    assert!(!pool.child().is_cancelled());
}

#[test]
fn a_spare_held_for_good_leaves_once_the_pool_is_full() {
    let root = Cancellation::new();
    let limit = 4;
    let mut pool = CancellationPool::new(root.clone(), limit);
    let held = pool.child();
    let held_address = held.node_address();
    let task = held.clone();
    pool.recycle(held);
    // Jobs one after another: each refused try on the held spare makes a new child, which joins the pool as its job
    // retires, until the pool is full and the held spare is dropped rather than pushed back.
    let mut jobs = 0;
    while addresses(&pool).contains(&held_address) {
        assert!(jobs < limit * limit, "the held spare stayed in the pool");
        let job = pool.child();
        assert_ne!(job.node_address(), held_address);
        pool.recycle(job);
        jobs += 1;
    }
    assert_eq!(pool.spares.len(), limit);
    // From now on every job renews a free spare.
    let kept = addresses(&pool);
    for _ in 0..limit * 3 {
        let job = pool.child();
        assert!(kept.contains(&job.node_address()));
        pool.recycle(job);
    }
    assert_eq!(root.registered_child_count(), limit + 1);
    drop(task);
    assert_eq!(root.registered_child_count(), limit);
}

#[test]
fn a_parent_cancellation_reaches_spares_and_their_renewed_children() {
    let root = Cancellation::new();
    let mut pool = CancellationPool::new(root.clone(), 4);
    let (first, second) = (pool.child(), pool.child());
    let first_address = first.node_address();
    pool.recycle(first);
    pool.recycle(second);
    let renewed = pool.child();
    assert_eq!(renewed.node_address(), first_address);
    assert!(root.cancel());
    assert!(renewed.is_cancelled());
    assert!(pool.spares.iter().all(Cancellation::is_cancelled));
    // The cancelled spare is dropped, not pushed back, and the new child starts cancelled.
    let next = pool.child();
    assert!(next.is_cancelled());
    assert!(pool.spares.is_empty());
    pool.recycle(next);
    assert!(pool.spares.is_empty());
}

#[test]
fn a_parent_stop_reaches_spares_and_their_renewed_children() {
    let root = Cancellation::new();
    let mut pool = CancellationPool::new(root.clone(), 4);
    let (first, second) = (pool.child(), pool.child());
    pool.recycle(first);
    pool.recycle(second);
    let renewed = pool.child();
    assert!(root.cancel_by(None));
    assert!(renewed.is_cancelled());
    let next = pool.child();
    // The stopping spare is dropped, and the new child starts stopping, as the parent is.
    assert!(next.is_cancelled());
    assert!(pool.spares.is_empty());
    assert_eq!(root.registered_child_count(), 2);
}

#[test]
fn a_cancelled_or_stopping_child_is_dropped_silently() {
    let root = Cancellation::new();
    let mut pool = CancellationPool::new(root.clone(), 4);
    let (cancelled, stopping) = (pool.child(), pool.child());
    cancelled.cancel();
    stopping.cancel_by(None);
    pool.recycle(cancelled);
    pool.recycle(stopping);
    assert!(pool.spares.is_empty());
    assert_eq!(root.registered_child_count(), 0);
    // A child cancelled through its handler's clone while it was a spare is dropped when `child` meets it.
    let reset = pool.child();
    let handler = reset.clone();
    pool.recycle(reset);
    handler.cancel();
    drop(handler);
    assert!(!pool.child().is_cancelled());
    assert!(pool.spares.is_empty());
}

#[test]
fn foreign_deferred_watched_and_never_signals_are_dropped_and_fail_a_debug_assertion() {
    let root = Cancellation::new();
    let other = Cancellation::new();
    let mut pool = CancellationPool::new(root.clone(), 4);
    let foreign = [
        other.child(),
        root.deferred_child(),
        root.child().watch(),
        Cancellation::never(),
        Cancellation::new(),
        root.child().child(),
    ];
    for signal in foreign {
        let recycled = catch_unwind(AssertUnwindSafe(|| pool.recycle(signal)));
        assert_eq!(recycled.is_err(), cfg!(debug_assertions));
        assert!(pool.spares.is_empty());
    }
    // The check cannot tell where a plain child of the parent came from, and keeps it, as `child` would give it out.
    pool.recycle(root.child());
    assert_eq!(pool.spares.len(), 1);
}

#[test]
fn a_pool_of_a_never_parent_keeps_its_independent_children() {
    let mut pool = CancellationPool::new(Cancellation::never(), 4);
    let first = pool.child();
    let address = first.node_address();
    pool.recycle(first);
    assert_eq!(pool.child().node_address(), address);
    // Any new signal is what `never.child()` makes, so it is kept too.
    pool.recycle(Cancellation::new());
    assert_eq!(pool.spares.len(), 1);
}

#[test]
fn renewing_a_spare_allocates_nothing() {
    let root = Cancellation::new();
    let mut pool = CancellationPool::new(root.clone(), 4);
    let first = pool.child();
    pool.recycle(first);
    let made = allocation_counter::measure(|| drop(root.child()));
    assert!(made.count_total > 0);
    let mut renewed = None;
    let taken = allocation_counter::measure(|| renewed = Some(pool.child()));
    assert_eq!(taken.count_total, 0);
    // Once the queue has grown, keeping a spare allocates nothing either.
    let kept = allocation_counter::measure(|| pool.recycle(renewed.take().unwrap()));
    assert_eq!(kept.count_total, 0);
}
