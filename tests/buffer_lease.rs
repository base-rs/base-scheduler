// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Splitting a lease: views frozen off its front while it keeps writing after
//! them in the same slot, and reclaiming the whole slot once they are gone.

use base_scheduler::{FrozenBuffer, HeapBufferPool, ReceiveBuffer};
use std::sync::{Arc, Barrier};

fn filled(pool: &HeapBufferPool) -> base_scheduler::BufferLease {
    let mut lease = pool.try_acquire().unwrap();
    for (index, byte) in lease.as_mut().iter_mut().enumerate() {
        *byte = index as u8;
    }
    lease
}

#[test]
fn a_split_view_keeps_its_bytes_while_the_lease_writes_after_it() {
    let pool = HeapBufferPool::new(1, 16).unwrap();
    let mut lease = filled(&pool);
    let pointer = lease.as_ref().as_ptr();
    assert!(lease.is_unique());
    let view = lease.split_to(4);
    assert_eq!(view.as_ref(), [0, 1, 2, 3]);
    assert_eq!(view.as_ref().as_ptr(), pointer);
    assert_eq!(lease.as_ref().len(), 12);
    assert_eq!(lease.as_ref()[0], 4);
    lease.as_mut().fill(9);
    assert_eq!(view.as_ref(), [0, 1, 2, 3]);
    assert!(!lease.is_unique());
    assert!(!lease.reclaim());
    assert_eq!(lease.as_ref(), [9; 12]);
    // A second split, and clones of views, are counted too.
    let second = lease.split_to(2);
    let clone = second.clone();
    drop((view, second));
    assert!(!lease.is_unique());
    drop(clone);
    assert!(lease.is_unique());
    assert!(lease.reclaim());
    assert_eq!(lease.as_ref().len(), 16);
    assert_eq!(lease.as_ref().as_ptr(), pointer);
    assert_eq!(&lease.as_ref()[6..], [9; 10]);
    // Reclaimed, the lease holds the slot alone: it returns when dropped.
    assert!(pool.try_acquire().is_none());
    drop(lease);
    assert!(pool.try_acquire().is_some());
}

#[test]
fn the_slot_returns_after_the_last_holder_whichever_drops_last() {
    let pool = HeapBufferPool::new(1, 8).unwrap();
    // The lease first, then the view.
    let mut lease = filled(&pool);
    let view = lease.split_to(3);
    drop(lease);
    assert!(pool.try_acquire().is_none());
    assert_eq!(view.as_ref(), [0, 1, 2]);
    drop(view);
    // The view first, then the lease, without reclaiming.
    let mut lease = pool.try_acquire().unwrap();
    let view = lease.split_to(3);
    drop(view);
    assert!(pool.try_acquire().is_none());
    drop(lease);
    assert!(pool.try_acquire().is_some());
}

#[test]
fn views_dropped_on_other_threads_let_the_lease_reclaim() {
    let pool = HeapBufferPool::new(1, 64).unwrap();
    let mut lease = filled(&pool);
    let views: Vec<FrozenBuffer> = (0..4).map(|_| lease.split_to(8)).collect();
    let barrier = Arc::new(Barrier::new(views.len()));
    std::thread::scope(|scope| {
        for (index, view) in views.into_iter().enumerate() {
            let barrier = barrier.clone();
            scope.spawn(move || {
                barrier.wait();
                let start = index as u8 * 8;
                assert!(view.as_ref().iter().copied().eq(start..start + 8));
            });
        }
    });
    assert!(lease.reclaim());
    lease.as_mut().fill(1);
    assert_eq!(lease.as_ref(), [1; 64]);
}

// Nothing joins the threads before the lease writes, so only the count that
// `reclaim` acquires orders the views' reads before the write.
#[test]
fn reclaim_orders_after_remote_view_reads_without_join() {
    for _ in 0..if cfg!(miri) { 8 } else { 2000 } {
        let pool = HeapBufferPool::new(1, 16).unwrap();
        let mut lease = pool.try_acquire().unwrap();
        lease.as_mut().fill(5);
        let view = lease.split_to(8);
        let clone = view.clone();
        std::thread::scope(|scope| {
            let first = scope.spawn(move || {
                let again = clone.clone();
                let sum: u32 = again.as_ref().iter().copied().map(u32::from).sum();
                drop((again, clone));
                sum
            });
            let second = scope.spawn(move || {
                let part = view.view(2..);
                let sum: u32 = part.as_ref().iter().copied().map(u32::from).sum();
                drop((part, view));
                sum
            });
            // The lease writes its own range while the views read theirs.
            lease.as_mut().fill(6);
            while !lease.reclaim() {
                std::hint::spin_loop();
            }
            lease.as_mut().fill(7);
            assert_eq!(first.join().unwrap(), 40);
            assert_eq!(second.join().unwrap(), 30);
        });
        assert_eq!(lease.as_ref(), [7; 16]);
        drop(lease);
        assert!(pool.try_acquire().is_some());
    }
}

#[test]
fn a_split_lease_and_its_views_outlive_the_pool() {
    let pool = HeapBufferPool::new(2, 8).unwrap();
    let mut lease = filled(&pool);
    let view = lease.split_to(5);
    drop(pool);
    lease.as_mut().fill(7);
    assert_eq!(view.as_ref(), [0, 1, 2, 3, 4]);
    std::thread::spawn(move || drop(view)).join().unwrap();
    assert!(lease.reclaim());
    assert_eq!(lease.as_ref().len(), 8);
    drop(lease);
}

#[test]
fn freezing_after_a_split_freezes_the_rest_and_joins_the_views() {
    let pool = HeapBufferPool::new(1, 8).unwrap();
    let mut lease = filled(&pool);
    let front = lease.split_to(2);
    lease.truncate(4);
    let rest = ReceiveBuffer::freeze(lease);
    assert_eq!(rest.as_ref(), [2, 3, 4, 5]);
    assert_eq!(rest.view(1..).as_ref(), [3, 4, 5]);
    drop(rest);
    assert!(pool.try_acquire().is_none());
    drop(front);
    // Freezing a lease that never split is unchanged.
    let lease = pool.try_acquire().unwrap();
    let frozen = lease.freeze();
    assert_eq!(frozen.as_ref().len(), 8);
    drop(frozen);
    assert!(pool.try_acquire().is_some());
}

#[test]
fn splits_of_nothing_and_truncation_follow_the_lease_s_range() {
    let pool = HeapBufferPool::new(1, 8).unwrap();
    let mut lease = filled(&pool);
    let empty = lease.split_to(0);
    assert!(empty.as_ref().is_empty());
    assert_eq!(lease.as_ref().len(), 8);
    let front = lease.split_to(3);
    lease.truncate(2);
    assert_eq!(lease.as_ref(), [3, 4]);
    assert!(format!("{lease:?}").contains("split: 3"));
    // Reclaiming restores the whole slot, also for a lease that never split.
    drop((empty, front));
    assert!(lease.reclaim());
    assert!(!format!("{lease:?}").contains("split"));
    lease.truncate(1);
    assert!(lease.reclaim());
    assert_eq!(lease.as_ref().len(), 8);
}

#[test]
fn splitting_the_whole_lease_leaves_it_empty_until_reclaimed() {
    let pool = HeapBufferPool::new(1, 8).unwrap();
    let mut lease = filled(&pool);
    let whole = lease.split_to(8);
    assert!(lease.as_ref().is_empty());
    let empty = lease.split_to(0);
    assert!(empty.as_ref().is_empty());
    assert_eq!(whole.as_ref(), [0, 1, 2, 3, 4, 5, 6, 7]);
    let part = whole.view(..).into_inner();
    drop(whole);
    assert!(!lease.reclaim());
    assert!(lease.as_ref().is_empty());
    drop((part, empty));
    assert!(lease.reclaim());
    assert_eq!(lease.as_ref().len(), 8);
    drop(lease);
    assert!(pool.try_acquire().is_some());
}

#[test]
#[should_panic(expected = "split past the lease's length")]
fn splitting_past_the_lease_s_length_panics() {
    let pool = HeapBufferPool::new(1, 8).unwrap();
    let mut lease = pool.try_acquire().unwrap();
    let _view = lease.split_to(2);
    let _ = lease.split_to(7);
}

// A small xorshift generator, seeded per run.
struct Random(u64);

impl Random {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % bound.max(1) as u64) as usize
    }
}

// Random splits, writes, clones, drops and reclaims against a model of the
// slot, checking every view's bytes and that the slot returns at the end.
// Miri runs one seed, chosen with MIRI_SEED, which reaches the program only
// with `MIRIFLAGS=-Zmiri-env-forward=MIRI_SEED`.
#[test]
fn random_splits_keep_every_view_intact() {
    let (steps, seeds) = if cfg!(miri) {
        let seed = std::env::var("MIRI_SEED").map_or(1, |seed| seed.parse().unwrap());
        (60, seed..=seed)
    } else {
        (400, 1..=64)
    };
    const SIZE: usize = 64;
    for seed in seeds {
        let mut random = Random(0x9e37_79b9_7f4a_7c15 ^ seed);
        let pool = HeapBufferPool::new(1, SIZE).unwrap();
        let mut lease = pool.try_acquire().unwrap();
        let mut slot = [0u8; SIZE];
        let mut start = 0;
        let mut views: Vec<(FrozenBuffer, Vec<u8>)> = Vec::new();
        let mut counter = 0u8;
        for _ in 0..steps {
            match random.below(6) {
                0 => {
                    let n = random.below(lease.as_ref().len() + 1);
                    let view = lease.split_to(n);
                    let expected = slot[start..start + n].to_vec();
                    start += n;
                    views.push((view, expected));
                }
                1 => {
                    for (offset, byte) in lease.as_mut().iter_mut().enumerate() {
                        counter = counter.wrapping_add(1);
                        *byte = counter;
                        slot[start + offset] = counter;
                    }
                }
                2 if !views.is_empty() => {
                    let index = random.below(views.len());
                    views.swap_remove(index);
                }
                3 if !views.is_empty() => {
                    let (view, expected) = &views[random.below(views.len())];
                    views.push((view.clone(), expected.clone()));
                }
                4 => {
                    assert_eq!(lease.reclaim(), views.is_empty());
                    if views.is_empty() {
                        start = 0;
                    }
                }
                _ => assert_eq!(lease.is_unique(), views.is_empty()),
            }
            assert_eq!(lease.as_ref(), &slot[start..]);
            for (view, expected) in &views {
                assert_eq!(view.as_ref(), &expected[..]);
            }
        }
        drop(lease);
        drop(views);
        assert!(pool.try_acquire().is_some());
    }
}
