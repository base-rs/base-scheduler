// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::support::TestPool;
use base_scheduler::{BufferPool, BufferPoolOptions, Cancellation, HeapBufferPool, IoBuf};
use futures_lite::future::{block_on, poll_once};
use std::pin::pin;

#[test]
fn pools_validate_capacity_and_recycle_stable_initialized_storage() {
    for (count, size) in [(0, 1), (1, 0), (usize::MAX, 2)] {
        assert!(HeapBufferPool::new(count, size).is_err());
    }
    let pool = HeapBufferPool::new(1, 16).unwrap();
    assert_eq!(pool.buffer_count(), 1);
    assert_eq!(pool.buffer_size(), 16);
    let mut buffer = pool.try_acquire().unwrap();
    let pointer = buffer.as_ref().as_ptr();
    buffer.as_mut().fill(42);
    assert!(pool.try_acquire().is_none());
    drop(buffer);
    let buffer = pool.try_acquire().unwrap();
    assert_eq!(pointer, buffer.as_ref().as_ptr());
    assert_eq!(buffer.as_ref(), [42; 16]);
}

#[test]
fn shared_buffers_hold_storage_until_the_final_cross_thread_return() {
    let pool = HeapBufferPool::new(1, 16).unwrap();
    let mut buffer = pool.try_acquire().unwrap();
    buffer.as_mut()[..6].copy_from_slice(b"abcdef");
    buffer.truncate(6);
    let pointer = buffer.as_ref().as_ptr() as usize;
    let frozen = buffer.share();
    let first = frozen.range(..3);
    let last = frozen.range(3..);
    assert!(format!("{frozen:?}").contains("[97, 98, 99, 100, 101, 102]"));
    drop(frozen);
    drop(first);
    assert!(pool.try_acquire().is_none());
    std::thread::spawn(move || {
        assert_eq!(last.as_ref(), b"def");
        drop(last);
    })
    .join()
    .unwrap();
    assert_eq!(
        pool.try_acquire().unwrap().as_ref().as_ptr() as usize,
        pointer
    );
}

#[test]
fn buffers_outlive_the_pool_handle_and_can_be_used_as_owned_ranges() {
    let pool = HeapBufferPool::new(1, 16).unwrap();
    let buffer = pool.try_acquire().unwrap();
    drop(pool);
    let range = buffer.slice(4..8);
    assert_eq!(range.as_ref(), [0; 4]);
    let buffer = range.into_inner();
    assert!(format!("{buffer:?}").contains("tailroom: 0"));
    let frozen = buffer.share();
    assert_eq!(frozen.as_ref(), [0; 16]);
}

#[test]
fn exhaustion_waits_for_capacity_and_cancellation_does_not_take_a_buffer() {
    block_on(async {
        let pool = HeapBufferPool::new(1, 16).unwrap();
        let lease = pool.try_acquire().unwrap();
        let token = Cancellation::new();
        let mut waiting = pin!(pool.acquire(&token));
        assert!(poll_once(waiting.as_mut()).await.is_none());
        token.cancel();
        assert!(waiting.await.is_err());
        assert!(pool.try_acquire().is_none());
        drop(lease);
        assert!(pool.acquire(&token).await.is_err());
        let never = Cancellation::never();
        let lease = pool.acquire(&never).await.unwrap();
        let other = pool.clone();
        let mut waiting = pin!(other.acquire(&never));
        assert!(poll_once(waiting.as_mut()).await.is_none());
        std::thread::spawn(move || drop(lease)).join().unwrap();
        assert_eq!(waiting.await.unwrap().as_ref().len(), 16);
    });
}

// Forgetting an owner leaks its slot claim and so the slab on purpose, which Miri's leak check reports.
#[test]
#[cfg_attr(miri, ignore)]
fn abandoning_waits_and_forgetting_owners_are_safe() {
    let pool = HeapBufferPool::new(1, 16).unwrap();
    let lease = pool.try_acquire().unwrap();
    let token = Cancellation::never();
    {
        let mut wait = pin!(pool.acquire(&token));
        assert!(block_on(poll_once(wait.as_mut())).is_none());
    }
    drop(lease);
    let lease = pool.try_acquire().unwrap();
    std::mem::forget(lease);
    assert!(pool.try_acquire().is_none());
}

#[cfg(not(miri))]
#[test]
fn steady_state_acquire_freeze_views_and_return_allocate_nothing() {
    let pool = HeapBufferPool::new(2, 64).unwrap();
    let info = allocation_counter::measure(|| {
        for _ in 0..128 {
            let mut lease = pool.try_acquire().unwrap();
            lease.as_mut().fill(42);
            lease.truncate(32);
            let frozen = lease.share();
            let first = frozen.range(..16);
            let second = frozen.range(16..);
            std::hint::black_box((first.as_ref(), second.as_ref()));
        }
    });
    assert_eq!(info.count_total, 0);
}

#[test]
#[should_panic(expected = "split past the window")]
fn buffers_cannot_expose_bytes_outside_their_window() {
    let mut buffer = HeapBufferPool::new(1, 16).unwrap().try_acquire().unwrap();
    // Truncating past the window changes nothing; splitting past it panics.
    buffer.truncate(17);
    assert_eq!(buffer.len(), 16);
    let _ = buffer.split_to(17);
}

#[test]
fn many_readers_return_each_slot_once() {
    let pool = HeapBufferPool::new(4, 64).unwrap();
    for _ in 0..20 {
        let buffers: Vec<_> = (0..4)
            .map(|_| pool.try_acquire().unwrap().share())
            .collect();
        std::thread::scope(|scope| {
            for buffer in &buffers {
                for _ in 0..4 {
                    let view = buffer.clone();
                    scope.spawn(move || assert_eq!(view.as_ref(), [0; 64]));
                }
            }
        });
        assert!(pool.try_acquire().is_none());
        drop(buffers);
    }
    let leases: Vec<_> = (0..4).map(|_| pool.try_acquire().unwrap()).collect();
    assert!(pool.try_acquire().is_none());
    drop(leases);
}

#[test]
fn availability_words_preserve_exact_capacity_and_stable_storage() {
    for count in [usize::BITS as usize, usize::BITS as usize + 3] {
        let pool = HeapBufferPool::new(count, 8).unwrap();
        let buffers: Vec<_> = (0..count).map(|_| pool.try_acquire().unwrap()).collect();
        let pointers: std::collections::HashSet<_> = buffers
            .iter()
            .map(|buffer| buffer.as_ref().as_ptr() as usize)
            .collect();
        assert_eq!(pointers.len(), count);
        assert!(pool.try_acquire().is_none());
        std::thread::spawn(move || drop(buffers)).join().unwrap();
        let buffers: Vec<_> = (0..count).map(|_| pool.try_acquire().unwrap()).collect();
        assert!(
            buffers
                .iter()
                .all(|buffer| pointers.contains(&(buffer.as_ref().as_ptr() as usize)))
        );
        assert!(pool.try_acquire().is_none());
    }
}

#[test]
fn concurrent_checkouts_exclusively_own_their_slots() {
    let pool = HeapBufferPool::new(8, 64).unwrap();
    let barrier = std::sync::Barrier::new(8);
    std::thread::scope(|scope| {
        for value in 0..8 {
            let pool = &pool;
            let barrier = &barrier;
            scope.spawn(move || {
                barrier.wait();
                for _ in 0..if cfg!(miri) { 10 } else { 1000 } {
                    let mut buffer = pool.try_acquire().unwrap();
                    buffer.as_mut().fill(value);
                    std::thread::yield_now();
                    assert_eq!(buffer.as_ref(), [value; 64]);
                    let frozen = buffer.share();
                    assert_eq!(frozen.range(..8).as_ref(), [value; 8]);
                }
            });
        }
    });
    let buffers: Vec<_> = (0..8).map(|_| pool.try_acquire().unwrap()).collect();
    assert!(pool.try_acquire().is_none());
    drop(buffers);
}

#[test]
fn each_return_wakes_a_distinct_waiter_before_either_is_polled() {
    block_on(async {
        let pool = HeapBufferPool::new(2, 16).unwrap();
        let first = pool.try_acquire().unwrap();
        let second = pool.try_acquire().unwrap();
        let never = Cancellation::never();
        let mut first_waiter = pin!(pool.acquire(&never));
        let mut second_waiter = pin!(pool.acquire(&never));
        assert!(poll_once(first_waiter.as_mut()).await.is_none());
        assert!(poll_once(second_waiter.as_mut()).await.is_none());
        drop((first, second));
        let first = poll_once(first_waiter.as_mut()).await.unwrap().unwrap();
        // Keep this lease: a second free slot must wake the second waiter independently.
        let second = poll_once(second_waiter.as_mut()).await.unwrap().unwrap();
        assert!(pool.try_acquire().is_none());
        drop((first, second));
    });
}

#[test]
fn pool_contract_preserves_alignment_prefixes_and_shared_capacity() {
    async fn check<P: BufferPool>(pool: P, alignment: usize) {
        assert_eq!(pool.buffer_count(), 2);
        assert_eq!(pool.buffer_size(), 257);
        assert_eq!(pool.alignment(), alignment);
        let mut first = pool.try_acquire().unwrap();
        assert_eq!(first.as_ref().as_ptr() as usize % alignment, 0);
        first.as_mut()[..6].copy_from_slice(b"abcdef");
        first.truncate(6);
        let frozen = first.share();
        let view = frozen.clone().slice(1..5);
        drop(frozen);
        let other = pool.clone();
        let second = other.acquire(&Cancellation::never()).await.unwrap();
        assert_eq!(second.as_ref().as_ptr() as usize % alignment, 0);
        assert!(pool.try_acquire().is_none());
        drop(second);
        let token = Cancellation::new();
        token.cancel();
        assert!(other.acquire(&token).await.is_err());
        let second = other.try_acquire().unwrap();
        let never = Cancellation::never();
        let mut waiting = pin!(pool.acquire(&never));
        assert!(poll_once(waiting.as_mut()).await.is_none());
        std::thread::spawn(move || {
            assert_eq!(view.as_ref(), b"bcde");
            drop(view);
        })
        .join()
        .unwrap();
        let first = waiting.await.unwrap();
        assert_eq!(first.as_ref().len(), 257);
        assert_eq!(&first.as_ref()[..6], b"abcdef");
        drop((first, second));
    }
    for alignment in [1, 8, 4096, 65536] {
        let pool = HeapBufferPool::with_options(BufferPoolOptions {
            alignment,
            ..BufferPoolOptions::new(2, 257)
        })
        .unwrap();
        block_on(check(pool.clone(), alignment));
        block_on(check(TestPool(pool), alignment));
    }
}

#[test]
fn invalid_alignment_and_unrepresentable_padded_capacity_are_rejected() {
    for (buffer_count, buffer_size, alignment) in [
        (1, 8, 0),
        (1, 8, 3),
        (0, 8, 4096),
        (1, 0, 4096),
        (1, usize::MAX, 4096),
        (usize::MAX, 1, 1),
        (2, isize::MAX as usize, 1),
        (usize::MAX, 8, 4096),
    ] {
        assert!(matches!(HeapBufferPool::with_options(BufferPoolOptions {
            buffer_count, buffer_size, alignment,
        }), Err(error) if error.kind() == std::io::ErrorKind::InvalidInput));
    }
}

#[cfg(not(miri))]
#[test]
fn generic_pool_operations_allocate_nothing_after_setup() {
    fn exercise<P: BufferPool>(pool: &P) {
        for _ in 0..128 {
            let mut buffer = pool.try_acquire().unwrap();
            buffer.as_mut().fill(42);
            buffer.truncate(16);
            let frozen = buffer.share();
            std::hint::black_box(frozen.clone().slice(2..8));
        }
    }
    let pool = HeapBufferPool::with_options(BufferPoolOptions {
        alignment: 4096,
        ..BufferPoolOptions::new(2, 64)
    })
    .unwrap();
    let alternate = TestPool(pool.clone());
    let allocations = allocation_counter::measure(|| {
        exercise(&pool);
        exercise(&alternate);
    });
    assert_eq!(allocations.count_total, 0);
}

#[test]
fn aligned_slots_share_one_slab_without_aliasing_other_live_slots() {
    for alignment in [1, 8, 4096] {
        let pool = HeapBufferPool::with_options(BufferPoolOptions {
            alignment,
            ..BufferPoolOptions::new(3, 257)
        })
        .unwrap();
        let mut first = pool.try_acquire().unwrap();
        let mut second = pool.try_acquire().unwrap();
        let mut third = pool.try_acquire().unwrap();
        let stride = (257 + alignment - 1) & !(alignment - 1);
        assert_eq!(
            second.as_ref().as_ptr() as usize - first.as_ref().as_ptr() as usize,
            stride
        );
        assert_eq!(
            third.as_ref().as_ptr() as usize - second.as_ref().as_ptr() as usize,
            stride
        );
        first.as_mut().fill(1);
        second.as_mut().fill(2);
        third.as_mut().fill(3);
        let retained = first.share();
        let borrowed = retained.as_ref();
        let writable = second.as_mut();
        writable.fill(4);
        assert_eq!(borrowed, [1; 257]);
        assert_eq!(third.as_ref(), [3; 257]);
        drop(pool);
        assert_eq!(writable, [4; 257]);
        assert_eq!(retained.range(0..1).as_ref(), [1]);
    }
}

#[test]
fn portable_pool_factories_need_only_the_ownership_contract() {
    use base_scheduler::BufferPooling;
    struct Portable;
    impl BufferPooling for Portable {
        type Pool = HeapBufferPool;
        fn buffer_pool(&self, options: BufferPoolOptions) -> std::io::Result<Self::Pool> {
            HeapBufferPool::with_options(options)
        }
    }
    let portable = Portable;
    let options = BufferPoolOptions::new(2, 8);
    assert_eq!(portable.buffer_pool(options).unwrap().buffer_count(), 2);
}

#[test]
fn buffers_keep_their_send_and_sync_contracts() {
    fn send_and_sync<T: Send + Sync>() {}
    fn send<T: Send>(_: T) {}
    send_and_sync::<HeapBufferPool>();
    send_and_sync::<base_scheduler::OwnedBuffer>();
    send_and_sync::<base_scheduler::SharedBuffer>();
    let pool = HeapBufferPool::new(1, 8).unwrap();
    send(pool.acquire(&Cancellation::never()));
}

// Forgetting an owner leaks its slot claim and so the slab on purpose, which Miri's leak check reports.
#[test]
#[cfg_attr(miri, ignore)]
fn forgetting_a_frozen_view_never_recycles_its_slot() {
    let pool = HeapBufferPool::new(2, 8).unwrap();
    let mut lease = pool.try_acquire().unwrap();
    lease.as_mut().fill(42);
    let frozen = lease.share();
    std::mem::forget(frozen.range(..4));
    let borrowed = frozen.as_ref();
    for value in 0..8 {
        let mut other = pool.try_acquire().unwrap();
        assert!(pool.try_acquire().is_none());
        other.as_mut().fill(value);
        assert_eq!(borrowed, [42; 8]);
    }
    drop(pool);
    assert_eq!(borrowed, [42; 8]);
}

// The pool provides its slots to base-buffer's stream buffers and lists:
// what one takes from them, the pool no longer has.
#[test]
fn the_pool_provides_its_slots() {
    use base_scheduler::Provider;
    let pool = HeapBufferPool::new(1, 8).unwrap();
    assert!(pool.allocate(9).is_none());
    let segment = pool.allocate(8).unwrap();
    assert_eq!((segment.len(), segment.tailroom()), (0, 8));
    assert!(pool.try_acquire().is_none() && pool.allocate(1).is_none());
    drop(segment);
    assert!(pool.try_acquire().is_some());
    // A stream buffer takes slots from the pool itself, without a call
    // through the provider.
    let slots = pool.slot_pool().unwrap();
    assert_eq!((slots.buffer_count(), slots.buffer_size()), (1, 8));
    let lease = slots.try_acquire().unwrap();
    assert!(pool.try_acquire().is_none());
    drop(lease);
}

// A waiter notified of a returned slot whose cancellation then wins, as
// `acquire` polls cancellation first, passes the notification on to the next
// waiter, which takes the slot.
#[test]
fn a_cancelled_waiter_that_was_notified_passes_the_slot_on() {
    let pool = HeapBufferPool::new(1, 8).unwrap();
    let lease = pool.try_acquire().unwrap();
    let token = Cancellation::new();
    let never = Cancellation::never();
    let mut cancelled = pin!(pool.acquire(&token));
    let mut waiting = pin!(pool.acquire(&never));
    assert!(block_on(poll_once(cancelled.as_mut())).is_none());
    assert!(block_on(poll_once(waiting.as_mut())).is_none());
    drop(lease);
    token.cancel();
    assert!(block_on(cancelled).is_err());
    let lease = block_on(waiting).unwrap();
    assert_eq!(lease.as_ref(), [0; 8]);
}

// The pool wakes its waiters after releasing their list, so the waker of an
// acquisition the pool wakes can drop another pending acquisition of the
// same pool, with the same cancellation, within `wake`, and the woken one
// completes. Run on a thread with a deadline, so a hang fails the test.
#[test]
fn a_pool_wake_can_drop_another_pending_acquire_of_the_same_pool() {
    use std::{
        future::Future,
        pin::Pin,
        sync::{Arc, Mutex, mpsc},
        task::{Context, Wake, Waker},
        time::Duration,
    };
    type Pending = Pin<
        Box<
            dyn Future<Output = Result<base_scheduler::OwnedBuffer, base_scheduler::Cancelled>>
                + Send,
        >,
    >;
    struct Runs(Mutex<Option<Box<dyn FnOnce() + Send>>>);
    impl Wake for Runs {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            if let Some(code) = self.0.lock().unwrap().take() {
                code();
            }
        }
    }
    fn pending(pool: &HeapBufferPool, cancellation: &Cancellation, waker: &Waker) -> Pending {
        let (pool, cancellation) = (pool.clone(), cancellation.clone());
        let mut waiting: Pending = Box::pin(async move { pool.acquire(&cancellation).await });
        assert!(
            waiting
                .as_mut()
                .poll(&mut Context::from_waker(waker))
                .is_pending()
        );
        waiting
    }
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        let pool = HeapBufferPool::new(1, 8).unwrap();
        let held = pool.try_acquire().unwrap();
        let cancellation = Cancellation::new();
        let other: Arc<Mutex<Option<Pending>>> = Arc::default();
        let dropping = other.clone();
        let waker = Waker::from(Arc::new(Runs(Mutex::new(Some(Box::new(move || {
            drop(dropping.lock().unwrap().take());
        }))))));
        let woken = pending(&pool, &cancellation, &waker);
        *other.lock().unwrap() = Some(pending(&pool, &cancellation, Waker::noop()));
        drop(held);
        // The wake ran within the return, dropping the other acquisition.
        let dropped = other.lock().unwrap().is_none();
        sender.send((dropped, block_on(woken).is_ok())).unwrap();
    });
    let (dropped, acquired) = receiver
        .recv_timeout(Duration::from_secs(60))
        .expect("the pool's wake hung");
    assert!(dropped, "the pool's wake did not run within the return");
    assert!(acquired);
}
