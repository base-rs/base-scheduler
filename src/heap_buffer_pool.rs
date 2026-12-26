// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{BufferLease, BufferPoolOptions, Cancellation, Cancelled, Provider, SlotPool};
use std::{
    future::{Future, poll_fn},
    io,
    pin::pin,
    task::Poll,
};

/// A bounded, shareable collection of stable initialized slots in one contiguous slab: base-buffer's [`SlotPool`], waiting with cancellation. Construction reserves all payload storage; acquiring, splitting, freezing, slicing, and returning leases allocate no payload or reference-count wrappers.
///
/// Pools may be shared across connections and file pipelines. Exhaustion waits with cancellation instead of growing the pool. Retained views count against capacity. This portable implementation of `BufferPool` uses a heap allocation. Backends may supply another pool implementation with the same ownership contract.
///
/// The pool wakes its waiters after releasing their list, as base-buffer's [`SlotPool`] does, so a waker the pool wakes may return a slot of the same pool, or poll or drop a pending `acquire` of it, within `wake`. A [`Cancellation`] keeps one rule. A wait that registers on a signal's event, `cancelled` or `stop_requested` on a signal that is not [watched](Cancellation::watch), and `stop_requested` on any [deferred child](Cancellation::deferred_child), watched or not, is woken while the event holds its list of waiters. So while an event wakes its waiters on a thread, nothing that runs on that thread within the delivery, a waker it wakes or a wake that waker causes in turn, such as the pool's when the waker returns a slot, polls or drops a wait registered on any signal's event, such as a pending `acquire` given an unwatched signal: on the same event it would take the list again and never return, and on another, two threads delivering two signals could each wait for the other's list. Other waits on a watched signal, `cancelled`, and `stop_requested` on a signal that is not a deferred child, are woken through its watch, outside every lock, and are free of the rule, as are the pool's own waits. Notifications made within a wake, as by `cancel`, are queued and delivered after it, so other signal operations stay free to call, except once the thread's queue is destroyed, as during thread-local destruction, when they are delivered directly. Leases are dropped in task context, never in an interrupt handler, as base-buffer's [`SlotPool`] states.
#[derive(Clone)]
pub struct HeapBufferPool(SlotPool);

impl HeapBufferPool {
    /// Reserve `buffer_count` slots of `buffer_size` bytes each, with an alignment of 1. This is [`with_options`](Self::with_options) applied to [`BufferPoolOptions::new`].
    pub fn new(buffer_count: usize, buffer_size: usize) -> io::Result<Self> {
        Self::with_options(BufferPoolOptions::new(buffer_count, buffer_size))
    }

    /// Reserve one contiguous initialized allocation. Slot starts satisfy the requested alignment; padding is outside the usable payload budget.
    ///
    /// Returns [`io::ErrorKind::InvalidInput`] if `buffer_count` or `buffer_size` is zero, the alignment is not a power of two, or the total allocation is not representable.
    pub fn with_options(options: BufferPoolOptions) -> io::Result<Self> {
        Ok(Self(SlotPool::with_options(options)?))
    }

    /// The total number of slots, including leased and frozen ones.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.0.capacity()
    }

    /// The usable length, in bytes, of each slot.
    #[inline]
    pub fn buffer_size(&self) -> usize {
        self.0.buffer_size()
    }

    /// The requested minimum alignment, in bytes, of each slot's first byte.
    #[inline]
    pub fn alignment(&self) -> usize {
        self.0.alignment()
    }

    /// Acquire exclusive writable storage immediately, or return `None` without allocating.
    #[inline]
    pub fn try_acquire(&self) -> Option<BufferLease> {
        self.0.try_acquire()
    }

    /// Wait for one lease. Pre-cancellation leaves capacity unchanged; a successfully acquired lease wins a later cancellation race.
    pub async fn acquire(&self, cancellation: &Cancellation) -> Result<BufferLease, Cancelled> {
        cancellation.check()?;
        if let Some(buffer) = self.0.try_acquire() {
            return Ok(buffer);
        }
        let mut cancelled = pin!(cancellation.cancelled());
        let mut acquired = pin!(self.0.acquire());
        poll_fn(|context| {
            if cancelled.as_mut().poll(context).is_ready() {
                return Poll::Ready(Err(Cancelled));
            }
            acquired.as_mut().poll(context).map(Ok)
        })
        .await
    }
}

impl Provider for HeapBufferPool {
    #[inline]
    fn slot_pool(&self) -> &SlotPool {
        &self.0
    }
}

impl crate::BufferPool for HeapBufferPool {
    type Buffer = BufferLease;
    fn capacity(&self) -> usize {
        HeapBufferPool::capacity(self)
    }
    fn buffer_size(&self) -> usize {
        HeapBufferPool::buffer_size(self)
    }
    fn alignment(&self) -> usize {
        HeapBufferPool::alignment(self)
    }
    fn try_acquire(&self) -> Option<Self::Buffer> {
        HeapBufferPool::try_acquire(self)
    }
    async fn acquire(&self, cancellation: &Cancellation) -> Result<Self::Buffer, Cancelled> {
        HeapBufferPool::acquire(self, cancellation).await
    }
}
