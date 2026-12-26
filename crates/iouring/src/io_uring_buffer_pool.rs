// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_scheduler::*;
use std::io;

/// Shared reusable payload storage for demand-driven reads, handed out as [`OwnedBuffer`]s. Completed buffers remain valid independently of the pool and return storage after their final owner retires.
#[derive(Clone)]
pub struct IoUringBufferPool(HeapBufferPool);

impl IoUringBufferPool {
    pub(crate) fn new(options: BufferPoolOptions) -> io::Result<Self> {
        HeapBufferPool::with_options(options).map(Self)
    }
}

// The slots behind the pool, for base-buffer's stream buffers and lists.
impl Provider for IoUringBufferPool {
    #[inline]
    fn allocate(&self, payload: usize) -> Option<OwnedBuffer> {
        self.0.allocate(payload)
    }

    #[inline]
    fn slot_pool(&self) -> Option<&SlotPool> {
        self.0.slot_pool()
    }
}

impl BufferPool for IoUringBufferPool {
    fn buffer_count(&self) -> usize {
        self.0.buffer_count()
    }
    fn buffer_size(&self) -> usize {
        self.0.buffer_size()
    }
    fn alignment(&self) -> usize {
        self.0.alignment()
    }
    fn try_acquire(&self) -> Option<OwnedBuffer> {
        self.0.try_acquire()
    }
    async fn acquire(&self, cancellation: &Cancellation) -> Result<OwnedBuffer, Cancelled> {
        self.0.acquire(cancellation).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The pool provides its slots to base-buffer's stream buffers and lists:
    // what one takes from them, the pool no longer has.
    #[test]
    fn the_pool_provides_its_slots() {
        let pool = IoUringBufferPool::new(BufferPoolOptions::new(1, 8)).unwrap();
        let segment = pool.allocate(8).unwrap();
        assert!(pool.try_acquire().is_none());
        drop(segment);
        assert!(pool.try_acquire().is_some());
        // A stream buffer takes slots from the pool itself.
        let slot = pool.slot_pool().unwrap().try_acquire().unwrap();
        assert!(pool.try_acquire().is_none());
        drop(slot);
    }
}
