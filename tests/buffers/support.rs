// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_scheduler::*;

// An immutable owner, which is `IoBuf` but not `IoBufMut`.
pub struct ReadOnly(pub Vec<u8>);

impl AsRef<[u8]> for ReadOnly {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

// SAFETY: The immutable owner retains one initialized heap allocation with a stable range across moves, and exposes no mutable aliases.
unsafe impl IoBuf for ReadOnly {}

// A distinct pool ensures generic consumers do not depend on the heap implementation's concrete pool type.
#[derive(Clone)]
pub struct TestPool(pub HeapBufferPool);

impl BufferPool for TestPool {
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
