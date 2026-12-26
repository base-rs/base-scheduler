// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{Cancellation, Cancelled, OwnedBuffer};
use std::future::Future;

/// A bounded, shareable source of exclusively writable, stable receive storage, handed out as [`OwnedBuffer`]s. Clones share the same buffers. Completed buffers and the shared buffers made from them retain storage independently of pool handles, receivers, and polling threads; the final owner makes that slot reusable.
///
/// Published receive buffers count against the pool, including while an accepted receive is idle. Use a separate pool for independently required scratch buffers or file pipelines. The scheduler's portable factory supplies a shared total budget; concrete backend experiments may document a different capacity distribution.
///
/// Acquisition returns a buffer whose window is a fully initialized `buffer_size()` bytes with at least `alignment()` alignment. Its previous contents are unspecified. Exhaustion waits with cancellation instead of growing the pool. Retained shared buffers and accepted I/O count against the pool until their access retires, including after future abandonment. Kernel registration and publication are implementation details; neither may grant concurrent access to an acquired buffer.
///
/// A pool wakes the waker that a pending `acquire` registered after releasing any list of waiters, as base-buffer's pool, which [`HeapBufferPool`](crate::HeapBufferPool) wraps, does, so within `wake` that waker may return a buffer of the same pool, or poll or drop a pending `acquire` of it. A [`Cancellation`] wakes its waiters after releasing every lock too, so the same holds within a signal's delivery.
pub trait BufferPool: Clone + Send + Sync + 'static {
    /// The total number of buffers, including acquired and published ones, rather than the number currently free. Worker-local caches are part of this total.
    fn buffer_count(&self) -> usize;
    /// The initialized length, in bytes, of each acquired buffer.
    fn buffer_size(&self) -> usize;
    /// The minimum alignment, in bytes, of each acquired buffer's first byte.
    fn alignment(&self) -> usize;

    /// Acquire immediately, or return `None` without waiting for capacity.
    fn try_acquire(&self) -> Option<OwnedBuffer>;

    /// Pre-cancellation leaves capacity unchanged. Acquisition wins a subsequent cancellation race. Dropping or forgetting a pending acquisition must not release storage still accessible by another owner.
    fn acquire(
        &self,
        cancellation: &Cancellation,
    ) -> impl Future<Output = Result<OwnedBuffer, Cancelled>> + Send;
}
