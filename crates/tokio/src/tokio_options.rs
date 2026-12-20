// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

/// Limits for the Tokio adapter's blocking operations. Cleanup has its own worker and bounded queue.
///
/// When blocking operations are very short and CPU-bound, keep the runtime's worker count plus `blocking_operation_thread_count` within the available cores, or raise `blocking_operation_queue_length_limit` so that callers seldom wait: a caller woken from a blocking thread can otherwise wait milliseconds for a worker on an oversubscribed host.
#[derive(Clone, Copy, Debug)]
pub struct TokioOptions {
    /// Number of threads that run blocking operations, started together on first blocking use. Must be nonzero.
    pub blocking_operation_thread_count: usize,
    /// Admission keeps at most the thread count plus this many blocking operations running or waiting in a first-in-first-out queue for a thread; further `spawn_blocking` calls wait in admission, in first-in-first-out order, until there is room. Zero means no queue: a call is admitted only when a thread is free.
    pub blocking_operation_queue_length_limit: usize,
}

impl Default for TokioOptions {
    fn default() -> Self {
        Self {
            blocking_operation_thread_count: 4,
            blocking_operation_queue_length_limit: 64,
        }
    }
}
