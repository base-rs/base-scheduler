// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

/// Limits for the Tokio adapter's blocking operations. Cleanup has its own worker and bounded queue.
#[derive(Clone, Copy, Debug)]
pub struct TokioOptions {
    /// Number of blocking threads, started together on first blocking use. Must be nonzero.
    pub blocking_thread_count: usize,
    /// Maximum admitted blocking operations, queued and running. Must be nonzero.
    pub blocking_operation_count_limit: usize,
}

impl Default for TokioOptions {
    fn default() -> Self {
        Self {
            blocking_thread_count: 4,
            blocking_operation_count_limit: 64,
        }
    }
}
