// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

/// Limits for the Tokio adapter's blocking operations. Cleanup has its own worker and bounded queue.
#[derive(Clone, Copy, Debug)]
pub struct TokioOptions {
    /// At most this many blocking operations run at once; further `spawn_blocking` calls wait until one finishes. The pool starts this many threads on first blocking use. Must be nonzero.
    pub blocking_operation_count_limit: usize,
}

impl Default for TokioOptions {
    fn default() -> Self {
        Self {
            blocking_operation_count_limit: 4,
        }
    }
}
