// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

/// Limits for synchronous Tokio adapter work. Cleanup has its own worker and bounded queue.
#[derive(Clone, Copy, Debug)]
pub struct TokioOptions {
    /// Number of blocking threads, started together on first blocking use. Must be nonzero.
    pub blocking_thread_count: usize,
    /// Maximum admitted jobs, including queued and running work. Must be nonzero.
    pub capacity: usize,
}

impl Default for TokioOptions {
    fn default() -> Self {
        Self {
            blocking_thread_count: 4,
            capacity: 64,
        }
    }
}
