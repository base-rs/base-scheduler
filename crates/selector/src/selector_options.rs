// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

/// Limits for blocking operations. Cleanup has its own worker and bounded queue.
#[derive(Clone, Copy, Debug)]
pub struct SelectorOptions {
    /// At most this many blocking operations run at once, each on its own thread; the pool starts this many threads on first blocking use. Up to sixteen times as many more wait in a first-in-first-out queue, and further `spawn_blocking` calls wait in admission until an operation finishes. Must be nonzero.
    pub blocking_operation_count_limit: usize,
}
impl Default for SelectorOptions {
    fn default() -> Self {
        Self {
            blocking_operation_count_limit: 4,
        }
    }
}
