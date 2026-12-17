// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

/// Limits for synchronous work. Cleanup uses a separate worker with the same admission capacity.
#[derive(Clone, Copy, Debug)]
pub struct SelectorOptions {
    /// Number of blocking threads, started together on first blocking use. Must be nonzero.
    pub blocking_thread_count: usize,
    /// Maximum admitted blocking jobs, including queued and running work. Must be nonzero.
    pub capacity: usize,
}
impl Default for SelectorOptions {
    fn default() -> Self {
        Self {
            blocking_thread_count: 4,
            capacity: 64,
        }
    }
}
