// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

/// Independent limits for executor workers, blocking operations, and timers. Cleanup has its own worker and bounded queue.
#[derive(Clone, Copy, Debug)]
pub struct NativeOptions {
    /// Number of work-stealing task workers. Must be nonzero.
    pub worker_count: usize,
    /// Number of blocking threads, started together on first blocking use. Must be nonzero.
    pub blocking_thread_count: usize,
    /// Maximum admitted blocking operations, queued and running. Must be nonzero.
    pub blocking_operation_count_limit: usize,
    /// Reserve at least this many simultaneous timer registrations per worker. Must be nonzero. A full owning queue returns `WouldBlock`; spare capacity on other workers is not borrowed.
    pub timer_capacity: usize,
    /// Rescue timers stranded behind a stuck worker; see `NativeExecutorOptions::stall_rescue`. Enabled by default.
    pub stall_rescue: bool,
}
impl Default for NativeOptions {
    fn default() -> Self {
        Self {
            worker_count: std::thread::available_parallelism().map_or(1, usize::from),
            blocking_thread_count: 4,
            blocking_operation_count_limit: 64,
            timer_capacity: 1024,
            stall_rescue: true,
        }
    }
}
