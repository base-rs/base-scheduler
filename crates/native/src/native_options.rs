// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

/// Independent limits for executor workers, blocking operations, and timers. Cleanup has its own worker and bounded queue.
#[derive(Clone, Copy, Debug)]
pub struct NativeOptions {
    /// Number of work-stealing task workers. Must be nonzero.
    pub worker_count: usize,
    /// At most this many blocking operations run at once, each on its own thread; the pool starts this many threads on first blocking use. Up to sixteen times as many more wait in a first-in-first-out queue, and further `spawn_blocking` calls wait in admission until an operation finishes. Must be nonzero.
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
            blocking_operation_count_limit: 4,
            timer_capacity: 1024,
            stall_rescue: true,
        }
    }
}
