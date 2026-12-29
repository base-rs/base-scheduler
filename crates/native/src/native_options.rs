// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::TaskPlacement;

/// Independent limits for executor workers, blocking operations, and timers. Cleanup has its own worker and bounded queue.
#[derive(Clone, Copy, Debug)]
pub struct NativeOptions {
    /// Number of task workers. Must be nonzero.
    pub worker_count: usize,
    /// Number of threads that run blocking operations, started together on first blocking use. Must be nonzero.
    pub blocking_operation_thread_count: usize,
    /// Admission keeps at most the thread count plus this many blocking operations running or waiting in a first-in-first-out queue for a thread; further `spawn_blocking` calls wait in admission, in first-in-first-out order, until there is room. Zero means no queue: a call is admitted only when a thread is free.
    pub blocking_operation_queue_length_limit: usize,
    /// Reserve at least this many simultaneous timer registrations per worker. Must be nonzero. A full owning queue returns `WouldBlock`; spare capacity on other workers is not borrowed.
    pub timer_capacity: usize,
    /// Rescue timers stranded behind a stuck worker, and under `TaskPlacement::WorkStealing` tasks queued on an affine selector worker; see `NativeExecutorOptions::stall_rescue`. Enabled by default.
    pub stall_rescue: bool,
    /// Whether tasks may move to idle workers; see `NativeExecutorOptions::placement`. `TaskPlacement::WorkStealing` by default.
    pub placement: TaskPlacement,
}
impl Default for NativeOptions {
    fn default() -> Self {
        Self {
            worker_count: std::thread::available_parallelism().map_or(1, usize::from),
            blocking_operation_thread_count: 4,
            blocking_operation_queue_length_limit: 64,
            timer_capacity: 1024,
            stall_rescue: true,
            placement: TaskPlacement::WorkStealing,
        }
    }
}
