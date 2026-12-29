// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::TaskPlacement;

/// Task and clock limits when composing with an independently configured selector.
#[derive(Clone, Copy, Debug)]
pub struct NativeExecutorOptions {
    /// Number of task workers. Must be nonzero.
    pub worker_count: usize,
    /// Reserve at least this many simultaneous timer registrations per worker. Must be nonzero. A full owning queue returns `WouldBlock`; spare capacity on other workers is not borrowed.
    pub timer_capacity: usize,
    /// Fire timers held by a worker that is stuck inside one poll or batch, from an idle worker or a monitor thread, so they are not stranded behind it. A worker is treated as stuck once one of its timers has been due for about a millisecond without being collected; under `TaskPlacement::WorkStealing`, wakes then avoid it. Under work stealing, stall rescue also lets idle workers take tasks queued on an affine selector worker that stops reaching turn boundaries (`SelectorWorker::affine`); without stall rescue, those tasks wait for that worker. Under `TaskPlacement::Exclusive`, only timers are rescued, and every task waits for its worker. Enabled by default; disable it for diagnostics, benchmarks and deterministic tests. Blocking work should still be declared with `spawn_blocking`.
    pub stall_rescue: bool,
    /// Whether tasks may move to idle workers (`TaskPlacement`). `TaskPlacement::WorkStealing` by default.
    pub placement: TaskPlacement,
}

impl Default for NativeExecutorOptions {
    fn default() -> Self {
        Self {
            worker_count: std::thread::available_parallelism().map_or(1, usize::from),
            timer_capacity: 1024,
            stall_rescue: true,
            placement: TaskPlacement::WorkStealing,
        }
    }
}
