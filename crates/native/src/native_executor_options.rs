// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::TaskPlacement;

/// Task and clock limits when composing with an independently configured selector.
#[derive(Clone, Copy, Debug)]
pub struct NativeExecutorOptions {
    /// Number of task workers. Must be nonzero.
    pub worker_count: usize,
    /// Reserve at least this many simultaneous timer registrations per worker, 16,384 by default, at about 112 bytes each on 64-bit targets. Must be nonzero. A task's timer registers on the worker that polls it (a root future's or another thread's are spread round robin), so one worker may receive every task's timers, as when one worker serves all of a server's connections: size this for the total a program holds at once, not a share per worker. A full owning queue refuses a registration at once with `WouldBlock` rather than blocking, and spare capacity on other workers is not borrowed. A timer that has fired keeps its slot until the future that waited on it completes or is dropped, and a `NativeTimer` whose wait was dropped keeps its registration until a later wait on it completes or the timer is dropped. `NativeScheduler::timer_capacity` reports the capacity reserved.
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
            timer_capacity: 16_384,
            stall_rescue: true,
            placement: TaskPlacement::WorkStealing,
        }
    }
}
