// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use std::{io, task::Waker, time::Duration};

/// When an executor's monitor next wants a pass, as its last pass returned it to the host.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MonitorWait {
    /// This long after the pass returned, or sooner if woken.
    After(Duration),
    /// When woken.
    UntilWoken,
    /// Never: the executor has finished, and the host drops the pass.
    Finished,
}

/// Runs an executor's monitor, which rescues work stranded behind a worker stuck in one poll or batch: its passes, one at a time, each when the one before asked (`MonitorWait`), or sooner when woken.
///
/// The monitor is useful only while it runs on a processor that the stuck worker does not hold. An executor gives it a thread of its own by default, which suits a platform whose threads move to whichever processor is free. A platform whose threads stay where they are placed, so that a thread shares its processor with a worker that may never yield it, offers a host instead (`SelectorDriver::monitor_host`), such as one that runs each pass on a processor that is idle. Such a host gives up the monitor's passes while every processor is busy, when a thread of its own would have competed for one: rescue then waits until some processor idles. The executor's bound on rescue, which holds only while a worker is idle, still holds wherever an idle worker leaves its processor idle, as it does unless another thread placed there keeps it busy.
pub trait MonitorHost: Send + 'static {
    /// Begin running `pass`, with its first pass promptly, and return the waker that brings its next pass sooner. If the host cannot start, it returns the error, having started nothing that calls `pass`, and drops `pass`. An executor may also drop a host without starting it.
    ///
    /// **Passes.** One runs at a time: `pass` is `FnMut` without `Sync`. A wake happens before the next pass, and a wake while a pass runs makes the next one run promptly once it returns, as an `unpark` before a `park` does. Passes must not run on the executor's own workers, since a pass schedules the tasks it rescues as a thread outside the executor does, and on a worker they would stay with that worker.
    ///
    /// **Ending.** After a pass returns `Finished`, or unwinds, the host calls `pass` no more and drops it promptly, since the executor's shutdown waits for that; it may instead abort. Later wakes do nothing.
    ///
    /// **Reentrancy.** A pass may block briefly on the executor's locks, and invokes arbitrary wakers, including the selector's own and this waker; dropping `pass` may too. A pass, or dropping `pass`, may free the executor's state, with this waker, on the host's thread. The waker is woken from any thread, including within a pass and within a driver turn. So the host runs and drops passes, and wakes, without holding a lock that a waker or a driver turn may take.
    fn start(self: Box<Self>, pass: Box<dyn FnMut() -> MonitorWait + Send>) -> io::Result<Waker>;
}
