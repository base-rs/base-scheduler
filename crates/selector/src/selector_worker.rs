// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use std::{io, task::Waker, time::Duration};

/// An entered I/O driver owned exclusively by an executor worker.
///
/// Completion processing publishes results and wakes tasks; it must not poll application futures. The executor polls its ready queue after the entire bounded completion batch has been published. Other workers may steal published tasks immediately, unless the executor keeps tasks on their workers, as Native's exclusive placement does (`TaskPlacement::Exclusive`).
pub trait SelectorWorker {
    /// A wakeup which interrupts an event wait, including when waking races preparation to sleep. Calling it after driver retirement must be harmless.
    fn waker(&self) -> Waker;

    /// Stop admission and begin retiring accepted work without synchronously waiting.
    fn close(&mut self);

    /// Publish a bounded batch of completions and wait at most `timeout`. Zero is nonblocking; `None` permits an indefinite event wait. Check local and remote submissions before waiting. After publishing completions or otherwise waking tasks, return without waiting so the executor can poll those tasks; the executor need not interrupt a driver from its own thread. Return `true` when closed and drained. An error permanently stops the driver and must notify its waiters while preserving any storage still accessible to the OS.
    fn turn(&mut self, timeout: Option<Duration>) -> io::Result<bool>;

    /// Whether tasks that this worker's turns wake should stay with its executor worker: for a selector whose I/O state is cheapest to use from the worker that polls it, such as one guarding that state with a lock per worker. Native then takes tasks from an affine worker's local queues only once it stops reaching turn boundaries, as `design/selector-affinity.md` describes, and under exclusive placement never. Native reads it once, when the worker enters its driver. Idle workers watching an affine worker wait in their own turns with timeouts below a millisecond, so a selector that declares affinity should honour short timeouts, or stalled work waits longer to be taken. Defaults to `false`.
    fn affine(&self) -> bool {
        false
    }
}
