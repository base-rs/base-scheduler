// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

/// Whether a task may run on a worker other than the one it is queued on (`design/exclusive-placement.md`).
///
/// Under either placement, a spawned task is queued on the workers in turn, or on the one `NativeScheduler::spawn_on_worker` names, and a task woken by a worker's driver turn moves to that worker, which owns the registration or ring operation that woke it. What differs is whether other workers may take it from there.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum TaskPlacement {
    /// Idle workers take runnable tasks queued on busy ones: from their inboxes, and from their local queues unless their selector workers are affine (`SelectorWorker::affine`). With stall rescue on, tasks stranded behind a stuck worker, including an affine one, move to an idle worker.
    #[default]
    WorkStealing,
    /// Every task runs on the worker it is queued on, and no worker takes another's tasks, from its local queues or its inbox. A task queued behind a busy or stuck worker waits for it. Stall rescue still fires a stuck worker's due timers, so that root futures' sleeps and deadlines routed there progress, but the tasks those timers wake queue on their own workers. A wake of an idle worker wakes only the task's own worker. Suits a selector whose workers own their I/O, such as one network queue each, where the application, not the scheduler, balances load across workers, and uniform load otherwise: a busy long-lived task stays on the worker that owns its I/O for as long as it lives, where work stealing would spread it (`performance/investigation-2026-12-31-connection-placement.md`).
    Exclusive,
}
