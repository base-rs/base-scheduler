# Worker and Reactor Progress Boundaries

## Requirement

Worker-driven selectors publish operation results through completion state and ordinary task wakeups. Completion collection must not poll application futures inline. When publishing a collected finite event/CQ snapshot, the owning worker finishes that snapshot before returning to application polling; another worker may consume published wakeups concurrently. A terminal driver error may stop dispatch and close/wake the affected group instead; normal snapshot publication is not a requirement to continue using a failed driver.

Before entering a blocking wait, the worker/driver combination must preserve racing runnable publications, accepted commands, timer changes and shutdown notifications through rechecking or a retained interrupt/permit. A driver which has published work that can make tasks runnable must return to the executor instead of waiting for its own thread to interrupt it. An io_uring output caller owed an issuance acknowledgment must be allowed to resume without first waiting for that output's completion; staging alone is not issuance.

Progress optimizations must preserve the existing cancellation, buffer ownership, original-operation retirement and shutdown contracts in [the interface design](../context/design.md). Ready borrowed transfers complete their payload access within the poll; reactor batching cannot retain borrowed payload pointers. Registration reclamation must account for collected events and all kernel-visible lifetimes.

## Rationale

The HTTP performance investigation found both avoidable per-operation work and results delayed across worker/reactor boundaries. A cohesive model guides subsequent research and implementation. Batching necessary work must not lose wakeups, require an interrupt from the executing thread, conflate issuance with completion, or shorten resource ownership.

## Scope

Native workers composed with worker-driven readiness or io_uring selectors, including idle transitions, completion publication, output issuance, cancellation, abandonment and shutdown. Independently driven selectors retain their operation/ownership contracts but do not adopt Native's ready-queue policy.

This document does not require a fixed task budget, preemption, a maximum batch duration, a numerical latency guarantee, or one universal submission policy. The current two-queue policy and candidate policies are explained in [the execution guide](../context/execution.md).

## Shutdown ordering

Native's workers exit once the scheduler has closed and no task future or runnable remains (`Shared::finished`: `closed`, then `remaining`, the count of live task futures, then `outstanding`, the count of runnables, each a plain acquire load). A worker that finds it not finished goes to sleep as for any other idle wait: it stores its sleeping flag, issues its idle `SeqCst` fence and rechecks before it parks. Three parties race at shutdown:

- **Closure** (`TaskService::close`) stores `closed` with release ordering, issues a `SeqCst` fence and then swaps each worker's flag, unparking every worker it finds sleeping (`Shared::wake_all_fenced`).
- **Retirement** decrements a count on the worker that ran the task: a runnable's in `Shared::retire_runnable`, a task future's in `TaskRegistration::drop`. Each then loads `closed`, and wakes every worker, unfenced, if it reads the scheduler closed (and, for a runnable, finished).
- **Exit**: a worker that finds the scheduler finished leaves its loop and, once `work` has returned, issues a `SeqCst` fence and swaps every worker's flag (`run_loop`).

The ordering argument uses the rule of C++20 [atomics.order] that Rust adopts: if an atomic write *A* is sequenced before a `SeqCst` fence *X*, a fence *Y* is sequenced before a read *B* of the same object, and *X* precedes *Y* in the single total order *S* of `SeqCst` operations, then *B* observes *A* or a later write. Take the worker *A* whose decrement *R* takes a count to zero for the last time.

- If *A* next finds the scheduler finished at the top of its loop, it read `closed` true, so closure happened before, and it exits. Its exit fence *F*<sub>E</sub> follows *R*. Any other worker *W* that stores its flag and fences (*F*<sub>W</sub>) either does so after *F*<sub>E</sub> in *S*, so its recheck observes *R* and closure, or before, so *A*'s swap after *F*<sub>E</sub> observes *W*'s flag and unparks *W*, after which *W* happens after *R*.
- If *A* goes to sleep instead, its idle fence *F*<sub>A</sub> follows *R*. If closure's fence *F*<sub>C</sub> precedes *F*<sub>A</sub>, *A*'s recheck observes `closed`; it observes its own *R*, so it finds the scheduler finished, unless the other count's last decrement, on another worker *B*, is not yet visible to it. Then *A* and *B* each fenced after their decrements, and whichever fenced later in *S* observes both decrements, exits, and wakes the other as in the first case. If *F*<sub>A</sub> precedes *F*<sub>C</sub>, closure's swap observes *A*'s flag and unparks it, and every worker whose idle fence follows *F*<sub>C</sub>, as the fence of any worker closure unparks does, observes *R*.

So no worker sleeps after closure with the counts at zero, whatever retirement reads of `closed`. Neither retirement nor the idle path pays for this: the fences are on closure and exit, once each per scheduler and per worker. Without closure's fence, a worker going to sleep could load `closed` from before closure while closure's swap read its flag from before the worker stored it, as C++20 allows for a release store followed by a `SeqCst` swap; without the exit wake, a worker could read a count from before another worker's last decrement, as that worker read `closed` from before closure, and sleep with nothing left to wake it. Neither outcome is possible on x86-64 or AArch64 as Rust compiles these operations, since their swaps and read-modify-writes are full barriers, but the language permits both. A task future dropped by `TaskRegistration::drop` is also ordered by the `SeqCst` fence with which event-listener 5's `Event::notify` begins, which that crate does not promise; the exit wake does not depend on it.

The argument assumes that each count's last decrement happens on a worker that goes on to its idle path or its exit: every task future is destroyed by a run of its runnable ([exclusive placement](exclusive-placement.md), requirement 5), on a worker. A worker whose thread ends by panicking does not issue the exit wake.

## Validation

Inspect worker queue publication, idle fencing/rechecking, driver wait decisions, event/CQ dispatch and reclamation, and issuance receipt accounting. Exercise local and remote wakes racing idle preparation, callback reentrancy, busy command queues, immediate completions, abandoned operations, cancellation before original completion, pending output receipts, and graceful driver shutdown. Apply the existing urgent-data requirement to affected socket paths.

For performance changes, identify the cost or stage delay being removed, retain the baseline/source configuration, and compare equivalent operation semantics, task topology, CPU placement and build settings. Measure fixed-rate latency at the same offered rate separately from unrestricted throughput and process CPU. Report noise and failed or inconclusive experiments. No numerical regression threshold has been agreed; measurements justify a policy choice rather than creating an implicit service-level guarantee. Stall rescue has its own agreed budgets, recorded in [stall rescue](stall-rescue.md) (decision 4), which apply only to that change.
