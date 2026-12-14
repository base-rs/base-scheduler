# Selector Affinity

## Requirement

A Native selector worker may declare itself **affine** (`SelectorWorker::affine`). Then:

1. **Tasks stay where their I/O is.** No other worker takes a runnable task from an affine worker's local ready queues (both generations) while that worker is making progress. Its remote inbox stays stealable, as do the local queues of every worker that is not affine.
2. **Stranded work still progresses.** Stall rescue's requirement 1 ([stall rescue](stall-rescue.md#1-stranded-ready-work-progresses-while-a-worker-is-idle-native-quality-of-implementation)) holds for affine workers too: runnable tasks queued on an affine worker that has not reached a turn boundary for longer than the stall threshold *S* become stealable within a bound of about 2*S* while any other worker of the scheduler is idle. An affine worker that the stall monitor marks stuck is stealable at once, as any worker is.
3. **Nothing changes for other selectors.** A scheduler whose workers are not affine (the readiness selector, io_uring, and any selector that does not override `affine`) schedules, steals and wakes exactly as before, and its echo performance does not regress beyond the benchmark noise floor.
4. **Affinity costs the affine worker nothing per task.** Detection adds no clock reads, stores or wakes to an affine worker's turn or batch; the watching is done by idle workers.

## Rationale

The base-kernel selector keeps each connection in a network shard that one worker polls, behind a lock that tasks on any worker take. Native's idle workers steal tasks that the owning worker's driver turn woke, run them on another CPU, and the task's next event brings it back. In the base-kernel echo benchmark (4 workers, 32 connections) 40% of shard lock acquisitions came from a CPU other than the owner's and 80% of those found the lock held: about 60% of guest CPU time was spinning. With stealing disabled, cross-CPU acquisitions fell to almost none and throughput rose by about a quarter. Moving connections to their task's CPU instead (receive flow steering) did not help: stolen tasks return home within a few operations, so each steal became a migration. The maintainer chose to keep such tasks with their worker while preserving stall rescue (base-kernel, December 2026).

For the readiness and io_uring selectors a steal costs little, and the [driver-wakes](../benchmarks/echo/results/driver-wakes/readme.md) measurements rejected restricting steals there, so affinity is opt-in.

## Scope

`base_scheduler_selector::SelectorWorker::affine`, Native's worker loop, steal search, idle path and wake fan-out (`crates/native/src/worker.rs`), and their interaction with stall rescue. Initial placement of spawned tasks, remote wakes, timers and the stall monitor are unchanged.

## Mechanism

- A worker records whether its selector worker is affine when it enters its driver.
- The steal search skips an affine victim's local queues unless the victim is marked stuck or this worker judged it stuck (below); it still searches the victim's inbox.
- **Watching.** An idle worker, before it parks, looks for an affine victim that is not sleeping and has tasks in its local queues. It remembers the victim's heartbeat (its turn counter) and the time, and parks for at most *S*. If, when it looks again at least *S* later, the victim's heartbeat has not moved and it still holds queued tasks, it steals from it. One clock read per idle search, and only while such a victim exists.
- A worker pushing a task into an affine worker's own queue, or starting a batch with more than one task, still wakes an idle worker as Native does for every worker, so that one is available to watch; the woken worker finds nothing to steal and watches instead. This keeps the wake pattern, and its cost, as it was.

## Validation

- **Requirement 1:** unit tests that the steal search skips an affine victim's local queues and still takes its inbox, and takes them from a victim marked stuck or judged stuck.
- **Requirement 2:** the scenario `runnable_tasks_queued_behind_a_long_poll_run_on_another_worker`, run with an affine selector: tasks queued behind a held poll run on another worker while the poll is held. Watching's transitions are unit-tested.
- **Requirement 3:** inspection that every new branch depends on the affine flag, and the echo benchmark (`benchmarks/echo`, `quick.py echo`) for the readiness and io_uring backends, the change against the base branch interleaved over at least 10 rounds, CPU µs per request and throughput within the baseline's own spread.
- **Requirement 4:** inspection of the worker loop and batch path.
- **Effect:** base-kernel's echo benchmark with its selector affine: cross-CPU shard lock acquisitions and spins per request against stealing as before.
