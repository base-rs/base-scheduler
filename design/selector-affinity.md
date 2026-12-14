# Selector Affinity

## Requirement

A Native selector worker may declare itself **affine** (`SelectorWorker::affine`). Then:

1. **Tasks stay where their I/O is.** No other worker takes a runnable task from an affine worker's local ready queues (both generations) while that worker reaches a turn boundary (`run_loop`'s timer pass and driver turn) at least every stall threshold *S*. Two cases count as not reaching one, as in stall rescue: a batch of short polls that outlasts *S* ([decision 13](stall-rescue.md#decisions)), and the stall monitor's stuck mark, which stays up to its period *P* after the worker recovers. Its remote inbox stays stealable, as do the local queues of every worker that is not affine.
2. **Stranded work still progresses.** Stall rescue's requirement 1 ([stall rescue](stall-rescue.md#1-stranded-ready-work-progresses-while-a-worker-is-idle-native-quality-of-implementation)) holds for affine workers too, with each affine worker watched independently, so that no number of healthy affine workers hides a stalled one: while any other worker of the scheduler is idle, runnable tasks queued on an affine worker become stealable at most 2*S* after its last turn boundary, plus the idle worker's park and wake latency. With *S* = 1 ms that is stall rescue's *T* of 2 ms, and runnable tasks there, which other workers could take at once, now wait up to that long: the price of affinity, paid only by selectors that opt in. An affine worker that the stall monitor marks stuck is stealable at once, as any worker is. With rescue switched off (`stall_rescue: false`), idle workers do not watch and the monitor does not run, so an affine worker's local queues are never taken from: its tasks wait for it, as all stranded work does without rescue.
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
- **Watching.** An idle worker, before it parks, looks at every affine worker that is not sleeping and has tasks in its local queues. For each, it remembers the worker's heartbeat (its turn counter) and the time it first saw that heartbeat, and parks at most until the earliest of them could be judged stuck. One whose heartbeat has not moved for *S* while it still holds queued tasks is judged stuck, and the idle worker steals from it. One clock read per idle search, and only while such a worker exists.
- A worker pushing a task into an affine worker's own queue, or starting a batch with more than one task, still wakes an idle worker as Native does for every worker, so that one is available to watch; the woken worker finds nothing to steal and watches instead. This keeps the wake pattern, and its cost, as it was.

## Validation

- **Requirement 1:** unit tests that the steal search skips an affine victim's local queues and still takes its inbox, and takes them from a victim marked stuck or judged stuck.
- **Requirement 2:** the scenario `runnable_tasks_queued_behind_a_long_poll_run_on_another_worker`, run with an affine selector: tasks queued behind a held poll run on another worker while the poll is held. Watching's transitions are unit-tested, including a busy affine worker beside a stuck one (`a_busy_affine_worker_does_not_hide_a_stuck_one`) and rescue switched off.
- **Requirement 3:** inspection that every new branch depends on the affine flags, and measurement by stall rescue's method ([decision 11](stall-rescue.md#decisions)): on hana, pinned, under the exclusive host lock, 9 paired, randomly ordered runs of the base branch and the change for the echo benchmark (`benchmarks/echo`) with the readiness (`native`, `native-poll`) and io_uring backends at 1 and 4 workers, unrestricted and at a fixed offered rate, and the spawn benchmark, which exercises the steal search. "Unchanged" means the change's median lies inside the base branch's min–max range for each case.
- **Requirement 4:** inspection of the worker loop and batch path.
- **Effect:** base-kernel's echo benchmark with its selector affine: cross-CPU shard lock acquisitions and spins per request against stealing as before, and the cost of watching: idle workers' wakes per second and idle CPU while affine workers hold tasks, and the wakes that now find nothing to steal.
