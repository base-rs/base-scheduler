# Performance Investigation: Wake cost at low concurrency

## Identity and status

- Investigation ID: `performance/investigation-2026-12-31-wake-cost`.
- Date and author/reviewer: 31 December 2026; Claude for Samuel Williams.
- Evidence class: screening.
- Evidence validity:
  - **Valid for the one-pair ping-pong's costs and system calls.** Main's wall time and kernel instructions repeated within 3% between the two rounds, and Tokio's wall time within 3%; Tokio's kernel instructions, a few hundred a round trip, by about 8%. Under exclusive placement at 8 pairs, main's, W's, W′'s and W′+D′'s rounds spread 16–44%, and D's and D+W's 2–3%: enough to separate D from main, not the smaller changes.
  - **Valid for W′'s late-4 timer p99 and late-4 throughput,** which separated from main's in all four link layouts in round 2. Also valid for the stall monitor's passes at saturation.
  - **Inconclusive for fairness and the 1-worker lateness cases.** late-1 and fair-1 were bimodal at two layouts, and fair-4's ranges overlapped. long-1 was unchanged: 211–226 µs for every variant.
- Decision: rejected:
  - D, spacing a busy worker's zero-timeout driver turns by time;
  - D′, D with one such turn before parking;
  - W and W′, no idle wake for a lone task a worker keeps.
- Related investigations:
  - [driver wakes](investigation-2026-11-06-driver-wakes.md), whose rejected variants included dropping idle wakes for local pushes and capping searchers at half;
  - the [turn spacing record](../benchmarks/echo/results/turn-interval/readme.md), which rejected spacing the turns by poll count or by backing off after empty turns;
  - [stall rescue](../design/stall-rescue.md);
  - the [record of the measurements](../benchmarks/echo/results/wake-cost/readme.md).

## Hypothesis and constraints

Two tasks passing a token back and forth on Native's two work-stealing workers took 1,664 ns and 1,615 ns per round trip on hana, the medians of two rounds. Kernel instructions were 2,820 and 2,749 per round trip. Tokio's multi-thread runtime took 282 and 289 ns, with 279 and 302 kernel instructions. Each round trip on Native made:
- 1.99 zero-timeout `epoll_wait` calls;
- 0.50 eventfd writes;
- 0.50 blocking `epoll_wait` calls.

Two causes:

1. **A zero-timeout driver turn between ready batches.** A busy worker turns before every batch, so with one task per batch each round trip pays for two `epoll_wait` calls. Tokio's busy worker polls its driver once every 61 ticks.
2. **An idle wake for a task a worker keeps.** A task woken on its own worker wakes an idle worker to take it, should the first block. That write happens only when another worker is asleep: here, once every two round trips. The woken worker finds no work or steals the task, and parks again, which is the blocking wait.

D was to remove the first cause and W the second, each measured on its own. Neither was to cost throughput elsewhere, measured with echo and a saturated case. Neither was to cost fairness or timer lateness, measured with the timer-lateness study's cases at 1 and 4 workers.

Both changes revisit ideas that earlier records rejected:
- **D, and the turn spacing record.** That record's spacing by polls regressed HTTP serving. Its revisit condition is a workload where consecutive self-woken batches dominate, with no HTTP regression at one and two workers. The one-pair ping-pong is that workload: each batch is the one task the last batch woke. The HTTP condition was screened with hello and the WebSocket broadcast at 1 and 4 workers, not 2. D's worst change was −3.2% throughput in hello at 1 worker and 1 connection, in round 1's two layouts.
- **W, and driver wakes.** That investigation's "no idle wake on local pushes" dropped the wake for every task a worker keeps, and on echo's long batches the wakes moved to the batch fan-out. W drops only the wake for a lone task, the only one in the worker's queues, and keeps the fan-out. So it is a narrower change.

Tokio 1.55.1's rules for the second cause (`multi_thread/worker.rs`, `idle.rs`):
- **A task scheduled from a worker goes into its LIFO slot.** It notifies a parked worker only if the slot was occupied, since the earlier task then moves to the stealable run queue. A yield, or a slot that has been disabled, also notifies.
- **Wakes from a driver turn notify no one until the turn ends.** A notification then follows only if more than one task waits and the worker isn't searching.
- **At most 3 polls in a row come from the LIFO slot,** and the slot cannot be stolen.
- **A worker is woken only when none is searching and not all are awake,** and at most about half the workers search.

W follows the first rule. It keeps the kept task in the FIFO that the next batch runs, so the run order is unchanged and the task stays stealable. In place of a poll cap, the stall monitor bounds a lone task's wait behind a blocked poll. It marks a worker that has held a task for `STALL` (1 ms), as its looks see it, every `LOOK` (500 µs), so the bound is about 1 to 1.5 ms.

The searching rules were not tried. They need a count of searchers shared by every worker, and the driver wakes investigation found the half-searchers cap made no difference to echo.

## Frozen variants and preparation

base-scheduler `e6cc303`, with the variants' patches in the [record](../benchmarks/echo/results/wake-cost/readme.md#variants): main (counters only), D, W, D+W, W′ and W′+D′. Each patch chain reproduces its branch's tree exactly. The branches are not published. The record's `harness` directory holds the ping-pong, a system-call counter, and the base-http patch for the timer-lateness study's harness.

## Predeclared method

Round 1 compared main, D, W and D+W. Its metrics were set before it ran:
- the ping-pong's wall time and kernel instructions, at 1, 8 and 64 pairs, under work stealing and exclusive placement, with Tokio as a control;
- base-http hello at 1 and 4 workers;
- the cross-worker study's broadcast benchmark;
- echo, as the driver wakes investigation ran it;
- the timer-lateness study's lateness and fairness cases, at 1 and 4 workers, with p99 lateness;
- 5 rounds, or 2 link layouts for the base-http cases.

Round 2 compared W′ and W′+D′ with main. Its acceptance conditions were set before it ran, D′'s with them:
- late-4 and long-4 steady p99 within main's range;
- no extra rescues or wakes moved to another worker;
- the one-pair kernel saving kept;
- for D′, also exclusive placement at 8 pairs, and the broadcast, no worse than main.

It used 4 link layouts.

## Evidence and results

- Raw bundles: [round 1](../benchmarks/echo/results/wake-cost/round-1) and [round 2](../benchmarks/echo/results/wake-cost/round-2), with tables in each round's `perf-table.md`, `rest-tables.md`, `tl-tables.md` and `late-detail.md`.

| Metric and scope | Result | Validity and interpretation |
| --- | --- | --- |
| One pair, D+W and W′+D′ | 285 and 290 ns, 11–12 kernel instructions; Tokio 282–289 ns | Valid: both causes are real, and removing both closes the gap. |
| One pair, D | 552 ns, 668 kernel instructions; zero-timeout polls 0.05 per round trip | Valid. |
| One pair, W and W′ | 1,313–1,320 ns, 1,020 kernel instructions; no eventfd writes | Valid: W removes every idle wake there. |
| Exclusive at 8 pairs, D and D+W | 1,365–1,370 ns against main's 684; context switches per round trip 0.25 against 0.04; blocking waits and eventfd writes 0.196–0.220 against 0.000 | Valid: workers park sooner and pay a wake each time. |
| Broadcast, D | +23–46% per delivery; parks per delivery at burst 16 (125 B): 0.166 against 0.068 | Valid: as above. |
| late-4, W and D+W | Steady p99 575–605 µs against main's 479–499; 153–241 sleeper wakes moved to another worker | Valid: W's guard bug, below. |
| late-4, W′ | Steady p99 494–517 µs against main's 447–488; wakes moved 0 against main's 0–2; rescues 61–320 against 201–248; 524–533k requests per second against 535–548k | Valid: the stall monitor passed 40.8–41.6k times per 20 s run against 14.9–15.0k, one pass every `LOOK`. Voluntary context switches rose by the same 25k. The rescues are mixed, not more. |
| fair-4, W′ | Busy throughput 2.5–2.8% lower than main in 3 layouts and 0.8% higher in one; light p99 within main's range | Inconclusive. |
| fair-4, D (round 1) | Light p99 47.4 and 42.0 ms against 38.0 and 31.9; busy throughput 1.0–2.3% lower | Inconclusive: D was above main in both layouts (+25% and +32%), but there were only 2 layouts, and W's light p99 swung 3.6× between them. |
| Exclusive at 8 pairs, W′+D′ | 832 ns (639–917) against 680 (667–774); context switches 0.084 against 0.040 | Noisy: one round's kernel count came out negative. It is still well below D's 1,370 ns, so one turn before parking recovers part of D's loss. |
| Broadcast, W′+D′ | +21–39% per delivery, against D+W's +23–40% in round 1; parks at burst 16: 0.168 against D's 0.166 | Valid, though D+W ran in round 1: it recovers none of the parks and little of the time. |
| hello at 1 worker (hello-1), W′ | p99 66–82 µs in every layout, against main's 28, 28, 28 and 80 | Seen, not traced: W′'s deferral can't apply at 1 worker. |
| echo at 32 and 256 connections, hello and the WebSocket broadcast, every variant | Throughput within ±3.2% (hello-1 D, −3.2%); instructions within ±2.0%, except echo `native-poll` user instructions with D, +2.5–7.8% | Valid for these screens. echo at 1 connection is unreadable. |
| late-1, fair-1 | Bimodal: D's late-1 p99 of 271–509 µs against main's 3.4–3.7 ms did not repeat under D+W, whose code at 1 worker is the same | Inconclusive. |

## Decision and rationale

- **D is rejected.** On main, a busy worker's zero-timeout turn before every batch likely acts as an unintended spin. Together, the turns likely delay parking long enough for the next wake from another worker to arrive before the worker runs out of work. The strongest evidence: under exclusive placement at 8 pairs, D made 0.220 blocking waits and eventfd writes per round trip, and D+W 0.196, against main's 0.000. Without the turns, workers park sooner, and every later wake from another worker costs an eventfd write and a blocking wait.
- **D′ is rejected.** A single zero-timeout turn delays parking by about one system call. It recovered none of D's extra broadcast parks. That suggests the delay that keeps workers awake is the total of the per-batch turns, not one turn.
- **W is rejected for a bug in its stall guard.** A deferral during a boundary's driver turn or timer pass left the monitor counting the worker as holding a kept task until the batch after the boundary ended. A batch longer than `STALL` then counted as a stall, and the monitor rescued the worker's timers.
- **W′ is rejected for the monitor's cost at saturation.** W′ ends the deferral when the batch starts, so it moves no wakes. But `Shared::deferring`, once set, is never cleared, and while it is set the monitor counts every awake worker as a reason to keep watching (`awake |= !sleeping || queued` in `Monitor::look`). Saturated workers are always awake, so the monitor wakes every `LOOK`, on the CPUs the saturated workers run on.
- **The one change that would fix it is not small.** Deferring wakes is only cheap if the monitor watches only while a deferral is live. But a worker that never sleeps never resets its `WATCHED` flag, so its later deferrals would not wake a stopped monitor. Each deferral would then have to check, behind a sequentially consistent fence, whether the monitor still watches, and wake it if it has stopped. That changes the monitor's protocol for starting and stopping, and it adds a fence to the path the one-pair saving comes from.
- **A spin before parking, bounded by time, was not tried.** It is what D′ would need to be, to restore the delay that main's turns add up to. But it trades CPU on idle workers for latency, which none of these cases measures, and its bound would need tuning per host. It is a separate investigation.

## Revisit conditions

- **W″:** the monitor counts a worker that isn't affine only while its deferral is live, and each deferral wakes a stopped monitor.
  - A loom model of the start-and-stop protocol comes first.
  - It is accepted on round 2's conditions, with round 2 as its baseline.
  - It needs hello-1's p99 under W′ explained first.
- **A spin before parking, bounded by time,** measured with idle CPU and power, exclusive placement at 8 pairs, and the broadcast.
- **A workload where a request passes between two tasks that wake each other on one worker under work stealing, at low concurrency,** and that latency dominates. Neither change speeds up a wake between tasks on different workers: exclusive placement at one pair took 11,282–11,368 ns under every variant.
