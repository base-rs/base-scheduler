# Wake cost at low concurrency

These results measure why two tasks that wake each other in turn cost Native several times what they cost Tokio's multi-thread runtime, and test two changes and two revisions of them: D, D′, W and W′. The [investigation](../../../../performance/investigation-2026-12-31-wake-cost.md) records the decision: all four were rejected.

Hana: Linux 7.2.14, Intel Xeon E3-1240 v6 (4 cores, 8 threads; CPU n and n+4 are siblings), `powersave` governor. Its other services were stopped during each hold; their names are redacted in `hold.sh` and `events.log` (`service-a`, `service-b`). In the build and verify scripts, the local working directory is `$WORK`, and the broadcast prototype's copy is `wake/broadcast-prototype`. Binaries were built on aiko with rustc 1.100.1, in release mode, and copied to hana; `scripts/bins.sha256` in each round lists the binaries that ran.

## Variants

Each is base-scheduler `e6cc303` with [counters.patch](patches/counters.patch). It adds counters of driver turns, checks, boundaries, monitor passes and rescues, exported as `tl_counters()`; each driver turn pays a relaxed load and store for them. base-http's harness patch writes them to `TL_COUNTERS_FILE` every 100 ms. Applied in the order given, each chain of patches reproduces its branch's tree exactly. None of the variants is merged.

| Variant | Patch | Change |
| --- | --- | --- |
| main | [counters.patch](patches/counters.patch) | The counters only. |
| D | [D.patch](patches/D.patch) | A busy readiness worker makes its zero-timeout driver turn at a batch boundary only when 20 µs have passed since the last one (`Check::turn_due`, on the check's counter once its rate is measured, on the clock until then; `BASE_SCRATCH_TURN_NS` overrides the spacing). Readiness selectors only (`SelectorWorker::spaced_turns`). |
| W | [W.patch](patches/W.patch) | A task that a worker keeps for itself and that is then the only task in its local queues wakes no idle worker (`defer_local`). It stays in the FIFO that the next batch runs, and stealable. The stall monitor watches the worker as it watches an affine one, but only while the worker is still in the heartbeat in which it deferred. Applies with rescue on, under work stealing, to a worker that is not affine and not marked stuck. |
| D+W | D.patch, then W.patch | Both. |
| W′ | W.patch, then [W-prime.patch](patches/W-prime.patch) | W, with the deferral ended in `start_batch`, whose wake covers the batch it starts; and the lone-task test made only with rescue on, under work stealing, with more than one worker. |
| W′+D′ | D+W, W-prime.patch, then [D-prime.patch](patches/D-prime.patch) | W′ and D, plus: a worker that has skipped a boundary turn since its last turn, and finds no work, makes one zero-timeout turn before storing itself asleep, then searches again. |

## Workloads

- **Ping-pong** ([harness/pingpong.rs](harness/pingpong.rs), crate manifest [harness/pingpong.toml](harness/pingpong.toml)): N pairs of tasks, each pair passing a token back and forth by a wake.
  - Subjects: Native under work stealing, with 2 workers on CPUs 2 and 3; Native under exclusive placement, with each pair's two tasks on different workers; Tokio 1.55.1's multi-thread runtime, with the I/O driver enabled; and two current-thread Tokio runtimes, one per thread, with their I/O drivers, as a cross-thread control. With one pair both threads idle between hand-overs; with many, they stay busy.
  - `perf stat` counts user and kernel instructions, cycles and context switches at N and 2N round trips per pair. The difference is divided by N, which removes start-up from the counts. Wall time is the 2N run's own, per round trip, from before the runtime is built to after it is dropped, so it includes start-up and shutdown.
  - The crate's manifest asks for `tokio = "1.54"`. [harness/pingpong.lock](harness/pingpong.lock) is the lock file the runs used, which resolved it to 1.55.1.
  - 1, 8 and 64 pairs; 5 rounds; variants in a shuffled order each round ([perf2.sh](round-2/scripts/perf2.sh)).
- **System calls** ([harness/sysc.c](harness/sysc.c), an `LD_PRELOAD` counter, because hana's `perf_event_paranoid` hides syscall tracepoints): the counts are per round trip. They are diagnostic and untimed. It counts every `write(2)`; in the ping-pong those are the eventfd's, so its tables call them eventfd writes.
- **Broadcast:** the cross-worker study's prototype, run unchanged except for its two dependency paths, which named each variant's tree. It is that study's unpublished work, so it isn't in this repository. These hashes identify its sources, before the path edits:
  - `src/bin/broadcast.rs`: `b5af6ecbd4a0471cc5183d5ce1e5f8f7064d2d499ff264a7182401b326bb4356`
  - `src/ring.rs`, a queue prototype that preceded `bounded_queue`: `d2b6414b77816cf32d6c4e517d12af6bddcb1f6312228b130d489e6a84f16a4b`
  - `Cargo.toml`: `235c8de24fc4221f17727a83cf7c084837a6d647f38cb863f862dd2cdd9cbe81`
  - `Cargo.lock`, as copied: `fc38d2417bf6cfa22bd52134ee9a6abb2014515db41a7e31145e653b28ad4afd`
  - One broadcaster on worker 0 sends 1,024 or 2,048 messages to each of 1,024 subscriber tasks on workers 1 to 3. Each subscriber has a queue of 64 and frames each message into its own buffer list.
  - Bursts of 1 or 16 messages per subscriber; payloads of 125 B or 16 KiB; 4 workers on CPUs 0 to 3; 5 rounds, Native's variants in a shuffled order each round, with Tokio last.
  - The prototype builds Native with `NativeOptions { worker_count, stall_rescue: false, .. }`, so W and W′ can't defer a wake there.
  - Tokio runs the same benchmark with `tokio::sync::mpsc`.
  - It reports nanoseconds per delivery, and parks (a subscriber's receive returning `Pending`) per delivery.
- **echo:** base-scheduler's `benchmarks/echo` as the [driver-wakes record](../driver-wakes/readme.md) ran it ([echo.py](round-2/scripts/echo.py)): 4 workers on CPUs 0 to 3, the client on 4 to 7, 64 B messages, 3 s, 1, 32 and 256 connections, `native-poll` and `iouring`, with raw Tokio as a control; 5 rounds.
- **base-http** ([tl.py](round-2/scripts/tl.py), the timer-lateness study's harness, with [harness/base-http.patch](harness/base-http.patch) on base-http `c9090cf8`): each binary is linked by lld with its sections shuffled by a seed, its "link layout" ([harness/lld-shuffle.sh](harness/lld-shuffle.sh), the linker the build scripts name as `$C/lld-shuffle.sh`).
  - **Cost:** hello at 1, 64 and 1,000 connections and the WebSocket broadcast at 1,024 recipients, at 1 worker (CPU 3) and 4 workers (CPUs 2, 3, 6 and 7, two cores with two threads each), counted by `perf stat` per request or delivery.
  - **Lateness:** late-1 and late-4 run the hello server saturated at depth 16, beside a task that sleeps 1 ms in a loop; the case records how late each wake is, in windows of 2 s, and the windows from 4 s on count as steady. long-1 and long-4 are the same with a 50 µs handler at depth 1.
  - **Fairness:** fair-1 and fair-4 run one light connection beside 1,000 busy ones and record the light connection's latency.

## Rounds

| Round | Hold | Variants | Link layouts | Scripts |
| --- | --- | --- | --- | --- |
| [1](round-1) | wake-2: 17:32–17:51 and 18:23–18:38 (hana time, 31 December 2026) | main, D, W, D+W | 2 | [measure-a.sh](round-1/scripts/measure-a.sh) (ping-pong, system calls, broadcast, echo, cost), [measure-b.sh](round-1/scripts/measure-b.sh) (lateness, fairness), run by [chain.sh](round-1/scripts/chain.sh) under [hold.sh](round-1/scripts/hold.sh) |
| [2](round-2) | wake-3: 18:54–19:24 | main, W′, W′+D′ | 4 for lateness, fairness and cost | [measure.sh](round-2/scripts/measure.sh) under [hold.sh](round-2/scripts/hold.sh) |

Round 1's [build.sh](round-1/scripts/build.sh) built echo, broadcast and ping-pong in target directories shared by the variants. That gave identical echo binaries, because cargo hashes a workspace member by its path inside its workspace. So those three were rebuilt per variant, each in its own target directory, and checked by their system calls on aiko ([verify-aiko.txt](round-1/scripts/verify-aiko.txt)). The rebuild's commands weren't saved. Round 2's [build.sh](round-2/scripts/build.sh) builds the same way from the start. Each round's files:

| File | Contents |
| --- | --- |
| `perf.txt`, `perf-table.md` | Ping-pong counts, and their medians and ranges per round trip from [analyze-perf.py](scripts/analyze-perf.py). |
| `sysc.txt`, `sysc-runs.txt` | The system-call counts, and the runs' own output. |
| `broadcast.txt`, `echo.jsonl` | The broadcast and echo samples. |
| `runs.jsonl` | `tl.py`'s cost, lateness and fairness records. |
| `rest-tables.md`, `tl-tables.md`, `late-detail.md` | Tables from the round's `analyze-rest.py` and `analyze-tl.py`, and from round 2's `late-detail.py` (round 1's with `ORDER="main D W DW"`). |
| `scripts/` | The scripts as run, `bins.sha256` (the binaries that ran), `trees.txt` (each variant's commit) and `verify-aiko*.txt` (the binaries' system calls on aiko before the hold). [analyze-perf.py](scripts/analyze-perf.py) is shared by both rounds; it ran as `analyze.py`, and its header names `perf.sh`, whose successor `perf2.sh` wrote these files. |
| `events.log` | The hold's events: the lock, services stopped and restored, exit status. |

## Results

### Ping-pong, per round trip (medians of 5 rounds)

| Pairs | Subject | Round | Wall ns | User instructions | Kernel instructions | Context switches |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Native, work stealing: main | 1 / 2 | 1,664 / 1,615 | 2,144 / 2,099 | 2,820 / 2,749 | 0.229 / 0.223 |
| 1 | D | 1 | 552 | 1,624 | 668 | 0.054 |
| 1 | W / W′ | 1 / 2 | 1,313 / 1,320 | 1,715 / 1,749 | 1,020 / 1,020 | 0.002 / 0.002 |
| 1 | D+W / W′+D′ | 1 / 2 | 285 / 290 | 1,367 / 1,442 | 12 / 11 | 0.000 / 0.000 |
| 1 | Tokio multi-thread | 1 / 2 | 282 / 289 | 1,070 / 1,073 | 279 / 302 | 0.043 / 0.046 |
| 1 | Native, exclusive, any variant | 1, 2 | 11,282–11,368 | 3,136–3,236 | 14,870–14,880 | 2.0 |
| 8 | Native, exclusive: main | 1 / 2 | 684 / 680 | 1,611 / 1,612 | 789 / 779 | 0.043 / 0.040 |
| 8 | D / D+W | 1 | 1,370 / 1,365 | 1,626 / 1,632 | 1,925 / 1,917 | 0.250 / 0.249 |
| 8 | W / W′ | 1 / 2 | 736 / 719 | 1,621 / 1,637 | 817 / 769 | 0.045 / 0.039 |
| 8 | W′+D′ | 2 | 832 (639–917) | 1,549 | 703 (one round negative: noise) | 0.084 |

At 64 pairs every variant took 278–317 ns, under either placement. The full tables are in each round's `perf-table.md`.

System calls per round trip at 1 pair under work stealing (round 2; round 1 matches):

| Variant | Zero-timeout `epoll_wait` | eventfd writes | Blocking `epoll_wait` |
| --- | ---: | ---: | ---: |
| main | 1.987 | 0.504 | 0.498 |
| D (round 1) | 0.054 | 0.252 | 0.178 |
| W′ | 2.000 | 0.000 | 0.000 |
| W′+D′ | 0.015 | 0.000 | 0.000 |

### Broadcast, ns per delivery (medians of 5 rounds)

| Variant | Round | 125 B, burst 1 | 125 B, burst 16 | 16 KiB, burst 1 | 16 KiB, burst 16 | Parks per delivery, 125 B burst 16 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| main | 1 / 2 | 156.1 / 155.9 | 58.5 / 59.3 | 160.2 / 160.7 | 56.1 / 55.4 | 0.068 / 0.069 |
| D | 1 | 192.9 | 85.5 | 199.8 | 73.3 | 0.166 |
| W / W′ | 1 / 2 | 158.2 / 160.9 | 59.3 / 61.9 | 163.3 / 166.3 | 56.1 / 56.9 | 0.068 / 0.069 |
| W′+D′ | 2 | 189.3 | 83.1 | 194.7 | 70.1 | 0.168 |
| Tokio | 1 / 2 | 151.5 / 150.0 | 71.5 / 71.3 | 149.6 / 150.7 | 75.8 / 75.3 | 0.063 |

The broadcast runs with `stall_rescue: false`, so neither W nor W′ can defer a wake there. W′'s +2–4% is a code or layout effect.

### Lateness of a 1 ms sleeper at 4 workers, saturated (late-4; µs)

| Variant | Round | Steady p99 per link layout | Wakes moved to another worker | Monitor passes per 20 s run |
| --- | ---: | --- | --- | --- |
| main | 1 / 2 | 479, 499 / 447, 467, 478, 488 | 0 / 0–2 | 14.7–15.0k |
| D | 1 | 495, 510 | 0 | 14.6–14.7k |
| W | 1 | 580, 605 | 153, 172 | 40.5–40.8k |
| D+W | 1 | 575, 602 | 232, 241 | 39.8–40.1k |
| W′ | 2 | 494, 499, 515, 517 | 0 | 40.8–41.6k |
| W′+D′ | 2 | 456, 505, 512, 525 | 0–1 | 40.8–42.3k |

- **In round 2, saturated throughput** in late-4 was 535–548k requests per second on main and 524–533k on W′.
- **Voluntary context switches across the server process** were 34.6–34.9k on main and 59.2–61.5k on W′, per run.
- **long-4** stayed within main's range of 275–308 µs for every variant in round 2.
- **fair-4's light connection** had a p99 of 25.5–44.9 ms on main and 35.6–40.5 ms on W′. Busy throughput on W′ was 2.5–2.8% lower than main's in three layouts and 0.8% higher in one, which is inconclusive.
- **late-1 and fair-1 were bimodal at two link layouts in round 1.** D's late-1 p99 of 271 and 509 µs, against main's 3.4–3.7 ms, did not repeat under D+W, whose code at 1 worker is the same. They support no claim. long-1 was 211–226 µs for every variant.

### echo and base-http cost

- **echo at 32 and 256 connections:** every variant's throughput was within ±1.4% of main's, and its CPU per request within ±2.2%.
  - D, and each combination with D, raised `native-poll`'s user instructions per request by 2.5–7.8% (0 or 1 of 5 rounds better).
  - W′ raised io_uring's by 1.2–1.8%, which is not traced.
  - At 1 connection, every variant's range was too wide to read.
- **base-http hello and the WebSocket broadcast at 1 and 4 workers:** every variant was within ±1.3% of main on user and kernel instructions (±1.7% in round 1, with 2 layouts) and within ±3.2% on throughput (round 1's hello-1 under D, −3.2%).
- **The cost runs' p99 swung between layouts:** main's hello-1, for example, went from 28 to 80 µs. But W′'s hello-1 was 66–82 µs and W′+D′'s 61–72 µs in every layout, against main's 28, 28, 28 and 80. W′'s deferral can't apply at 1 worker, and this is not traced.
