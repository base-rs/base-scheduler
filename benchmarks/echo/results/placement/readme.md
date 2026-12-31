# Placement of long-lived connections

These results check whether long-lived connections, placed once when they are accepted, leave lasting skew across Native's workers: under work stealing, under exclusive placement, and with a server per worker on `SO_REUSEPORT` that serves its connections in place; and whether periodically moving tasks between workers would fix it. The [investigation](../../../../performance/investigation-2026-12-31-connection-placement.md) records the decision.

Aiko: Linux 7.3.8, AMD Ryzen 9 9950X3D (16 cores, 32 threads), `powersave` governor, rustc 1.100.1, release builds. The server ran on CPUs 4–7 with 4 workers, the client on CPUs 8–15 and 24–31 with 8 threads. Other work shared the host: its load average at the start of each run was 5 to 46 ([logs](logs)).

## Workload

A WebSocket echo server and a client holding 1,000 light connections, each sending one 64-byte message every 100 ms, and some hot ones, each keeping 64 messages of 64 bytes in flight (depth 64) or one (depth 1). The client places the hot connections on chosen workers by opening them at chosen positions in its connection order (`SKEW_HOT_AT`), as the server spawns connections' tasks on the workers in turn. The server answers a `WHO?` message with the index of the worker that runs it: each hot connection asks once a second, and each light one with every 10th message. The client reports, every second, each hot connection's rate and worker and the light connections' p50 and p99 round trip by worker. `perf stat` counted the server's instructions, cycles and context switches over the measured part of each run.

| Mode | Server |
| --- | --- |
| B | Work stealing (`TaskPlacement::WorkStealing`), one accept loop, a task per connection. |
| P | Exclusive placement (`TaskPlacement::Exclusive`), one accept loop, a task per connection, which stays on the worker it was spawned on. |
| PR10, PR100 | P, with the prototype's balancer: every 10 or 100 ms it moves the largest movable task off the busiest worker, if that worker is 20 points busier than the idlest, with a 1 s cooldown per task. |
| A×N | Exclusive placement, with a server per worker (`spawn_on_worker`), each on its own `SO_REUSEPORT` listener, serving its connections in place, inside its own task (base-http's `Server::run`). The kernel places each connection, and it stays on that worker whatever the placement. |

Placements: `all4`, every hot connection on one worker; `pair`, two on each of two workers; `spread`, one per worker. The pinned runs put them on worker 1 (`all4`) and workers 1 and 2 (`pair`). A×N cannot place its connections, so its three runs are three draws of the kernel's hash.

## Files

| File | Contents |
| --- | --- |
| [results-matrix.jsonl](results-matrix.jsonl) | 15 runs of 180 s, 4 hot connections at depth 64: every mode in every placement, from [`scripts/run.sh`](scripts/run.sh) as [`scripts/all.sh`](scripts/all.sh) ran it. |
| [results-cost.jsonl](results-cost.jsonl) | 18 runs of 60 s, `spread`, 3 rounds of the `query` and `proto` builds without the balancer (Q, B0, PQ, P0), and with forced moves every 10 ms and every 1 ms (PF10, PF1), to price a move; `all.sh` lists them. |
| [results-depth1.jsonl](results-depth1.jsonl) | 6 runs of 180 s with the hot connections at depth 1: 4, 16 and 64 of them, from [`scripts/run-depth1.sh`](scripts/run-depth1.sh) with the lists in [`scripts/depth1-lists.txt`](scripts/depth1-lists.txt). |
| [summary.md](summary.md) | Every run's summary, from [`scripts/analyze.py`](scripts/analyze.py) on the three files. Its `hot moves (WHO?)` column counts, over the run, the seconds in which a hot connection's answer named a different worker from the second before. |
| [logs](logs) | The runs' progress logs, with the host's load average at each run's start. |
| [harness.patch](harness.patch) | The client (`skew-load`) and server (`echo-server`) as run: base-http's WebSocket benchmark at `c9090cf8` with this patch. Its `[patch.crates-io]` paths name aiko's tree of the `proto` build; the `query` build pointed them at that of `query`. |
| [query.patch](query.patch) | The `query` build: base-scheduler `f859d85` (0.10.1's code) with a thread-local index of the current worker, which the server's `WHO?` answer reads. |
| [proto.patch](proto.patch) | The `proto` build: `query` with the balancer, which runs only when `NATIVE_REBALANCE_MS` is set. A move marks the task, and its next readiness wake on the old worker moves the socket's registration to the target's epoll instance (`epoll_ctl` delete and add) and queues the task there. |

Every matrix and depth-1 run used the `proto` build. The scripts and patches are as run, with aiko's paths; `run-depth1.sh`'s default list is `run.sh`'s and does not run without a list.

## Result

Depth 64, 4 hot connections ([summary](summary.md)):

| Mode | Hot msg/s | Light p50 by worker (µs) |
| --- | ---: | --- |
| B, all three placements | 1.14M to 1.29M | 109 to 125, within 7 µs across the workers of each run |
| P, `all4` | 0.35M | 762 on the hot worker, 35 to 36 on the others |
| P, `pair` | 0.69M | 432 and 435 on the two hot workers, 25 and 28 on the others |
| P, `spread` | 1.00M | 146 to 162 |
| A×N, `all4` and `spread` draws | 1.04M | 449 to 454 on the worker with two hot connections, 46 to 50 on those with one, 22 to 24 on the idle one |
| A×N, `pair` draw | 0.81M | 442 and 446 on the two workers with two hot connections each, 16 on the others |
| PR100, all three placements | 1.11M to 1.19M | 122 to 136 |
| PR10, `all4` | 0.82M | 175 to 189 |

- **Work stealing undid every placement.** Idle workers stole the hot connections' tasks, and a stolen task that keeps waking itself stays on the thief until it next waits for I/O. Sampled once a second, each hot connection was on a different worker from the second before in 65 to 76% of the seconds. The server made 28k to 100k context switches a second, against 3k to 24k for P and A×N.
- **Pinned placement kept its skew for the whole run.** The light connections on a worker with every hot connection waited 21 to 22× longer than the others' (P, `all4`), and 16 to 18× on the two workers with two each (P, `pair`). A×N put two hot connections on one worker in every draw. Each of such a pair ran at 59% of a lone hot connection's rate in the two draws that had a lone one, and that worker's light connections waited 9 to 10× longer than on a worker with one hot connection, and 19 to 28× longer than on the least loaded.
- **The balancer fixed pinned placement every 100 ms, but not reliably every 10 ms.** Every 100 ms it spread all three placements within the first second, then moved 0.04 to 0.09 tasks a second. Every 10 ms, `pair` and `spread` settled (0.11 and 0.13 moves a second), but `all4` never did: it moved a task a second for the whole run, at 0.82M msg/s. With either period, the light p99 stayed 2 to 8× B's.

Depth 1, the hot connections on one worker unless `spread`:

| Run | Hot msg/s | Per connection, slowest..fastest | Light p50, worst / best worker (µs) |
| --- | ---: | --- | --- |
| B, 16 hot | 630k | 37k..43k | 32 / 31 |
| P, 16 hot | 219k | 13.5k..13.9k | 76 / 27 |
| B, 64 hot | 619k | 8.5k..12.2k | 110 / 94 |
| P, 64 hot | 227k | 3.5k..3.7k | 283 / 42 |

At 64 hot connections the server was saturated: throughput was no higher than at 16, and context switches fell to 17k a second. Stealing still moved the hot tasks: each was on a different worker from the second before in 67% of the seconds and kept the workers' light p50 within 1.2× of each other, against 6.8× pinned.

The cost of a move could not be resolved. Forced moves lowered user instructions per message (PF10 and PF1: 1,673 to 1,912, against P0's 2,120 to 2,272), because they piled the hot tasks onto one worker, most of all every 1 ms (PF1: the busiest worker busy 0.89 to 0.99 of the time, the least busy 0.27 to 0.29; PF10: 0.62 to 0.83 and 0.48 to 0.52), whose bigger batches cost less per message. That hides a move's own cost.

## Not measured

- Protocols other than WebSocket. HTTP/1 keep-alive and HTTP/2 connections are tasks registered the same way, so the mechanism is the same, but no run measured them.
- Work stealing with a task per connection behind a listener per worker: A×N served its connections in place.
- Repeats of the matrix: each mode and placement ran once. In the cost runs, throughput varied up to 2× between rounds of one build (the third round, under load average 28 to 38, was the slowest for most builds), so the cost runs' throughputs are not conclusions. The per-worker latencies and the moves were consistent across every run.
- The balancer's cost when off. B0 ran fewer user instructions per message than Q in every round (1,566 to 1,729 against 1,801 to 2,004), which a disabled balancer cannot cause, so these runs do not bound its cost; a callgrind count would be needed before shipping it.
- base-scheduler 0.10.2's check every 4 polls (#239). It runs a wake from another thread sooner on the worker that last polled the task, but changes neither where wakes go nor what is stolen.
