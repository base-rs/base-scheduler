# Performance Investigation: Placement of long-lived connections

## Identity and status

- Investigation ID: `performance/investigation-2026-12-31-connection-placement`.
- Date and author/reviewer: 31 December 2026; Claude for Samuel Williams.
- Evidence class: screening.
- Evidence validity: valid for where long-lived connections' load lands under each placement, which was consistent across every run; inconclusive for the cost of moving a task, which these runs could not separate.
- Decision: adopted (work stealing, the default, with a task per connection, documented as the placement for long-lived connections across several workers; placements that keep each connection on one worker documented as for uniform load); deferred (periodic rebalancing).
- Related investigations: [driver wakes](investigation-2026-11-06-driver-wakes.md), which keeps a driver turn's wakes on its worker; [record of the measurements](../benchmarks/echo/results/placement/readme.md).

## Hypothesis and constraints

A server places each connection once, as it accepts it, before anyone knows whether the connection will be busy. Native spawns connections' tasks on the workers in turn, and a socket's registration stays in the epoll instance of the worker that first polled it, whose driver turn then publishes every readiness event for it. The question was whether a few busy connections leave one worker overloaded for as long as they live, under work stealing, under exclusive placement, and with a server per worker on `SO_REUSEPORT`; and whether moving tasks between workers periodically would fix it at an acceptable cost.

A move had to keep a task's I/O with the worker it moves to, since under exclusive placement a driver turn's wakes keep their tasks.

## Frozen variants and preparation

base-scheduler `f859d85` (0.10.1's code), with [query.patch](../benchmarks/echo/results/placement/query.patch) (the current worker's index, for the probe), and [proto.patch](../benchmarks/echo/results/placement/proto.patch) (a balancer, off unless `NATIVE_REBALANCE_MS` is set). The server and client are base-http's WebSocket benchmark at `c9090cf8` with [harness.patch](../benchmarks/echo/results/placement/harness.patch). The prototype is not merged.

## Predeclared method

On aiko, 4 server workers on 4 CPUs and an 8-thread client on 16 others: 1,000 light WebSockets and 4 hot ones placed on chosen workers, each run 180 s, every mode in every placement once; then 3 rounds of 60 s runs with forced moves to price a move. After the first campaign, 6 runs with the hot connections at depth 1, so that each waits for I/O between messages, up to 64 of them. Metrics: hot throughput, each worker's light-connection p50 and p99, the hot connections' workers sampled once a second, and the server's `perf stat` counts. The host carried other work (load average 5 to 46 at the runs' starts), so throughput was read only where it differed by several times. The [record](../benchmarks/echo/results/placement/readme.md) gives the modes, placements and commands.

## Evidence and results

- Raw bundles: [placement](../benchmarks/echo/results/placement) (`results-matrix.jsonl`, `results-cost.jsonl`, `results-depth1.jsonl`), summarized in [summary.md](../benchmarks/echo/results/placement/summary.md).

| Metric and scope | Result | Validity and interpretation |
| --- | --- | --- |
| Work stealing, a task per connection, depth 64, every placement | 1.14M to 1.29M msg/s; light p50 within 7 µs across workers | Valid: the skew was undone in every placement. The server made 28k to 100k context switches a second. |
| Exclusive placement, every hot connection on one worker | 0.35M msg/s; that worker's light p50 21 to 22× the others' | Valid: the skew lasted the whole run. |
| A server per worker on `SO_REUSEPORT`, serving its connections in place, three draws | 0.81M to 1.04M msg/s; the light p50 on a worker with two hot connections 9 to 10× that on a worker with one, 19 to 28× the least loaded's | Valid: every draw put two hot connections on one worker. |
| Exclusive placement with the balancer every 100 ms | 1.11M to 1.19M msg/s; light p50 even across workers; light p99 2 to 4× work stealing's | Valid. It settled within a second and then moved 0.04 to 0.09 tasks a second. |
| Exclusive placement with the balancer every 10 ms, every hot connection on one worker | 0.82M msg/s, a move a second for 3 minutes | Valid: 10 ms samples were too noisy for this case; the period needs hysteresis. |
| Work stealing, depth 1, 64 hot connections on one worker, saturated | 619k msg/s against exclusive placement's 227k; light p50 within 1.2× across workers, against 6.8× | Valid: stealing still spread the connections with no worker idle for long. |
| Cost of a move | Not resolved: forced moves lowered instructions per message, by piling the hot tasks onto one worker, most of all every 1 ms, whose bigger batches cost less per message | Inconclusive: the batching effect hides a move's own cost. |

## Decision and rationale

Work stealing, with a task per connection, is the placement for long-lived connections across several workers: it needed no rebalancing in any placement measured, and costs nothing on the default path. Exclusive placement, and a server per worker on `SO_REUSEPORT` that keeps its connections on its worker, place each connection once, so they suit uniform load; HTTP/1 and HTTP/2 servers can recycle connections (`Connection: close`, or `GOAWAY` after an age or a request count) so that each is placed again, at the cost of a handshake, which WebSocket cannot do. The [Native readme](../crates/native/readme.md#task-placement) and [exclusive placement](../design/exclusive-placement.md) say so.

Periodic rebalancing is deferred. It fixes only placements that keep connections on their workers, needs the selector to move a registration between epoll instances (a hook across crates, and a lock in deregistration), and its period needs hysteresis. Its patch is kept in the record.

## Revisit conditions

- Exclusive placement gains users whose long-lived connections are uneven, such as a selector whose workers own their network queues, where stealing is not available.
- A workload where work stealing leaves lasting skew, such as a protocol other than WebSocket, a server per worker on `SO_REUSEPORT` with a task per connection under work stealing, or a server busier than these runs' saturated one, measured on a quiet host.
- A callgrind count of the balancer when off, before any version of it ships.
