# `base-scheduler-benchmark-echo`

The portable multishot API has been consolidated into pooled receives. Historical results below retain their original meanings and can be reproduced at their recorded commits. Current `multi`/`multi-retain` buffer modes and `iouring-multishot` echo mode use the concrete io_uring constructor. The old portable polling control and `tokio-adapter-multishot` echo mode are retired; use bound readers for current portable comparisons.

Compare pure Tokio, `TokioScheduler`, and `NativeScheduler<IoUringSelector>` using the same persistent-connection TCP echo workload. Both scheduler adapters offer owned-buffer and borrowed-buffer cases through scheduler-bound stream readers and writers. `iouring-multishot` uses a concrete backend experiment with kernel rearming. Historical `-poll` and `-monitor` labels now select the same bound borrowed path; archived results describe their earlier implementations. The private workspace package adds no dependencies to the public scheduler interface.

The [private I/O boundary comparison](results/private-io/readme.md) checks borrowed and owned paths after removing public backend plumbing, including the detected and corrected owned-write regression.

The [idle-search comparison](results/idle-search/readme.md) measures skipping Native victim searches when no outstanding runnable work exists, including a disabled-stealing baseline, uneven-load latency, and user-space versus kernel costs.

The [driver wake comparison](results/driver-wakes/readme.md) counts task migrations, remote schedules, wakes and steals with four workers, and keeps tasks woken by a worker's own driver turn on that worker.

The [completion-cost follow-up](results/worker-completions/readme.md) profiles the remaining busy single-worker gap, compares Tokio read policies, and measures rejected ring-policy and completion-collection refinements.

The [turn-spacing comparison](results/turn-interval/readme.md) records rejected attempts to space readiness worker driver turns, including a one-FIFO counted batch, against real HTTP servers at one and two workers.

The [readiness publication comparison](results/readiness-publication/readme.md) records rejected reductions of the atomic operations used to publish readiness events.

The [native epoll comparison](native-epoll.md) measures worker-driven Linux readiness against the existing `polling` backend using the downstream HTTP hello workload, with precise timeouts and compatibility fallbacks.

The [initial Aiko results](results.md) include throughput, latency, variation across repetitions, and raw samples.

The [Native monitor polling investigation](native-monitor.md) measures syscall-first resumption and records the rejected monitor-bookkeeping and ring-send experiments.

The [fresh Tokio parity controls](parity.md) identify the concurrent monitor regression from ordinary ring task-work delivery, confirm the production-safe cooperative restoration, and reject one-shot rearming as a default.

The [Tokio future-construction comparison](tokio-future-construction.md) measures eliminating intermediate operation-state copies while preserving cancellation and readiness behavior.

The [performance investigation](profiling.md) compares compiler settings, identifies CPU and syscall costs, and measures isolated optimization prototypes.

The [io_uring performance improvements](performance.md) describe the implemented fast paths, their relationship to `io-event`, and repeated before/after measurements.

The historical [borrowed socket comparison](poll-performance.md) measures both adapters' `_poll` paths alongside their owned operations and pure Tokio, and identifies opportunities in the native readiness integration.

The [worker-ring readiness comparison](ring-readiness-performance.md) measures the replacement of the shared readiness fallback with direct nonblocking syscalls and per-worker ring waits.

The [fresh socket-path profiles](readiness-profiling.md) combine optimized-build controls, userspace/kernel sampling, and syscall counters to distinguish idle-wait costs from request and worker bookkeeping.

The [Tokio admission-only comparison](tokio-admission-performance.md) measures removing per-operation scheduler-shutdown listeners, with before/after pure Tokio controls and both adapter buffer interfaces.

The [socket readiness comparison](socket-performance.md) measures reserved Tokio polling waiters and capacity/drain notification reductions with matching before/after benchmark code. It also links the rejected direct-ring interrupt experiments and io-event source review.

The [owner-wake comparison with pure Tokio](tokio-comparison.md) measures the integrated owner-wake changes against pure Tokio and both adapter buffer paths using the same optimized executable for all five backends.

The [readiness and completion comparison](readiness-performance.md) measures cached Tokio readiness and cooperative io_uring task work with matched optimized before/after builds. It also records the rejected short-read shortcut and TCP urgent-data regression.

The [idle notification follow-up](idle-notification-performance.md) measures removing speculative eventfd reads before ring waits and records the other request, wakeup, and compiler experiments.

The [single-worker research](single-worker-research.md) profiles the merged alternating-queue executor, compares matching Tokio read policies, and records the remaining Native readiness costs and rejected ring hints.

The [worker timer research](worker-timers-research.md) tests using timer deadlines in worker I/O waits, distinguishes timer precision from integration costs, and measures the CPU cost of sharing one queue between workers.

The [production worker-local timer integration](worker-local-timers.md) removes the dedicated timer thread, preserves timer ownership across migration, and records matched echo and timer measurements.

The [timer wake-delivery research](timer-ready-research.md) compares immediate delivery with an additional stealable ready action, using the archived [worker-local timer prototype](local-timers-research.md).

The [worker hot-path measurements](worker-hotpath-research.md) and [worker-loop follow-up](worker-loop-followup.md) record the empty admission-queue and unchanged timer-flush improvements, plus the rejected combined-wait and completion-collection experiments.

The [watched cancellation comparison](watched-cancellation.md) measures echo operations given a plain or watched cancellation against `never`: watched ones cost what `never` does, and plain ones about 10% more user CPU per request.

The [task-admission comparison](task-admission.md) measures round-robin initial worker placement with unchanged idle stealing, including matched echo controls and persistent receiver ring assignments.

The [readiness submission research](readiness-submission-research.md) measures bounded staging of readiness requests and immediate completion publication after ring waits, including the rejected worker-order change and the retained combined variant.

The [multishot receive comparison](multishot-performance.md) measures persistent io_uring `recvmsg` with provided-buffer leases against pure Tokio and Native `_poll`.

Build and run the comparison on Linux:

```sh
python3 benchmarks/echo/run.py --server-cpus 0-3 --client-cpus 4-7 --output /tmp/echo-results.json
```

Check `lscpu -e=CPU,CORE,SOCKET,NODE,CACHE` first: those CPU numbers must refer to separate physical cores, preferably sharing one last-level cache. The runner uses the first `workers` entries from the server CPU set. CPU affinity is optional; omit both options on platforms without `taskset`. The io_uring backends require Linux; use `--backends tokio tokio-adapter tokio-adapter-poll native native-poll` elsewhere.

The default matrix compares 1 and 4 server workers, 1 and 32 connections, and 64-byte and 4 KiB payloads. Each case runs three times with a one-second warmup and three-second measurement. Case and backend order are shuffled with a fixed seed. Adjust `--workers`, `--connections`, `--bytes`, `--repeats`, `--warmup`, and `--seconds` for longer or different workloads. The client has four Tokio workers by default (`--client-workers`).

The runner builds an optimized binary using the checked-in lockfile, then starts separate server and client processes for every sample. Pass `--client-binary /path/to/baseline` to keep an existing client executable fixed across server changes. Raw results record both binary hashes. Servers bind an ephemeral IPv4 loopback port, accept the requested number of connections, and exit after all clients close. Both peers enable `TCP_NODELAY`. Server buffers are 64 KiB and allocated once per connection; writes handle short transfers.

| Backend | Executor | Socket payload I/O |
| --- | --- | --- |
| `tokio` | Tokio | `TcpStream::read` / `write_all` with borrowed buffers |
| `tokio-adapter` | Tokio | Bound `read_owned` / `write_owned`, implemented with readiness |
| `tokio-adapter-poll` | Tokio | Bound borrowed `read_into` / `write`, implemented with readiness |
| `tokio-adapter-vectored`, `tokio-adapter-owned-vectored`, `tokio-adapter-pooled` | Tokio | The `native-vectored`, `native-owned-vectored` and `native-pooled` payload calls on the Tokio adapter |
| `native` | Native | Bound `read_owned` / `write_owned` on the default readiness selector (epoll or kqueue; on Windows, its portable fallback reactor) |
| `native-poll` | Native | Bound borrowed `read_into` / `write` on the default readiness selector |
| `native-monitor` | Native | Alias of `native-poll` |
| `native-vectored` | Native | Bound borrowed `read_vectored` / `write_vectored` on the default readiness selector, scattering each read across two 32 KiB halves |
| `native-owned-vectored` | Native | Bound `read_owned_vectored` / `write_owned_vectored` with an owned two-buffer array (two 32 KiB halves, no prepared I/O vectors) and default flags |
| `native-pooled` | Native | Bound pooled `read` (chunks leased from the reader's default pool of two 64 KiB slots) / borrowed `write` |
| `iouring` | Native | Owned reads submit io_uring `Recv`; ready writes complete synchronously, otherwise submit `Send` |
| `iouring-poll` | Native | Bound borrowed `read_into` / `write`, using persistent ring readiness |
| `iouring-vectored`, `iouring-owned-vectored`, `iouring-pooled` | Native | The `native-vectored`, `native-owned-vectored` and `native-pooled` payload calls on io_uring. Borrowed and pooled reads use persistent ring readiness; owned vectored reads submit `RecvMsg` |
| `tokio-adapter-monitor` | Tokio | Alias of `tokio-adapter-poll` |
| `iouring-monitor` | Native | Alias of `iouring-poll` |
| `iouring-multishot` | Native | Persistent `socket_recvmsg_multishot` with provided-buffer leases; borrowed sends |

The adapters share one generic owned echo loop and one generic borrowed echo loop. The borrowed loop uses default send/receive flags and keeps the buffer in its connection future. Ready calls can finish in the same task poll; calls returning `WouldBlock` wait for readiness. The io_uring configurations retain one ring per worker, 256 SQ entries per ring, and admission capacity of at least twice the connection count, with a minimum of 256. `iouring-poll` does not submit payload transfers to those rings; it retains directional readiness registration and waits only when a syscall would block. Listener handling uses the readiness fallback. Comparing owned and borrowed modes therefore measures a change of I/O mechanism for the native backend, while both Tokio adapter modes already use readiness. The historical borrowed-socket report records the earlier shared-readiness fallback implementation.

The multishot case uses eight 64 KiB payload buffers per connection, plus receive metadata, rather than the other cases' single 64 KiB buffer. It echoes directly from each completed lease, then returns it to the original ring. Kernel rearming avoids a new receive submission per message. Exhausting the bounded pool pauses reception until a lease returns. Its persistent receiver consumes one admission slot, so the capacity above leaves room for sends that need to wait.

The client connects and allocates buffers and histograms before warmup. All connections use one shared measurement window. Each sends one complete payload, waits for its full echo, verifies the bytes, and then sends the next request. Only round trips entirely inside the measurement window are counted. Neither connection setup nor warmup contributes to the reported throughput or latency histogram. One request means one round trip; payload MiB/s counts bytes in one direction, so aggregate TCP payload traffic is twice that figure.

With `--rate N`, the runner passes an offered rate to the client, which paces each connection at an equal share of `N` requests per second, staggered across connections from a shared start, with at most one request outstanding per connection. So the offered rate can reach at most the connection count divided by the round-trip time. A paced request's latency starts at its scheduled send time, so a server that falls behind is charged for the wait, and a request is counted by when it was actually sent. The client stops at the end of the measurement window. Above the server's capacity, `requests_per_second` reports what the server completed, below `offered_requests_per_second`, and the send delay, how long counted requests waited past their scheduled send (`paced_send_delay_p50_us`, `_p99_us` and `_maximum_us`), grows towards the backlog. It stays small while the server and client keep up; a large p50 below capacity means the client could not send on time. Compare fixed-rate latency and server CPU only at equal offered rates, separately from unrestricted throughput.

Tokio timers can wake about 2 ms after their deadline, so the client sleeps until 3 ms before each scheduled send and yields until it. That keeps a client worker busy for up to 3 ms per paced request: at a per-connection interval near or below that, every client worker runs continuously. Pin the client to CPUs apart from the server's, and give it more CPUs than client workers, or preemption of the spinning workers adds a millisecond or more to latency tails, on the response side as well as the send side, where the send-delay fields cannot show it. For example:

```sh
python3 benchmarks/echo/run.py --rate 100000 --server-cpus 0-3 --client-workers 2 --client-cpus 4-7 --output /tmp/echo-rate.json
```

Check `client_cpu_seconds` too. On Windows, timers resolve to about 15.6 ms, so `run.py` rejects `--rate` there.

On platforms with `wait4`, each sample also records the server and client processes' CPU time over their whole lives, including setup, warmup and shutdown: `server_cpu_seconds` (with `server_user_seconds` and `server_system_seconds`) and `client_cpu_seconds`.

A Native server prints a final line with its stall rescue counts after serving. They are null unless the binary was built with `--features diagnostics`, in which case `run.py` records them as `server_rescues`. Do not take timing from a diagnostics build.

Without `--rate`, latency is round-trip latency as seen by this closed-loop client, with three significant digits in the HDR histogram. It includes client scheduling and loopback networking. This is not an open-loop arrival-rate test, does not correct for coordinated omission, and does not measure connection churn or pipelining. The comparison measures these concrete implementations and ownership paths, not just trait-dispatch overhead. A client bottleneck can limit every server; verify client headroom before treating throughput as server capacity. Loopback results do not predict physical-network performance.

Raw JSON preserves every repetition, configuration, CPU topology, source revision, toolchain, and load averages. Compare medians and variation across repetitions rather than selecting the fastest run. Keep frequency policy and affinity consistent; the runner does not change machine-wide settings.

To run the binaries directly:

```sh
cargo build --release --locked -p base-scheduler-benchmark-echo
# Prints an address; remains running until the four clients close:
target/release/base-scheduler-benchmark-echo server iouring 4 4
# Substitute the printed address:
target/release/base-scheduler-benchmark-echo client 127.0.0.1:PORT 4 4 64 1 3
```

In place of the measurement seconds, `requests=N` measures until each connection has counted `N` requests, however long that takes, and reports the time until the last connection finished as `seconds`. Smoke tests use it, so that a slow or oversubscribed host cannot leave their window empty; its rates and latencies are not measurements.

Smoke tests exercise each available backend, payload validation, invalid inputs, and empty measurement windows. A controlled socket fixture verifies partial writes, zero-progress errors, and buffer reuse:

```sh
cargo test --locked -p base-scheduler-benchmark-echo
```
