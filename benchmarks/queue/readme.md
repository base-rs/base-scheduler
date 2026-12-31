# Queue Benchmark

Measures carrying `u64` messages through a bounded queue: `base_scheduler::bounded_queue` against Tokio's `mpsc::channel`, kanal's `bounded_async` and crossbeam's `bounded`, each through its own interface. Every thread runs one future on a minimal executor that parks the thread while the future waits, and counts the wakes that unpark it, so the figures are the queue's own and a thread wake's, without a scheduler's.

```bash
cargo build --release -p base-scheduler-benchmark-queue
target/release/base-scheduler-benchmark-queue --workload stream --queue base --messages 3200000
```

| Option | Default | Meaning |
| --- | --- | --- |
| `--workload` | `local` | `local`: one thread sends a batch and receives it, again and again, so nothing waits. `stream`: one producer thread, one consumer thread, which waits whenever it catches up. `producers`: several producer threads, one consumer. `busy`: as `stream`, with work for each message on the consumer, which then falls behind and the producer waits for room. |
| `--queue` | `base` | `base`, `tokio`, `kanal` or `crossbeam`. Crossbeam blocks threads rather than waiting as a future, and kanal spins and yields before it waits; both trade CPU time for fewer wakes. |
| `--messages` | 3,200,000 | Messages in all, a multiple of `--producers`. |
| `--length` | 256 | The queue's length limit. |
| `--batch` | 32 | The most messages one receive takes, and for `local` the messages sent before each drain, at most `--length`. Tokio takes a batch with `recv_many`, kanal with `drain_into`, which takes everything ready under one lock and keeps what is beyond the batch for the next receive, and crossbeam by trying to receive after the first message. |
| `--producers` | 4 | Producer threads, for `producers` only. |
| `--work` | 40 | Dependent multiply-add steps per message on the consumer, for `busy` only. |
| `--cpus` | none | CPUs to pin the threads to, on Linux, as `2,3`: the consumer to the first, the producers to the rest in turn, or to the first if there is only one. The record's parameters carry the list, empty when the threads are left where the operating system puts them. For a cross-thread workload, give CPUs on different physical cores. |

The process writes one `base-benchmark` record: wall and CPU time for all the messages, and for the asynchronous queues `consumer_wakes` and `producer_wakes`, the thread wakes on each side. It checks that every message arrived once, and fails without a record otherwise. For instructions per message, run it under `callgrind` or `perf stat -e instructions:u` at two message counts and take the difference, which removes start-up.

`stream` is bistable. Its consumer, with nothing to do per message, can drain faster than the producer sends. It then catches up and parks, often, and the producer wakes it each time. The wake mostly comes before the consumer's thread blocks, so few wakes reach the kernel, and the time is mostly user time: the park and wake themselves, and likely both threads waiting on lines the other writes (`design/queue.md` has hana's figures). The producer's share of the wakes slows it, so the run stays in that regime. A consumer only slightly slower than its producer instead finds values on every look, and never parks. A queue whose receiver does a little more work per batch can therefore look several times faster here, and a spinning queue avoids the regime at the price of CPU time. Read `stream` together with `busy`, whose consumer has work to do, and with the wake counts.
