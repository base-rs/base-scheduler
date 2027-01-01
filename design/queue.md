# Bounded queues

Accepted 2026-12-31, and implemented in `base-scheduler`; not yet released.

## Requirement

A task on one worker hands values to a task on another, such as the body chunks of a request that a handler writes on one worker while its connection's task, on another, sends them. The handing over is a bounded queue from any number of senders to one receiver, with these properties:

- No allocation per value, per wait, or per wake, and no copy of a value's payload: a `SharedBuffer` moves into the queue and out again, and its bytes stay where they are.
- Backpressure: a full queue makes a sender wait, and the bound is exactly the length asked for.
- The receiver takes values in batches, and is woken once each time it waits, however many values arrive meanwhile, or twice when it waits again while a sender is still waking it.
- A send that does not complete, because it is cancelled or the receiver is gone, returns its value, as the scheduler's single-transfer operations return their owner.
- Both sides spend the cooperative budget, so a task draining a busy queue, or filling one with room, still gives way.
- It runs under every backend, needing only atomics and `Waker`, as `Cancellation` does, and adds no dependency.

Nothing in the interface passed values between tasks before: `Notify` delivers to a callback, and the Native backend's injector carries runnables, unbounded.

### Interface

```rust
let (sender, mut receiver) = base_scheduler::bounded_queue::<SharedBuffer>(32);

// Any task, any thread; `sender` is `Clone + Send + Sync`.
sender.send(chunk, &cancellation).await?;          // waits for room; Err gives the chunk back
sender.try_send(chunk)?;                           // Full(chunk) or Closed(chunk) at once

// One task; `receiver` is `Send`.
let count = receiver.receive(16, |chunk| list.push(chunk), &cancellation).await?; // 0: ended
```

- `bounded_queue(length_limit)` allocates the ring and returns the two halves. It panics on a length of zero, or one above `QUEUE_LENGTH_LIMIT`, `usize::MAX >> 2`. That is the longest ring whose lap is at most a quarter of the positions, so that a sender tells a slot a lap ahead from one a lap behind by the sign of their difference. A caller taking a length limit of its own can check it against the constant where the limit is given.
- `QueueSender`: `try_send`, `send(value, &Cancellation)`, `is_closed`, and `closed()`, which waits for the receiver to go.
- `QueueReceiver`: `try_receive(count_limit, into)`, `poll_receive(context, count_limit, into)` for hand-written futures, `receive(count_limit, into, &Cancellation)`, `ready_values()`, which lends the values a batch would take, so that a caller can promise exactly what its next read returns, and `is_closed`.
- `QueueTrySendError<T>` is `Full(T)` or `Closed(T)`, and `QueueSendError<T>` is `Closed(T)` or `Cancelled(T)`. Each has `into_inner`, and formats without `T: Debug`.
- Once the receiver is gone, every send fails with its value, and what was queued is dropped on the receiver's thread. A send racing the receiver's drop, past its check and into a slot freed before, returns `Ok` instead, and its value is dropped with the ring, by the last sender to go. Once every sender is gone, the receiver takes what is left, and then a receive returns 0, as `read(2)` does at the end of a file.
- A pre-cancelled `send` queues nothing and a pre-cancelled `receive` takes nothing, although there is room or a value; once waiting, values ready when a receive is polled win over its cancellation, unless that poll gives way to the budget.
- The budget is spent asymmetrically: `receive` spends one unit per batch, however many values it takes, and `send` one per value, only when it finds room at once. A send that waits gives its unit back, and once woken and queued spends none; the `try_` forms spend nothing.

## Rationale

### The ring

The ring is Dmitry Vyukov's bounded queue, as crossbeam's `ArrayQueue` implements it, with its consuming side made single-threaded: each slot has a stamp saying whose turn it is, a sender claims a position by moving the tail on with a compare-and-swap, and the receiver keeps its head to itself, so no counter is shared between the two sides. Positions are a lap and an index, with the lap a power of two above the length, so the ring holds exactly `length_limit` values, not a power of two of them. The shared part is three blocks of 128 bytes, the size in which x86-64 fetches adjacent lines and Apple's arm64 caches them: the slots and the lap, which only making the queue writes; the receiver's state and waker, the sender count and the list of waiting senders, which parks, wakes and waits write; and the tail, which every send writes. Before the slots and the lap had a block of their own, every park and wake took the line that every send and drain reads from both sides' caches; giving them one took `busy` on hana from 96 to 91 ns per message.

`benchmarks/queue` measures the queue against the bounded channels of Tokio, kanal and crossbeam, with 256 slots and batches of 32, each thread on a minimal executor that parks it. Instructions per message are callgrind's, on one thread; times are hana's (an Intel Xeon E3-1240 v6, with its services stopped and transparent huge pages off), the median of five rounds of three links with their sections shuffled, with `local` on one CPU and the other workloads' threads pinned to CPUs on different cores, at b3e32ab:

| Queue | Instructions per message, `local` | `local`, ns per message | `stream` | `busy` | `producers`, two | Consumer wakes per message, `stream` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| This queue | 144.7 | 18.7 | 121.0 | 90.0 | 71.4 | 0.23 |
| Tokio's `mpsc` 1.54 | 316.2 | 60.5 | 228.0 | 96.3 | 134.8 | 0.73 |
| kanal 0.1.1 | 143.5 | 16.4 | 31.7 | 81.3 | 31.8 | 0.004 |
| crossbeam-channel 0.5 | 238.3 | 27.0 | 40.2 | 93.3 | 39.4 | blocks its thread |

- Tokio's channel wakes its receiver's `AtomicWaker` on every send, an atomic read-modify-write even when nothing waits, and takes a batch through `recv_many`, which copies it into a `Vec`.
- kanal takes a batch through `drain_into`, everything ready under its lock, so its consumer frees room in steps of up to the whole ring: with batches of 256, the queue's `busy` is 80.0 ns per message to kanal's 81.2.
- A further campaign on hana counted each process's cycles and system calls, with the same pinning, the queue's code as committed in 761fce9 plus the switched-off experiment below, and three rounds of one build each. Each of the table's rounds takes three builds, linked with their sections in different orders. In `stream`, where the consumer keeps up, the queue's consumer parks once every four messages but seldom sleeps: the wake mostly comes before its thread blocks, so per message it makes 0.03 futex waits and 0.03 futex wakes and switches context 0.0003 times. Of the process's 230 ns of CPU time per message, both threads', 86% of the cycles are user time, and the user code runs at 0.3 instructions per cycle, which suggests the threads wait on lines the other writes. In one profile, about a third of the process's cycles are in the consumer's park, which includes draining what its second look finds, and the producer's wake, a tenth or more in the wake alone. kanal's ring stays full instead: its producer waits, and its consumer drains the whole ring at once, waking 0.004 times per message, at 54 ns of CPU time. In `producers` the consumer wakes 0.10 times per message, and the queue's 224 ns of CPU per message are user time too, not yet attributed.
- Looking for values 16 times before parking, a change to the queue tried in that campaign and not kept, takes its `stream` on this executor to 43 ns per message, 87 of CPU and no wakes. But it costs `stream` 8 ns per message when each side is a task on its own Native worker, where a wake goes through the worker's sleep and values gather meanwhile: there, in a harness outside this repository, the queue's `stream` is 35 ns per message to kanal's 47 and Tokio's 99. A task must not spin on a worker that has other tasks to run, so the queue parks, and on a runtime its park is a task's, not a thread's.

A sender that finds its position taken backs off before its next try, spinning `1 << step` spin-loop hints with the step growing to 6, as crossbeam's `Backoff::spin` does, so that senders contending for the tail take turns with its line rather than all losing it at once. A position is taken when another sender claimed it first, or when the weak compare-and-swap fails spuriously, as it may where it compiles to a load-linked, store-conditional pair. The first try is inline and the rest are in a cold function, so a sender that never contends runs the same claim as before: callgrind counts one instruction more per message in `local`, a jump to the shared fence. The spin runs inside a task's poll, which is fine because it is bounded, a few microseconds at most a try, and runs only after another sender made progress or a spurious failure, never while waiting for the receiver. The table above predates it. Measured on hana as the table is, but with one shuffled build of each and three rounds, the median of `main` at c6435be against the change: in `producers`, two senders went from 67.7 to 65.2 ns per message on this repository's executor, where the receiver's park, not the tail, limits them, and from 69.4 to 42.0 with each side a task on its own Native worker, in the harness outside this repository, where kanal takes 43.7. `local`, `busy` and `stream` were as before.

### Waking the receiver

The receiver's state word holds `PARKED`, `WAKING` and `WAKE_AGAIN`, with the waker stored beside it. A receiver that finds nothing stores its waker, unless the one stored already `will_wake` it, sets `PARKED`, fences, and looks again before it waits. A sender that has published a value fences, then loads the state: either the receiver's second look finds the value, or the sender finds `PARKED`. While the receiver is busy senders only read the state, so its cache line stays shared. The one sender that exchanges `PARKED` for `WAKING` wakes the stored waker by reference, so nothing is cloned or dropped, and then clears `WAKING`. A receiver woken at once, as by an executor on another thread, may take what is ready and park again, with the same waker, while that sender is still waking it; the sender's own values were there for that park's second look, so it wakes the receiver again only if another sender, finding it parked meanwhile, left the wake to it and said so with `WAKE_AGAIN`, which both clear in one step. Without that bit, a sender streaming to a receiver that keeps up woke it a second time, for nothing, whenever the receiver caught up during the wake. A receiver polled while a sender holds `WAKING` waits on without touching the waker if the stored one wakes it, and otherwise wakes its own task to look again, which spins a poll at a time until that sender is done; that happens only after the receiver moves between tasks.

The fence is the price per message: folding it into the stamp's store as an exchange measured no different.

### Waiting senders

A sender that finds the queue full lists itself on an intrusive list of nodes pinned in the send futures, under a lock, and looks for room again; a drain that freed slots fences, loads how many senders are listed, and only then takes the lock, to wake as many as it freed, oldest first, after releasing it. A send that has not waited does not look at the list, so it may take a slot freed for a woken send, which then lists itself again in its turn: each wait keeps the sequence of its first listing, and one listed again goes ahead of every wait first listed after it, passing only the older woken waits that listed again before it. So the order holds among waiting sends, and one that loses its slot this way loses no place. Making new sends wait behind them would take more than a load of the count on the fast path, since a drain takes the sends it wakes off the list and the count; the woken sends would have to hold their slots until they took them, and pass the wake on when they did. So waiting allocates nothing, a drain with nobody waiting costs a fence and a load, and wakers run outside the lock. The lists reuse the batch of wakers that cancellation's waits use. A send that a drain woke but that is dropped before it tries passes the room on to the next.

### A batch, a budget unit

Taking values one at a time is the expensive part: on `local`, the queue costs 230.0 instructions per message received one at a time from a ring of one slot, and 144.7 in batches of 32. The receiver moves each value into a closure rather than a collection, so a caller pushes it straight where it is going, and a batch, not a value, is the operation that spends the budget.

### Hand-off latency across workers

The queue wakes a waiting receiver at once, but the receiving task runs only when its worker admits the wake. On Native, a send from another worker wakes the receiving task into the inbox of the worker it last ran on (`crates/native/src/worker.rs`, `schedule`), which that worker admits, since 0.10.2, at a check every 4 task polls within a batch and at every batch boundary, ahead of its ready queue ([stall rescue](stall-rescue.md), checks within a batch). So a hand-off waits at most about 4 of the receiving worker's other task polls, while those are short; before, it could wait for a whole batch of them, however short the queue. The latency is not the queue's: the checks shorten it for every cross-worker wake, the queue's included.

### Not in this version

- Closing the receiver while keeping it, to drain what is left: dropping it serves the uses so far.
- Sending a batch with one compare-and-swap and one fence, and a single-producer form with a plain store for the tail, each worth measuring for producers that send in chunks.
- One allocation for the ring and its header, rather than two.

## Scope

- `base-scheduler`: `bounded_queue`, `QUEUE_LENGTH_LIMIT`, `QueueSender`, `QueueReceiver`, `QueueTrySendError` and `QueueSendError`, in `src/queue/`.
- `benchmarks/queue`, comparing the queue with Tokio's, kanal's and crossbeam's bounded channels.
- base-http's bodies and WebSocket senders across workers are to use the queue after a release, and are out of this change.

## Validation

- Unit tests of the ring's races, made deterministic by hooks at the points where they can happen: a send whose position is taken, a park that a send races, a receiver polled by another task while it is woken, a waker that panics, a receiver dropped while it is woken, sends listed, notified and dropped in each order, and woken sends whose room new sends take keeping their places, one or several, whichever lists itself again first.
- Integration tests: order, the exact bound lap after lap, the panics, every error with its value, waiting senders woken oldest first, cancellation before and while waiting, the end of the queue, one wake per park, the budget, `ready_values`, `closed`, values dropped with the receiver, a `SharedBuffer` received at the address it was sent from, four producer threads, and the handles' and futures' `Send` and `Sync`.
- An allocation test: sending, receiving, parking, waking, and waiting for room allocate nothing.
- loom models of a send racing a park, two senders racing for slots, waiting for room, a drain waking a sender, the last sender ending a parked receive, the receiver's drop failing waiting sends and dropping values that race it, `closed`, a woken send dropped unsent passing on its room, and a send that finds the receiver parked while another sender wakes it leaving the wake to that sender.
- Miri, under Stacked and Tree Borrows, over the unit and integration tests.
- Kani proofs, for every length limit and every position, also where the positions wrap: that `advance` keeps each position's index in the ring, which the unchecked slot index relies on; that each limit's lap is a power of two above it and at most a quarter of the positions; that `behind` tells a sender a slot a lap behind its position, which is full, from one at the position or, as far as the proof checks, up to a lap and one ahead, which is free or taken; and the index arithmetic by which the receiver and the ring's drop tell a published value from a free slot. And, for rings of one to three slots, by induction: a new queue is in a state that sends and receives reach, one with the receiver's head at a position and up to the length queued from it; from each such state, at every position, one send, or one receive of up to the length, reaches only slots in the ring, finds room exactly when fewer than the length are queued, takes the values in order, and leads to another such state; and from each, both sides' drops in either order, with a send after the receiver's that passed its check of the receiver first, drop each value once. So every sequence of sends and receives on one thread that neither waits nor parks is covered, however long. Concurrent sends are loom's, whose models start rings of one, two and four slots at position zero, so neither these proofs nor loom's cover senders racing where the positions wrap.
- Complete region coverage of the queue and its benchmark.
