# Cancellation pools

Status: Accepted 2027-01-01 by the coordinator, with the recycle-check split and the full-pool drop of a held spare.

## Requirement

An owner that gives each of a run of jobs a child of one signal, such as an HTTP/2 connection's driver giving each of its streams one, keeps the children of finished jobs and renews one for each new job, rather than making a child for each job and dropping it at the end. A renewed child takes no lock and allocates nothing, where making a child takes the family lock, the parent's children lock and an allocation, and dropping one takes the children lock again. QUIC and HTTP/3 streams are the next owners expected, and perhaps per-connection signals after them.

[`Cancellation::renew`](cancellation-renew.md) keeps one signal that nothing else holds. What it leaves to each owner is the policy for several: which kept child to try, what to do with one still held, and how many to keep. base-http's HTTP/2 driver worked that policy out and measured it, and the pool is that policy, extracted so the next owner needn't work it out again.

### Interface

```rust
let mut streams = CancellationPool::new(connection.clone(), 128);

// For each new stream:
let stream = streams.child();
// ... the stream's work; its handler holds clones ...

// When the stream is retired:
streams.recycle(stream);
```

- `CancellationPool::new(parent: Cancellation, spare_count_limit: usize)`, exported at the crate root next to `Cancellation`, keeps at most `spare_count_limit` spares, which are finished children of `parent`. A limit of zero keeps none, so `child` is `parent.child()` and `recycle` drops what it is given. The limit counts items, since the spares form no sequence for a caller, so it is a `count` limit under the naming rules.
- `child(&mut self) -> Cancellation` pops the oldest spare and renews it. If `renew` refuses because the spare is still held, the spare goes to the back, unless the pool is full, when it is dropped. If the spare is cancelled or stopping, it can never be renewed, so it is dropped. Either way, `child` returns `parent.child()`. It tries one spare only, and never scans.
- `recycle(&mut self, Cancellation)` keeps a finished child at the back, dropping the oldest spare when the pool is full. It keeps only a plain, unwatched, active child of the pool's parent, and drops anything else at once (see Rationale). A cancelled or stopping child, such as a reset stream's, is dropped silently. Another parent's child, a deferred child or a watched value is a caller's bug, since a caller recycles only what `child` gave it: it is dropped in every build, and fails a debug assertion.
- A pool has a single owner: every method takes `&mut self`, and the documentation's first line says so. It adds no lock or atomic of its own. Beyond making and dropping children, which lock as they always do, it uses `renew`'s strong-count load and fence, the state load behind `recycle`'s check, and on a refused try a state load in `child`. It is `Send`, so it moves with its owner's task.
- `renew` stays public and unchanged.

## Rationale

The policies are base-http's (`stream-spares`, rank 3 B of its lock study), where each is guarded by a test:
- **Oldest first:** a spare refused because a handler, or work it spawned, still holds a clone goes to the back. The next try is then on the signal retired longest ago, the likeliest to be free. Trying the newest first would retry the one most likely still held.
- **One try per `child`:** this bounds `child`'s cost at one renewal attempt, about a load and a compare. A signal held for a long time costs one refused try per pass through the queue, never a scan.
- **Cancelled and stopping spares are dropped, never kept:**
  - `renew` refuses any signal that isn't active, and states only move forward, so such a spare never becomes renewable. Keeping it would spend later tries on it.
  - `recycle` drops one at once, such as a reset stream's signal.
  - `child` drops one that was cancelled while it was a spare.
- **The bound:**
  - Each refused try makes a new child for that job, and that child joins the queue when its job retires. A signal held for the connection's life therefore grows the queue by about one per pass through it, and the bound stops that.
  - When the pool is full, `recycle` drops the oldest spare, not the one it is given.
  - In steady use the queue holds about as many spares as the most jobs open at once, less those open now.
- **A spare held for good is dropped once the pool is full:**
  - A handler may keep its signal for good, as by storing it in a long-lived task. Pushed back each time it is refused, such a spare would take a slot forever. Enough of them would fill the pool with spares that never renew, and every job would then pay a refused try and the full cost of a new child.
  - Neither drop rule at `recycle` heals that. With jobs run one after another, as in the model below, the pool is full at `recycle` only right after `child` has refused a held spare and pushed it to the back, so the oldest that `recycle` drops is the spare behind it, usually a free one, and the held spare is never at the front when a drop happens.
  - So when the pool is full, `child` drops a refused spare that is still held, rather than pushing it back. That drop is a plain decrement while its holder still has a clone, and the holder's last drop frees it, as it would without a pool. A full pool has spares to spare, and a held one is the least likely to be renewed.
  - A small model of one spare held throughout 40 jobs, run one after another with a limit of 4:

    | Policy | Refused tries | Held spare still kept at the end |
    |---|---:|---|
    | `recycle` drops the oldest when full | 15 | yes |
    | `recycle` drops the signal it is given when full (base-http's) | 12 | yes |
    | `child` drops a refused held spare when full, and `recycle` the oldest (chosen) | 4 | no |
- **What a parent's cancellation does:**
  - Spares keep their places among the parent's children, so the parent's cancellation or stop reaches each spare, and each child renewed from one, as it would reach a new child.
  - A spare cancelled or stopped this way is dropped when `child` meets it, and `child` returns `parent.child()`, which starts cancelled or stopping as any new child of that parent does.
  - The cancellation walks the spares too, once.
- **The memory bound:**
  - Each spare is a node's allocation (about 200 bytes on 64-bit targets), a 16-byte slot in the queue, and an 8-byte slot among the parent's children: about 29 KB at a limit of 128.
  - The queue's capacity grows as it fills, up to less than twice the limit's slots, so `recycle` allocates only while the pool grows towards its largest size and `child` never does.
  - A renewed node keeps whatever capacity its lists of children and watches grew to.
  - Everything is freed when the pool is dropped.
- **Why `recycle` checks what it keeps, in every build:**
  - `renew` checks only that nothing else holds a signal and that it is active. It cannot tell whose child the signal is.
  - A signal from another parent would come out of `child` as this parent's child, but this parent's cancellation would not reach it. A deferred child would ignore this parent's stops. A watched value is never renewed.
  - So `recycle` keeps only a plain, unwatched, active child of this pool's parent, which is a few loads and compares, and drops anything else. Dropping a signal never cancels it.
  - The cases differ in how they are dropped:
    - A cancelled or stopping child is normal, such as a reset stream's signal, so it is dropped silently.
    - Another parent's child, a deferred child or a watched value can only come from a caller's bug, since a caller recycles only what `child` gave it. It is dropped in every build too, and fails a `debug_assert!`, so that tests and debug builds catch the bug.
  - The check cannot tell where a child came from. A child the caller made with `parent.child()`, or one from another pool of the same parent, is kept, and is exactly what `child` would give out. A pool of `never` keeps any signal made by `Cancellation::new()`, which is what `never.child()` makes. Both are harmless, since `renew` still requires that nothing else holds the signal.
  - A debug assertion alone would cost nothing in a release build, but it would let a release build hand out a signal its parent's cancellation does not reach. Rejecting would make every caller handle an error for a case that is harmless to drop.
- **Why the pool has a single owner:**
  - The owner that starts and retires the jobs, such as a connection's driver, already runs them one at a time, so `&mut self` costs it nothing.
  - A pool shared between tasks would need a lock or atomics of its own, which is the cost renewing removes.
- **Why a type rather than a recipe beside `renew`:**
  - Each owner would otherwise rewrite the queue, the one try, the bound and the drop rules, and the tests that guard them.
  - The [renew design](cancellation-renew.md) rejected a pool inside `Cancellation`, which would need a lock and a size policy. This pool is outside the signal, owned by the code that knows when a job is done, so it needs neither.
- **What stays with the caller:**
  - The limit.
  - Whether a job's signal is recycled at all: base-http's HTTP/2 driver recycles only the server's streams, since its client hands its streams' signals to the caller.

## Scope

- `base-scheduler`: `CancellationPool`, for 0.10.3.
- base-http, after that release: the HTTP/2 driver's spares move to a `CancellationPool` (limit: `concurrent_stream_count_limit`, at most 128), keeping its role check.

## Validation

- **Unit tests:**
  - a renewed child is fresh: active, unwatched, with no clones or children, and in its old place among the parent's children;
  - a spare still held is skipped and tried again later, and fails under newest-first;
  - the bound, with the oldest dropped when the pool is full, and a limit of zero;
  - a spare held for good while the pool fills leaves it once the pool is full, and later children are renewed from the free spares;
  - a parent's cancellation and stop reach the spares and the children renewed from them;
  - cancelled and stopping signals aren't kept; deferred, watched and foreign signals, and `never`, aren't kept and fail the debug assertion;
  - a successful `child` allocates nothing.
- **Coverage:** 100%.
- **Miri:** the tests under stacked and tree borrows.
- **Loom:** no model, since the pool adds no concurrency beyond `renew`'s.
- **Callgrind:** instructions for a `child` and `recycle` round trip, against `parent.child()` and a drop, and the instructions that `recycle`'s check and `child`'s full-pool branch cost.
