# Graceful cancellation

Accepted 2026-12-05, implemented for `base-scheduler` 0.6.5 and measured the same day. The model was agreed in discussion with the user, who accepted this note and then [decided its four questions](#decisions) one at a time. Designing base-http's graceful shutdown on it the same day found two points of friction, and the user revised the third decision and rule 6 to remove them.

## Requirement

A server stopping gracefully asks its connections to stop, lets each finish the exchange it is in, and then, if a deadline passes first, forces them. Today a `Cancellation` has one transition, so a connection must choose between two wrong signals: if its reads and writes take the server's cancellation, the stop request interrupts the exchange it should finish; if they take a signal of their own, the server must reach every connection to force it.

The signal itself should carry both steps. A stop request with an optional deadline reaches the work that should stop, such as a connection's loop that would accept another request, while the operations that should finish, such as that exchange's reads and writes, continue until the stop is forced. The owner forces it when the deadline passes. `cancel()` keeps its meaning: stop now.

### Interface

```rust
let server = Cancellation::new();

// In each connection's task:
let stop = server.child();          // follows the stop request
let io = stop.deferred_child();     // follows only forcing
while !stop.is_cancelled() {
    serve_one_exchange(&io).await?;  // reads and writes finish the exchange
}

// Work under `io` that never ends by itself winds down when asked:
io.stop_requested().await;           // then close; forcing bounds the close

// To stop the server:
server.cancel_by(Some(clock.now() + Duration::from_secs(30)));
server.enforce_deadline(&clock).await; // its owner forces it at the deadline
```

- `Cancellation::cancel_by(&self, deadline: Option<Instant>) -> bool` requests a graceful stop of this signal and its descendants, to be forced no later than `deadline`, or only when the owner calls `cancel()` if it is `None`. It returns true when it changes the signal's state or moves its deadline earlier.
- `Cancellation::deadline(&self) -> Option<Instant>` is the deadline of the stop this signal has been asked for, if any. A deferred child reports only a stop requested of itself.
- `Cancellation::deferred_child(&self) -> Cancellation` creates a child that ignores its ancestors' stop requests and is cancelled only when one of them is forced. A stop or cancellation requested on the deferred child itself applies as usual.
- `Cancellation::stop_requested(&self)` waits until this signal is asked to stop, or, for a deferred child, until it or one of its ancestors is. On an ordinary signal it is `cancelled()`. On a deferred child it lets work that must finish but never ends by itself, such as a WebSocket session, learn of the stop and wind down, while the child stays active until the stop is forced.
- `Cancellation::cancel(&self) -> bool` forces the signal and its descendants, as today. It can now also escalate a stopping signal once, and returns true then too.
- `Cancellation::enforce_deadline(&self, clock: &impl Clock)` waits until the signal is forced, forcing it itself when its deadline passes. Its waits are not cancelled by the signal, which is already cancelled as far as ordinary work is concerned.

There is no `Deadline` type: deadlines are `Instant`s from the owner's [`Clock`](../src/clock.rs), and `Option<Instant>` where there may be none.

### States

A signal is in one of three states:

- **Active**: neither stopping nor cancelled.
- **Stopping**: a stop has been requested, with an optional deadline.
- **Cancelled**: the stop has been forced, or cancellation requested directly.

Each signal's node holds its state in one atomic byte in place of the present `AtomicBool`, and whether it is deferred. Its deadline, and the event that deferred work waits on for a stop, live in a box allocated when the node is first given a deadline or deferred work first waits on it, as [the implementation measured](#the-implementation-measured) explains.

### Rules

1. **Stopping is cancellation for ordinary work.** `is_cancelled`, `check`, `cancelled()`, watches and `poll_watched` report a stopping signal as cancelled, so every existing operation and loop stops on a stop request as it does on `cancel()` today, and nothing that takes a `Cancellation` needs to change.
2. **Ordinary children follow the stop request.** When a signal starts stopping, its ordinary descendants start stopping with the same deadline, and their waiters are woken. A child created from a stopping signal starts stopping.
3. **Deferred children follow only forcing.** A deferred child stays active while its ancestors are stopping, and is cancelled when one of them is cancelled. It observes their stop request through `stop_requested`, without following it. Its own descendants follow it as usual: an ordinary child of a deferred child is active until the deferred child is stopped or forced.
4. **Deadlines only move earlier.** `cancel_by` on a stopping signal can bring its deadline forward, and the earlier deadline reaches the descendants that follow the stop. A later deadline, or `None`, leaves it unchanged. A descendant's own earlier deadline is kept.
5. **Cancellation is terminal and escalates once.** `cancel()` moves an active or stopping signal to cancelled and returns true; on a cancelled signal it returns false. `cancel_by` on a cancelled signal does nothing and returns false. So a signal reports at most two state changes: one to stopping and one to cancelled.
6. **Each owner enforces the deadline on the signals it owns.** A signal never forces itself when its deadline passes, because it has no clock and belongs to no scheduler. An owner that creates a child for work it supervises, such as a server for its connections, calls `cancel()` on that child at the deadline, directly or through `enforce_deadline`, so whoever requested the stop need not. Several owners enforcing the same deadline agree, since forcing is idempotent.

### Escalation

`cancel()` currently documents that "repeated requests never escalate". That remains true of repeated `cancel()` calls. The change is that `cancel()` after `cancel_by` escalates, which is the point of the two steps. A signal that is never given `cancel_by` behaves exactly as today, so existing callers see no difference, and the change is additive.

A second transition means a second notification of the same events, and a waker woken by the stop may force it from inside its wake. Notifications made while a thread is already delivering are therefore queued on that thread and delivered when the outer delivery finishes, so that delivery never nests however wakes chain, and a call made within a wake returns before its own waiters are woken. Once the thread's queue has been destroyed, as when a thread-local destructor cancels a signal at thread exit, notifications are delivered directly, nested in the delivery that made them. A waker that panics during delivery still has the waits taken off the list with it woken, leaves the waits its event had not yet taken listed for its next notification, as `event-listener` left its unnotified listeners, and loses the notifications queued behind it, including those made by the wakes of the waits taken with it.

The queue was first needed because `event-listener`, which kept a signal's waits until 0.8.1, woke a task while holding its event's lock, so notifying that event again from the wake would deadlock. That lock also made a wake that polled or dropped a wait registered on any signal's event hang, on the event being delivered or, with two threads delivering two signals, on each other's, and 0.8.1 documented a rule against it. Since 2026-12-27, by the user's decision that day, each signal keeps its waits in its own list, nodes in the waits' pinned futures, and wakes them after releasing its lock, a batch at a time, in the order they joined, as base-buffer's pool has since base-buffer#14, so a waker may poll or drop any wait within `wake`, and the rule is gone. A wait checks its condition under the list's lock before joining, so nothing joins once a notification has begun, and a notification ends. The watches and the enforcers keep their own locks, as before, so the list's lock is held across no executor code, and no lock is taken while it is held. The queue remains, for the reasons above.

### Enforcing the deadline

`enforce_deadline` waits for a change of the signal's deadline or state, and on the owner's clock for the current deadline:

- While the signal is active, or stopping without a deadline, it waits for a deadline or for cancellation.
- While it is stopping with a deadline, it sleeps until that deadline through `Clock::sleep_until` with `Cancellation::never()`, restarting the sleep if the deadline moves earlier, and then calls `cancel()`.
- It returns once the signal is cancelled, by itself or by anyone else.

Each call keeps its waker in a slot in the node's stop state, which a stop, a deadline moving earlier and forcing empty and wake outside every lock, as watches' wakers are, and which the call removes when its future is dropped, so short-lived calls on a long-lived signal leave nothing behind. A call on a signal already cancelled returns without registering. They are slots, not waits on the node's list, since a deadline moving earlier wakes them again, while the list wakes each wait once, for good. They were first kept apart from `event-listener`'s listeners because it passed a dropped listener's notification on to the next while holding the event's lock, and an enforcer's waker woken that way could not safely force the signal.

A stop also notifies its deferred descendants, without changing their state, so that their `stop_requested` waits wake. It notifies a second event of each node, which only `stop_requested` waits on, so a deferred child's `cancelled()` waits and watches are not woken until it is forced. The second event allocates its state on its first wait, so nodes that no deferred work waits on pay one pointer for it.

An owner with its own timer, such as a server's supervising task that already selects over other events, can instead read `deadline()` and call `cancel()` itself.

## Rationale

### One signal rather than two

Giving each connection a stop signal and a separate I/O signal, both owned by the server, works today, but every owner must keep the pair, propagate stops to one and forcing to the other, and repeat this at every level: server, connection, exchange, WebSocket session. A deferred child records the relationship once, where the work is created, and the signal family propagates both steps through the existing child registry.

### Stopping reads as cancelled

Making a stopping signal report cancelled keeps every existing operation correct without change: a loop that checks its signal stops taking work, and an operation given an ordinary child stops waiting. Code that must finish what it started opts in by taking a deferred child for it. The alternative, a third answer from every check, would make every operation decide what a stop means, when only the few that drain need to know.

### The signal does not own a timer

`Cancellation` is runtime-independent and has no clock, and deadlines from different clock domains are not comparable. The owner already holds the scheduler's `Clock`, so it enforces the deadline. This also keeps simulated and paused clocks substitutable, as `Clock` requires.

### Semantics compared with Async

Async's tasks can defer cancellation around a block, so that a stop requested during it takes effect when the block ends, and its deadlines bound a sequence of operations by an absolute time. Here a deferred child plays the first role for the operations given it, but ends when the stop is forced rather than when a block exits, and a deadline is an `Instant` carried by the stop request. The comparison is of semantics only; nothing here follows Async's structure.

### The cost

The hot paths do not change. `is_cancelled` loads one byte and compares it with active, as it now loads one flag. Watched and plain waits on ordinary signals wait for the same transition as today, because a stop wakes them. `child()` registers the same weak reference, and a node grows by one pointer-sized slot for its stop state. Stopping walks the descendants without detaching them, so that forcing can reach the deferred ones, and forcing then detaches them as `cancel()` does today. [The implementation measured](#the-implementation-measured) records what this costs a client that creates a child per exchange. `defer_cancel`'s future is 16 bytes larger, since `stop_requested()` holds a little more state than `cancelled()`.

### The implementation measured

base-http's client benchmark creates a child signal for every exchange, then checks and waits on it, so it is the most sensitive use. On hana, its client built with base-http at `3ef69cf` against `base-scheduler` 0.6.4 and against this implementation, `base-open` and `base-call` over HTTP, 10 interleaved `perf stat` rounds at 1 and 32 connections, then 15 more at 32:

- User instructions per response rose by 0.13–0.19%, about 30, in every round: a child's node initializes and drops its new fields.
- A first version kept the deadline and the second event in each node, growing it from 152 to 184 bytes, 200 with its reference counts, so that it spanned four cache lines instead of three. L1 fills per response rose by 1.1–2.0% at 32 connections, in every round. Both are needed only during a stop, so they now live in a box allocated when a node first stops or deferred work first waits for one, and the node is 168 bytes, 184 with its counts.
- With the box, L1 fills, user cycles, user CPU and throughput changed by amounts of opposite sign on the two paths, which run the same cancellation code, within the host's run-to-run spread of about 3%: for example, at 32 connections over 15 rounds, user cycles +1.3% and +0.2%, and L1 fills +1.1% and −0.7%.

## Decisions

The user decided each question as recommended on 2026-12-05, revised the third and added the fifth the same day, and, asked during implementation whether the design was larger than its users needed, trimmed the first and third and added the sixth.

1. **A deferred child reports only its own deadline.** First decided as reporting the deadline of its nearest stopping ancestor, so that draining work could plan with the time left. Implementation found no user that needs it: a WebSocket close is bounded by its own close timeout and by forcing at the deadline, and owners enforce the deadline of the signals they own, whose `deadline()` they read directly. The user trimmed it on 2026-12-05, so `deadline()` reads one field. It can be added later without breaking anything, if a use appears.

2. **The helper is a method, `enforce_deadline(&self, clock: &impl Clock)`,** as described in [Enforcing the deadline](#enforcing-the-deadline), returning once the signal is cancelled. It sits beside `cancel_by`, `deadline` and `cancel`, where it is found. A free function would behave the same but be less discoverable. Without a helper, every owner would have to handle a deadline moving earlier itself. An owner with its own event loop can still read `deadline()` and call `cancel()` directly.

3. **A deferred child can observe a stop request, through futures; no general state accessor.** First decided as no accessor at all, on the reasoning that a deferred child already distinguishes a stop from forcing where it matters. That holds for work that finishes by itself, but not for work that never does, such as a WebSocket session, a streamed response or a long poll, which runs under a deferred child and must learn of the stop to wind down: without a way to observe it, every such layer would need the ordinary stop signal passed beside its deferred one, the pairing deferred children avoid. So `stop_requested()` was added, as a future rather than a callback registered on the signal. A synchronous `is_stop_requested()` was proposed beside it and trimmed during implementation, since nothing calls it. A WebSocket session waits on `stop_requested()` as one more arm of its writer's select, a registration once per session and an atomic load per poll, and queues its closing frame itself. A callback would need a boxed closure per registration, would run on the canceller's thread during cancellation, would need a guard to unregister it, and would add a second mechanism beside wakers. An `is_stopping()` or `state()` accessor is still not added.

4. **Released alone as 0.6.5.** The change only adds: existing methods keep their signatures, `cancel()` behaves as today on a signal never given `cancel_by`, and `Cancellation` stays two pointers. Crates that depend on 0.6 adopt it through a lockfile update, so base-http's graceful shutdown can build on it at once. The removal of the `Placement` alias stays in 0.7, a separate release, rather than holding this change for a coordinated breaking release.

5. **Each owner enforces the deadline on the signals it owns.** Rule 6 first said that the owner that requested the stop enforces it. An application that stops a server would then have to run `enforce_deadline` beside `Server::run`, or its connections would never be forced, and every other owner would have the same duty. Instead each owner, such as `Server::run` for its connections' signal, enforces the deadline on the child signals it creates, which carry the deadline by rule 2, so the application only calls `cancel_by` and awaits the server.

6. **`defer_cancel` reacts to stop requests.** `defer_cancel` calls its callback when it observes cancellation, through `cancelled()`, which on a deferred child fires only when the stop is forced, too late for the work it was meant to drain. It now waits on `stop_requested()`, which is `cancelled()` on every other signal, so its behaviour changes only on deferred children, which are new. It is the callback form of reacting to a stop, built on the future, so the signal stores no callbacks.

## Scope

- `base-scheduler`: the three states, `cancel_by`, `deadline`, `deferred_child`, `stop_requested`, `cancel()`'s escalation from stopping, `enforce_deadline`, and `defer_cancel` reacting to stop requests.
- Not here: base-http's graceful shutdown, which will use these signals for each connection's stop and its deferred I/O and is described in its own design note, and process signals, which remain the application's.

## Validation

- Unit tests of each rule: a stop reaching ordinary descendants and not deferred ones; forcing reaching both; children created after a stop or after forcing; a deferred child's own stop and cancellation; deadlines moving only earlier, and descendants keeping an earlier deadline of their own; `cancel()` returning true once on escalation and false after.
- Waits: plain and watched waits woken by a stop on an ordinary signal and not on a deferred child, and by forcing on both; a stop racing a wait's registration on another thread.
- `stop_requested`: ready on an ordinary signal when it stops, on a deferred child when it or an ancestor stops while the child stays active, and on both when forced; a deferred child's `cancelled()` waits and watches not woken by an ancestor's stop; `defer_cancel` calling its callback at an ancestor's stop on a deferred child.
- Wakes within a delivery: a wake that polls and drops other waits on the signal delivering it, for each wait that registers on a signal's list, a pool's wake within a delivery that drops an `acquire` given the delivering signal, and two threads delivering two signals whose wakes each drop a wait on the other, each on a thread with a deadline, hanging with `event-listener` and passing with the signal's own list, and, from an earlier version of the list that shared its lock, an `enforce_deadline` waker dropped when replaced that drops a stop wait, and a watch's waker clone that drops a wait while another thread cancels, which hung; a signal waking its waits in the order they waited; and a waker panicking during a stop, whose batch is still woken and whose later waits are left for the force (`tests/cancellation/cancellation_wakes.rs`); the list's batches, re-polls, races with cloning and panicking wakers, checked under Miri; and a re-poll without the lock racing a notification, in loom models (`src/cancellation/event/loom.rs`) and a threaded test, and racing a drop, in loom.
- `enforce_deadline` under a paused clock: forcing at the deadline, restarting when the deadline moves earlier, waiting without a deadline, and returning when someone else forces the signal.
- The echo benchmark's `+plain` and `+watched` cases and base-http's hello benchmark against 0.6.4, to confirm that checks and waits cost the same.
