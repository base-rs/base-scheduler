# Graceful cancellation

Accepted 2026-12-05, for implementation in `base-scheduler` 0.6.5. The model was agreed in discussion with the user, who accepted this note and then [decided its four questions](#decisions) one at a time.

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

// To stop the server:
server.cancel_by(Some(clock.now() + Duration::from_secs(30)));
server.enforce_deadline(&clock).await; // forces the stop at its deadline
```

- `Cancellation::cancel_by(&self, deadline: Option<Instant>) -> bool` requests a graceful stop of this signal and its descendants, to be forced no later than `deadline`, or only when the owner calls `cancel()` if it is `None`. It returns true when it changes the signal's state or moves its deadline earlier.
- `Cancellation::deadline(&self) -> Option<Instant>` is the deadline of the stop this signal has been asked for, if any. On a deferred child that has not been asked to stop, it is the deadline of its nearest stopping ancestor, reported but not followed.
- `Cancellation::deferred_child(&self) -> Cancellation` creates a child that ignores its ancestors' stop requests and is cancelled only when one of them is forced. A stop or cancellation requested on the deferred child itself applies as usual.
- `Cancellation::cancel(&self) -> bool` forces the signal and its descendants, as today. It can now also escalate a stopping signal once, and returns true then too.
- `Cancellation::enforce_deadline(&self, clock: &impl Clock)` waits until the signal is forced, forcing it itself when its deadline passes. Its waits are not cancelled by the signal, which is already cancelled as far as ordinary work is concerned.

There is no `Deadline` type: deadlines are `Instant`s from the owner's [`Clock`](../src/clock.rs), and `Option<Instant>` where there may be none.

### States

A signal is in one of three states:

- **Active**: neither stopping nor cancelled.
- **Stopping**: a stop has been requested, with an optional deadline.
- **Cancelled**: the stop has been forced, or cancellation requested directly.

Each signal's node holds its state in one atomic byte in place of the present `AtomicBool`, its deadline beside it under the family lock, and whether it is deferred.

### Rules

1. **Stopping is cancellation for ordinary work.** `is_cancelled`, `check`, `cancelled()`, watches and `poll_watched` report a stopping signal as cancelled, so every existing operation and loop stops on a stop request as it does on `cancel()` today, and nothing that takes a `Cancellation` needs to change.
2. **Ordinary children follow the stop request.** When a signal starts stopping, its ordinary descendants start stopping with the same deadline, and their waiters are woken. A child created from a stopping signal starts stopping.
3. **Deferred children follow only forcing.** A deferred child stays active while its ancestors are stopping, and is cancelled when one of them is cancelled. Its own descendants follow it as usual: an ordinary child of a deferred child is active until the deferred child is stopped or forced.
4. **Deadlines only move earlier.** `cancel_by` on a stopping signal can bring its deadline forward, and the earlier deadline reaches the descendants that follow the stop. A later deadline, or `None`, leaves it unchanged. A descendant's own earlier deadline is kept.
5. **Cancellation is terminal and escalates once.** `cancel()` moves an active or stopping signal to cancelled and returns true; on a cancelled signal it returns false. `cancel_by` on a cancelled signal does nothing and returns false. So a signal reports at most two state changes: one to stopping and one to cancelled.
6. **The owner enforces the deadline.** A signal never forces itself when its deadline passes, because it has no clock and belongs to no scheduler. The owner that requested the stop calls `cancel()` at the deadline, directly or through `enforce_deadline`.

### Escalation

`cancel()` currently documents that "repeated requests never escalate". That remains true of repeated `cancel()` calls. The change is that `cancel()` after `cancel_by` escalates, which is the point of the two steps. A signal that is never given `cancel_by` behaves exactly as today, so existing callers see no difference, and the change is additive.

### Enforcing the deadline

`enforce_deadline` waits on the signal's node for a change of deadline or state, and on the owner's clock for the current deadline:

- While the signal is active, or stopping without a deadline, it waits for a deadline or for cancellation.
- While it is stopping with a deadline, it sleeps until that deadline through `Clock::sleep_until` with `Cancellation::never()`, restarting the sleep if the deadline moves earlier, and then calls `cancel()`.
- It returns once the signal is cancelled, by itself or by anyone else.

Once a node starts stopping, its existing waiters have all been woken and later waits return at once. Notifying the node's event when its deadline moves or it is forced therefore wakes only `enforce_deadline`. Deferred children's waiters wait on their own nodes, which are notified when they are forced.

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

The hot paths do not change. `is_cancelled` loads one byte and compares it with active, as it now loads one flag. Watched and plain waits wait for the same transition as today, because a stop wakes them. `child()` registers the same weak reference, and a node grows by its deferred flag and its deadline. Stopping walks the descendants without detaching them, so that forcing can reach the deferred ones, and forcing then detaches them as `cancel()` does today. The echo and hello benchmarks will confirm that waits and checks are unchanged.

## Decisions

The user decided each question as recommended on 2026-12-05.

1. **A deferred child reports its ancestor's deadline without following it.** `deadline()` on a deferred child that has not been asked to stop returns the deadline of its nearest stopping ancestor, so that draining work, such as a WebSocket close handshake or an HTTP/1 request body, can plan with the time left. The child is still cancelled only when the stop is forced, by its ancestor's owner. Reporting only its own deadline would make such work take the stop signal or the deadline separately, the pairing a deferred child avoids. Following the deadline would need a clock in the signal, contrary to rule 6. The walk up to the nearest stopping ancestor happens only in `deadline()`, which draining code calls, not in checks or waits.
2. **The helper is a method, `enforce_deadline(&self, clock: &impl Clock)`,** as described in [Enforcing the deadline](#enforcing-the-deadline), returning once the signal is cancelled. It sits beside `cancel_by`, `deadline` and `cancel`, where it is found. A free function would behave the same but be less discoverable. Without a helper, every owner would have to handle a deadline moving earlier itself. An owner with its own event loop can still read `deadline()` and call `cancel()` directly.
3. **No accessor for the stopping state, for now.** Work that should stop takes an ordinary signal, and work that should finish takes a deferred child, so no code needs to ask whether a stop was graceful. A third answer from checks would invite operations to treat stops differently case by case, which rule 1 avoids. An `is_stopping()` or `state()` can be added later without breaking anything, if a use appears.
4. **Released alone as 0.6.5.** The change only adds: existing methods keep their signatures, `cancel()` behaves as today on a signal never given `cancel_by`, and `Cancellation` stays two pointers. Crates that depend on 0.6 adopt it through a lockfile update, so base-http's graceful shutdown can build on it at once. The removal of the `Placement` alias stays in 0.7, a separate release, rather than holding this change for a coordinated breaking release.

## Scope

- `base-scheduler`: the three states, `cancel_by`, `deadline`, `deferred_child`, `cancel()`'s escalation from stopping and `enforce_deadline`.
- Not here: base-http's graceful shutdown, which will use these signals for each connection's stop and its deferred I/O and is described in its own design note, and process signals, which remain the application's.

## Validation

- Unit tests of each rule: a stop reaching ordinary descendants and not deferred ones; forcing reaching both; children created after a stop or after forcing; a deferred child's own stop and cancellation; deadlines moving only earlier, and descendants keeping an earlier deadline of their own; `cancel()` returning true once on escalation and false after.
- Waits: plain and watched waits woken by a stop on an ordinary signal and not on a deferred child, and by forcing on both; a stop racing a wait's registration on another thread.
- `enforce_deadline` under a paused clock: forcing at the deadline, restarting when the deadline moves earlier, waiting without a deadline, and returning when someone else forces the signal.
- The echo benchmark's `+plain` and `+watched` cases and base-http's hello benchmark against 0.6.4, to confirm that checks and waits cost the same.
