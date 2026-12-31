# Renewed cancellations

Accepted 2026-12-31, and implemented in `base-scheduler`; not yet released. Chosen over the alternatives below (as option A of base-http's lock study) because it keeps the handler contract: each stream's handler still owns a cancellation of its own, as a child of the connection's.

## Requirement

An owner that gives each of a run of jobs a child of one signal, such as an HTTP/2 connection giving each of its streams one, can keep a job's child for the next job once the job is done with it, with no lock and no allocation, where making a child takes the family lock, the parent's children lock and an allocation, and dropping one takes the children lock again.

### Interface

```rust
let mut stream = connection.child();
// ... the stream's work, its clones dropped ...
if !stream.renew() {
    stream = connection.child();
}
```

- `Cancellation::renew(&mut self) -> bool` keeps the signal when no clone, watch or child of it is left, the value itself is not watched, and it is neither cancelled nor stopping; a deferred child whose ancestor is asked to stop is not itself stopping, so it is kept. A kept signal behaves as a new child of its parent would: it keeps its place among its parent's children, so its parent's later stop or cancellation reaches it, and a deferred child stays deferred, reading a stop already requested of its ancestors as a new deferred child would.
- It returns false otherwise, and changes nothing: the caller makes a new child. `never` is never kept; a signal made by `new` is kept as a new one.

## Rationale

The lock study of base-http's HTTP/2 server at 1 KiB responses found each stream's child cost three lock acquisitions, two to make it and one to drop it, about 14 atomic read-modify-writes in all and an allocation, which it estimated at 5-6% of the server's cycles. A prototype in base-http that keeps up to 64 retired streams' children and renews one for each new stream measured, under callgrind, 10,190 → 9,738 instructions per request (−4.4%) and 48.6 → 34.7 atomic read-modify-writes (−29%) at 1 KiB, and −1.9% instructions at 64 KiB.

- **Over resetting a node in place under the family lock**: renewing needs no lock at all, since a node no one else holds can only change through its ancestors, which reach it as they would a new child.
- **Over a pool of nodes inside `Cancellation`**: the owner knows when a job is done; a pool inside the signal would need a lock of its own and a policy for its size.
- **Over sharing one cancellation between streams** (option B of the study): each handler would no longer be able to cancel its own stream alone.

The uniqueness check is a strong count of one, read after the value's own watch is ruled out, followed by an acquire fence that pairs with the release in the drop of the last clone, as `Arc`'s own drop does, so that a stop or cancellation requested through a clone before it was dropped is seen. The only weak references are the parent's child registrations, which its stop and cancellation upgrade to reach the node; once the count is one, only that path can change the node, and it reaches a kept signal as it would a new child, whether it comes before the check or after it.

## Scope

- `base-scheduler`: `Cancellation::renew`, a patch release.
- base-http, after that release: the HTTP/2 driver keeps retired streams' cancellations and renews one for each new stream, falling back to a new child.

## Validation

- Unit tests: a kept child keeps its node and its one slot among its parent's children, and its parent's cancellation reaches it; a child is refused while a clone, watch or child of it is left, and a watched value is refused; a cancelled or stopping child, one whose parent stopped, and a child of a cancelled parent are refused; a deferred child stays deferred across a parent's stop and is cancelled by its forcing; `new` signals are kept and `never` is not; a cancellation made through a clone on another thread is seen once that clone is dropped; renewing allocates nothing.
- Miri over the cancellation tests, under stacked and tree borrows.
- base-http's follow-up measures the HTTP/2 server at 1 KiB and 64 KiB under callgrind and perf, with a hana confirmation.
