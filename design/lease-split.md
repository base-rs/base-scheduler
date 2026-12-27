# Splitting a pool lease

Decided by the user on 2026-12-14 and implemented for `base-scheduler` 0.6.8. Since the buffer model's step 2, on 2026-12-25, the lease and its views are base-buffer's, re-exported here, and `FrozenBuffer` is named `SharedLease`; this note keeps the names it was decided with. The user's interface simplification of 2026-12-26 deletes the lease, its views and `ReceiveBuffer`: pools and owned reads hand out base-buffer's `OwnedBuffer`, whose `split_to` returns another `OwnedBuffer` and whose `share` makes the `SharedBuffer` that replaces a view, and `is_unique` and `reclaim` go with the lease, since the slot returns to the pool after its last holder and the next acquisition takes it whole; base-buffer's `design/buffer-model.md` records the decisions. A reader that keeps its data in a pool lease can hand out what it has read as immutable views and keep reading after it in the same slot, without a copy and without acquiring another lease. The stream buffer above the scheduler, base-buffer's `StreamBuffer`, is its first user; scheduler primitives stay unopinionated, so the policy of when to share and when to copy lives there.

## Requirement

- **One slot, two kinds of holder.** A lease can freeze the front of its range as a `FrozenBuffer` view while it keeps the rest, writable. The views and the lease then hold the slot together, and the slot returns to the pool when the last of them is dropped, as it does today after the last view of a frozen lease.
- **Regain the slot.** Once no view remains, the lease can take the whole slot back for its next use, with the views' reads ordered before its writes.
- **Unchanged until used.** A lease that never splits behaves, costs and returns exactly as before. No trait changes: `BufferPool`, `ReceiveBuffer`, `IoBuf` and `IoBufMut` are untouched, so the addition is a patch release.

### Interface

```rust
impl BufferLease {
    pub fn split_to(&mut self, n: usize) -> FrozenBuffer;
    pub fn is_unique(&self) -> bool;
    pub fn reclaim(&mut self) -> bool;
}
```

- `split_to(n)` freezes the first `n` bytes of the lease's range as a view and leaves the lease with the rest: its `AsRef`, `AsMut`, `IoBuf` and `IoBufMut` range, and its length, start after them. It panics if `n` exceeds the lease's length.
- `is_unique()` reports whether no view split from the lease remains, with an acquiring load.
- `reclaim()` makes the lease's range the whole slot again when it is unique, with contents initialized but not specified, and returns `false`, changing nothing, while a view remains.
- `freeze(self)` after splits freezes the lease's remaining range, which joins the views in holding the slot; `truncate` limits the remaining range.

## Design

- **Ownership.** Each slot keeps one persistent claim on the slab, owned by its availability bit, a lease, or the group of its frozen views counted in the slot's `readers`. The first split sets `readers` to one for the lease and counts each view with the existing `retain`, so the lease and its views form one group, and the existing `release_reader` returns the slot when the group's count reaches zero. A lease records whether it is in such a group: a joint lease is released as a reader, an exclusive one as before. `freeze` of a joint lease passes its count to the frozen view.
- **Disjoint ranges.** Views split from a lease cover only bytes before the lease's start, and the lease writes only within its range, so no byte is written while a view can read it. `reclaim` acquires the last view's release, through `is_unique`, before it widens the range, and sets `readers` back to zero, since the lease is again the only holder.
- **Pool closure.** Closure retires idle slots; a split slot's claim is retired by the last holder of its group, as an outstanding lease's or frozen group's is today.

## Rationale

The alternative was to leave the lease whole and have a user freeze it, hand out views of the frozen slot, and acquire a new lease and copy any data it has not consumed. That costs a lease acquisition and a copy each time data is shared, and gives up the rest of the slot, which a reader filling slots a read at a time uses next. The reviewed stream buffer in the `buffers` branch measured pooled channel writes of 8 KiB and 16 KiB 11–14% faster than heap storage by sharing pooled data and writing on after it in the same slot, through a crate-private joint claim; this makes that claim a public method of the lease instead, so a buffer outside the scheduler can do the same.

## Validation

`tests/buffers/pooled_buffer.rs`, since pools hand out `OwnedBuffer` in place of the lease, covers a shared piece kept while the buffer writes after it, the slot's return whichever holder drops last, pieces dropped on other threads, reacquiring the slot ordered after their reads with no join, a split buffer and its pieces outliving the pool, sharing after a split, splits of nothing, truncation, splitting the whole window and the panic past it, and a seeded model check of random splits. base-buffer's `slot_pool` unit tests cover a split slot's claim through pool closure, and, since step 2 of the [buffer model](https://github.com/base-rs/base-buffer/blob/main/design/buffer-model.md) moved the slab there, run under Miri in base-buffer's CI; here the pooled-buffer tests run under Miri with Stacked Borrows and Tree Borrows, together with `tests/buffers/buffer_pool.rs` except its two tests that forget an owner on purpose, which Miri's leak check would report, in CI as two parallel jobs that also run seeds 2 and 3 of the model check, forwarded through `-Zmiri-env-forward=MIRI_SEED`, and coverage stays at 100% of regions.
