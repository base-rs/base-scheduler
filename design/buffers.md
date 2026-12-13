# Buffers

A protocol keeps a buffer for each stream it reads or writes: bytes arrive in it, a parser or a writer takes them from its front, and data that must outlive the next read, such as a forwarded body, a queued piece or a kept message, leaves it without a copy. This crate provides that buffer, `Buffer`, beside the owned-storage contracts it extends, `IoBuf` and `IoBufMut`, together with the shared handle it hands data out as, `Shared`, and the loan of its spare room to an owned read, `Lent`. Protocol crates build on it: base-http's body `Frame` is a `Buffer` with the body's end and trailers.

In plain terms: the buffer is a cursor over storage it owns, so a parser reads it in place and a writer sends from it, and it keeps no reference count while its data stays inside it. Only when data escapes does the buffer share its storage, and from then on it writes only after what it shared, moving to new storage when it needs room it cannot reuse. Data it is given, such as a cached response, is kept as a segment in front of its own data, in order, however many there are.

## Summary

- **One buffer at the I/O layer.** `Buffer`, `Shared` and `Lent` live in base-scheduler, next to `IoBuf`, `BufferSlice` and the pools, so every protocol crate, base-http's bodies and WebSocket codec and a future HTTP/2 framer, uses one type, and base-http needs no `unsafe` code of its own.
- **Borrowed by default, shared when data escapes.** Reads fill the buffer's spare room and consumers read its data in place; `take_front` hands the front of the data out as `Shared` without copying, only when the data must live beyond the buffer's next use.
- **Segments in order, any number.** Data given to the buffer at or above its threshold is kept as a `Shared` segment; own data before it is shared first, so order holds and nothing is ever gathered to add data after a segment.
- **Storage reused while unique.** The buffer compacts and reuses its storage in place while nothing else holds it, checked only when it needs room; while its storage is shared it writes only after the shared ranges.
- **Owned reads.** `lend` hands the spare room to a completion-based read as an `IoBufMut` that may outlive its future; `restore` adds what was read in place.
- **Checked unsafe code.** Raw access to storage is confined to `buffer.rs`, `shared.rs` and `lent.rs`, whose invariants are stated in their comments and exercised under Miri with both aliasing models.

## Requirement

- **Placement.** The generic buffer, its shared handle and its loan are part of base-scheduler's root crate and depend on nothing else. Protocol crates add protocol meaning, such as the end of a body, on top of a `Buffer` rather than reimplementing storage, and contain no `unsafe` code for it.
- **No copies of their own.** Data read into the buffer is read where it is: by a parser, by a writer sending it, or by a consumer that takes it. Taking data out (`take_front`), giving shared data in (`give` at or above the threshold) and lending room for an owned read copy nothing.
- **No per-read reference count on the hot path.** Reading into the buffer, reading its data and advancing past it perform no atomic operation and no allocation once the storage exists. Sharing performs one atomic increment for each segment handed out, and one decrement when it is dropped.
- **Disjoint access.** The buffer never writes bytes that a `Shared` or a `Lent` may reach: shared ranges lie before the buffer's data, lent room after it, and the buffer reaches the rest of its storage again only once nothing else holds it, which `Arc::get_mut` establishes with the necessary synchronization.
- **Owned-read safety.** A loan's room stays untouched by the buffer until it is restored or dropped by its holder, including after the read's future is abandoned and a backend keeps the loan until the kernel retires the operation.
- **Bounded memory.** An emptied buffer returns storage grown past twice its read size, and past room its owner reserved or retained, to that size. A shared storage too large to keep is released by the buffer when it empties; its holders free it. A segment taken from the buffer keeps at most one storage alive.
- **Performance.** Against base-http's previous `Frame`, measured with base-http's bodies benchmark and the client benchmark's proxy role on hana, no case regresses beyond the noise between runs, and the cases this model changes, writes through a channel and chunked forwarding, improve.

## Design

### Shared bytes

```rust
/// Immutable bytes shared without copying, cheap to clone.
pub struct Shared { /* owner, address, length */ }

impl Shared {
    pub const fn from_static(bytes: &'static [u8]) -> Self;
    pub fn from_owner<T: AsRef<[u8]> + Send + Sync + 'static>(owner: Arc<T>) -> Self;
    pub fn as_slice(&self) -> &[u8];
    pub fn advance(&mut self, n: usize);
    pub fn truncate(&mut self, n: usize);
    pub fn split_to(&mut self, n: usize) -> Self;
    pub fn range(&self, range: impl RangeBounds<usize>) -> Self;
    /// Mutable when nothing else shares it and its owner is a vector.
    pub fn as_mut_slice(&mut self) -> Option<&mut [u8]>;
    pub fn into_vec(self) -> Vec<u8>;
}
// From Vec<u8>, String, &'static [u8], &'static str, Arc<[u8]>, Arc<Vec<u8>>;
// Deref<Target = [u8]>, AsRef<[u8]>, Clone, Eq, Debug; unsafe impl IoBuf.
```

A `Shared` keeps its bytes' address and length beside its owner, as `bytes::Bytes` does, so reading it never asks the owner. Owners are a static slice, a vector behind an `Arc`, an `Arc<[u8]>`, any `Arc` of bytes, or a buffer's storage, which is a vector behind an `Arc` that the buffer may still be writing after the shared range; a `Shared` therefore never forms a reference to its whole vector unless it covers all of it. It is an `IoBuf`, so a list of them is an `IoBufSequence` for owned vectored writes.

### Buffer

```rust
pub struct Buffer { /* segments, own storage, cursor, policy */ }

impl Buffer {
    pub const READ_SIZE: usize = 16 * 1024;
    pub const fn new() -> Self;
    pub const fn with_read_size(read_size: usize) -> Self;
    pub const fn with_threshold(self, threshold: usize) -> Self;

    // Producers:
    pub fn spare(&mut self) -> &mut [u8];
    pub fn spare_up_to(&mut self, limit: usize) -> &mut [u8];
    pub fn filled(&mut self, n: usize);
    pub fn extend(&mut self, bytes: &[u8]);
    pub fn give(&mut self, data: impl Into<Shared>);
    pub fn give_ref(&mut self, data: &Shared);

    // Consumers:
    pub fn len(&self) -> usize;
    pub fn is_empty(&self) -> bool;
    pub fn data(&self) -> &[u8];
    pub fn data_mut(&mut self) -> &mut [u8];
    pub fn segments(&self) -> impl Iterator<Item = &[u8]>;
    pub fn advance(&mut self, n: usize);
    pub fn take_front(&mut self, limit: usize) -> Option<Shared>;
    pub fn clear(&mut self);

    // Policy:
    pub fn reserve(&mut self, room: usize);
    pub fn set_read_size(&mut self, read_size: usize);
    pub fn set_read_limit(&mut self, limit: usize);
    pub fn retain(&mut self, room: usize);
    pub fn capacity(&self) -> usize;

    // Owned reads:
    pub fn lend(&mut self) -> Lent;
    pub fn lend_up_to(&mut self, limit: usize) -> Lent;
    pub fn restore(&mut self, lent: Lent, n: usize);
}
```

- **Data.** The data is a queue of `Shared` segments, none empty, followed by the own storage's data, `storage[head..tail]`. `data` is the front segment, `segments` all of them in order, and `advance` pops and trims segments before moving `head`.
- **Storage.** Initialized bytes, held as a `Vec<u8>` until any of them is shared, and as an `Arc<Vec<u8>>` from then on. The buffer reads and writes it through a pointer it keeps beside it, so that it never forms a reference to storage others share.
- **Spare room.** `spare` offers the read size, or the room reserved, limited by `limit` and the read limit, after the data. When the room after the data is short, the buffer moves its data to the front of what it may write and, if that is not enough, grows its storage in place while it is unique, as a vector grows, up to twice the read size unless room is reserved or retained, or moves its data to new storage of at least the read size while it is shared. A new buffer's first allocation is what `spare_up_to` asks for.
- **Giving.** Data shorter than the threshold, the read size by default, is copied after the data, as a writer batches small pieces; longer data is kept as a segment, after the own data, which is shared into a segment of its own first. A threshold of 0 keeps every piece, as a producer handing data on wants.
- **Taking.** `take_front(limit)` returns up to `limit` bytes from the front without a copy: the front segment, split when longer, or the own data, shared. The own storage is then shared; the buffer writes after the taken range and moves to new storage only when it runs out of room while the taken data is still held.
- **Contiguous data.** `data_mut` returns the own data in place, a single unshared vector segment in place, and otherwise gathers every segment into new own storage, the one copy the buffer makes on its own initiative, for owners that need contiguous data.
- **Shrinking.** When its data empties, the buffer starts again at the front of its storage if nothing shares it, and returns storage grown past twice the read size, and past the room reserved or retained, to that size; a shared storage of that size is released rather than shrunk.
- **Thread safety.** `Buffer`, `Shared` and `Lent` are `Send` and `Sync`: the buffer's storage moves with it, shared ranges are read-only, and a loan's room is reached only through the loan.

### Lending to owned reads

`lend` returns a `Lent`, an `IoBufMut` over the spare room that holds the storage's `Arc`. Until it is restored the buffer treats its data's end as the end of its storage, so it writes nothing there; if it needs room meanwhile, or a second loan is asked for, it moves its data to new storage and leaves the loan's storage to the loan. `restore(lent, n)` adds the first `n` bytes in place when the buffer has not moved on, and copies them otherwise. A loan dropped without being restored, as a backend drops it when the kernel retires an abandoned read, releases its `Arc`; once nothing else holds the storage, the buffer reclaims it.

### Users

- **HTTP/1 bodies** read the transport straight into a frame's spare room, or copy input the connection buffered with a head; `try_read` fills the spare room from buffered input without a future. The connection's head parser keeps its own vector and parses heads borrowed from it, since heads never escape it.
- **HTTP/1's writers** batch heads, small data and bodies read into the writer's frame and send every segment in one vectored write. A chunk's size line and closing CRLF are slices of their own, placed by offset into the batch, so a batch of several reads goes out as one chunk, and no room is kept in front of the data.
- **Proxying** reads the incoming body into a frame and writes the frame to the outgoing body; on a cleartext connection neither the frame nor the writer copies.
- **The body channel** takes each front segment with `take_front`, without copying the producer's own data, and the reader's frame batches small pieces or keeps large ones.
- **Content parsing** parses the frame's data in place and keeps what the parser has not consumed, gathering only when data arrived in several segments.
- **The WebSocket decoder** keeps its input in a `Buffer`, with a read size, reserved room for a message in one frame and retained room as its memory policy; a session reads its input body into it, `push` gives it a vector, and unmasking uses `data_mut`. A message is decoded with `decode_message()` and read borrowed with `message(&self)`; an owner that keeps it takes it with `take_front`, without a copy, which leaves the decoder writing after it. The decoder's wire module then depends on base-scheduler only, not on base-http.
- **An HTTP/2 framer** reads the connection into one buffer, parses frame headers in place and takes each DATA payload with `take_front` into the stream's body queue, so payloads for many streams share one read without copies.
- **Completion-based reads and pools.** A reader that owns its operations lends the frame's spare room and restores it. A pool's `FrozenBuffer` becomes a `Shared` through `from_owner`; a buffer whose storage comes from a pool is left to a later step, as below.

### Safety

The unsafe code is the buffer's pointer into its storage, `Shared`'s cached address, and the loan's room. Their invariants: storage bytes are initialized and never move while any handle to them exists; shared ranges end at or before the buffer's data, which only moves forward until the storage is unique again; lent room starts at the end of the data, which does not move while the loan is current; and every owner is `Send` and `Sync`. `tests/buffer.rs` and `tests/shared.rs` exercise sharing while writing, reclaiming, growing, gathering, lending, restoring in place and by copy, dropped loans, and moves across threads, and run under Miri with Stacked Borrows and Tree Borrows.

## Rationale

### Borrowed by default

Reference counting each read's data, as `BytesMut` splitting into `Bytes` does, costs an atomic increment and decrement on every read and every forwarded piece, and the bodies benchmark measured representation choices at 3–50% of the cost of 64-byte responses. Most data never leaves the buffer: parsers consume it, writers send it. Keeping a cursor over owned storage makes that case free, and sharing on demand gives the escaping case, a queued piece, a forwarded payload or a kept message, the same zero-copy result as an all-`Bytes` model. Mutable disjoint slices, as `BytesMut::split_to` returns, would add a second mutable owner of the same storage and the `unsafe` code to keep them apart, for no user in these crates: the buffer is the one writer, and what leaves it is immutable.

### A queue of segments

Allowing any number of segments in order removes the old frame's single given segment and its rule that data added after it is gathered, a copy, and with it the writers' need to send before adding. Sharing the own data into a segment before a kept segment costs one atomic increment, only when a large piece is given after small data.

### At the I/O layer

The buffer is not HTTP-specific: the WebSocket codec, an HTTP/2 framer and any stream protocol need the same storage, and a completion-based backend needs it to be owned. Placing it beside `IoBuf` lets its loan implement `IoBufMut` directly, lets `Shared` implement `IoBuf`, and leaves base-http's frame with protocol meaning only. A separate small crate would add a published package and a version to coordinate without removing a dependency, since every user already depends on base-scheduler.

### Not `bytes`

`bytes::BytesMut` and `Bytes` give the same sharing, but splitting reference-counts every piece, `Bytes::from_owner` allocates for each `Arc` owner given, and their mutable views need storage that is not initialized, which `IoBufMut` excludes. The buffer here needs less: one writer, read-only escapes, initialized storage.

## Measurements

Measured on hana against base-http's previous frame, five runs of each, with base-http's [bodies benchmark](https://github.com/base-rs/base-http/blob/main/benchmarks/bodies/readme.md#results-frames-on-base-schedulers-buffer-hana-2026-12-13) and the [client benchmark's proxy role](https://github.com/base-rs/base-http/blob/main/benchmarks/client/proxy-buffers-20261213.md), which record the method and the data:

- **Data that stays in the buffer:** reading request bodies, forwarding them, small requests and responses of every size cost the same as the previous frame, within −1.5% to +2.0% with overlapping runs, except 64 KiB frames reading a `Content-Length` body, 3.8% less, and static 64 KiB responses, 1.7% more, each with runs apart. Instruction counts were 1–7% lower in the cases counted. The proxy's CPU per forwarded request was within −3.0% to +2.3% in every case, with overlapping runs.
- **Data that escapes:** a body written through base-http's channel 64 bytes at a time costs 5.1% less, with 25% fewer instructions, sharing the producer's storage where the previous frame allocated and copied each piece; 16 KiB at a time it costs 6.2% more, with 16% more instructions, since each read's storage stays shared while queued and the producer moves to new storage, allocated, zeroed and given an `Arc`, where the previous frame allocated one vector and copied into it. Pooled storage would remove that allocation; it is not measured.
- **Chunk framing as slices,** which the segment queue makes possible without moving data, costs 6.4% less forwarding a body of 8 KiB chunks.

These cover the cases that decided base-http's frame representation; the uses this model is for beyond them, the WebSocket decoder, an HTTP/2 framer and completion-based reads, are not built yet and not measured.

## Decisions

- **Placement.** Proposed: should the generic buffer live in base-scheduler's root crate, in a separate crate that base-scheduler re-exports, or stay in base-http? Recommended: base-scheduler's root crate, beside `IoBuf`, as built.
- **Model.** Proposed: should the buffer be a cursor that shares its storage only when data escapes, every read be a reference-counted slice, or should frames keep their own storage with one given segment as before? Recommended: the cursor that shares on demand, which keeps reads free of atomics and makes escapes copy-free.
- **Names.** Proposed: `Buffer`, `Shared` and `Lent`, or other names, such as `Bytes` for the shared handle? Recommended: as built; `Shared` keeps base-http's existing name.
- **Owned reads.** Proposed: should the buffer lend its spare room to owned reads now, with `lend` and `restore`, or wait for a reader that uses it? Recommended: now, since it is small, makes frames usable with completion-based reads, and is checked under Miri.
- **Pooled storage.** Proposed: should a buffer take its storage from a `BufferPool`, so that pinned storage is replaced from a pool rather than the allocator, in this step or later? Recommended: later, once a completion-based reader or the HTTP/2 framer measures the allocations it saves.
- **Retention by taken pieces.** Proposed: should a piece taken from a buffer always share its storage, which keeps up to one storage alive per piece, or should small pieces be copied instead? Recommended: always share, since the channel's limits bound the pieces held; revisit if a consumer holds many small pieces for long.

## Scope

`Buffer`, `Shared` and `Lent` in base-scheduler's root crate, their tests, and this note. Protocol crates' use of them, base-http's frame and writers, is in base-http's [body frames](https://github.com/base-rs/base-http/blob/main/design/body-frames.md) design.

## Validation

- Run `cargo test --test buffer --test shared` and the same under Miri, with `MIRIFLAGS=-Zmiri-tree-borrows` too; coverage stays at 100% of regions.
- Inspect that every `unsafe` block in `buffer.rs`, `shared.rs` and `lent.rs` states the invariant it relies on, and that no other file reaches a buffer's storage.
- Measure base-http's bodies benchmark and the client benchmark's proxy role against base-http's previous frame, on hana, with the method its readme records.
