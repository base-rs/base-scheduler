# Buffers

A protocol keeps a buffer for each stream it reads or writes: bytes arrive in it, a parser or a writer takes them from its front, and data that must outlive the next read, such as a forwarded body, a queued piece or a kept message, leaves it. This crate provides that buffer, `StreamBuffer`, for any sequential byte source, beside the owned-storage contracts it extends, `IoBuf` and `IoBufMut`, together with the shared handle it hands data out as, `SharedBytes`, and the loan of its spare room to an owned read, `StreamBufferLoan`. Protocol crates build on it: base-http's bodies are read into and written from a `StreamBuffer`.

In plain terms: the buffer is a cursor over storage it owns, so a parser reads it in place and a writer sends from it, and it keeps no reference count while its data stays inside it. When data escapes, the buffer shares its storage if the piece is large and copies it if small, and from then on it writes only after what it shared, moving to new storage when it needs room it cannot reuse. Data it is given, such as a cached response, is kept as a segment in front of its own data, in order, however many there are.

## Summary

- **One buffer at the I/O layer.** `StreamBuffer`, `SharedBytes` and `StreamBufferLoan` live in base-scheduler, next to `IoBuf`, `BufferSlice` and the pools, so every protocol crate, base-http's bodies and WebSocket codec and a future HTTP/2 framer, uses one type, and base-http needs no `unsafe` code of its own.
- **Borrowed by default, shared when data escapes.** Reads fill the buffer's spare room and consumers read its data in place; `take_front` hands the front of the data out as `SharedBytes` when the data must live beyond the buffer's next use, sharing large pieces and copying small ones.
- **Own data and segments in order, any number.** Data given to the buffer at or above its threshold is kept as a `SharedBytes` segment after the data already there, own or given, without touching the own data; only own data written after a kept segment needs the own data before it shared into a segment of its own, so order holds and nothing is ever gathered to add data after a segment.
- **Storage counted by its holders.** The own storage is a heap block with one count of its holders in the same allocation, or a slot of a `HeapBufferPool`; the buffer reuses it in place, and grows a block in place, while it is the only holder, which one atomic load establishes.
- **Owned reads.** `lend` hands the spare room to a completion-based read as an `IoBufMut` that may outlive its future; `restore` adds what was read in place.
- **Checked unsafe code.** Raw access to storage is confined to `stream_storage.rs`, `stream_buffer.rs`, `shared_bytes.rs` and `stream_buffer_loan.rs`, with the pool's joint slot claim in `heap_buffer_pool.rs` and `frozen_buffer.rs`; their invariants are stated in their comments and exercised under Miri with both aliasing models.

## Requirement

- **Placement.** The buffer, its shared handle and its loan are part of base-scheduler's root crate and depend on nothing else. Protocol crates add protocol meaning, such as the end of a body, beside a `StreamBuffer` rather than reimplementing storage, and contain no `unsafe` code for it.
- **No copies of their own for large data.** Data read into the buffer is read where it is: by a parser, by a writer sending it, or by a consumer that takes it. Taking large data out, giving shared data in at or above the threshold, and lending room for an owned read copy nothing; taking a small piece of the own storage copies it, which bounds what the piece keeps alive.
- **No per-read reference count on the hot path.** Reading into the buffer, reading its data and advancing past it perform no atomic operation and no allocation once the storage exists, except that advancing to empty data while some of the storage is shared or lent performs one acquiring load, to start again at the storage's front once nothing else holds it. Sharing performs one atomic increment for each piece handed out, and one decrement when it is dropped; each `lend` and `restore` performs one atomic increment or decrement.
- **Disjoint access.** The buffer never writes bytes that a `SharedBytes` or a `StreamBufferLoan` may reach: shared ranges lie before the buffer's data, lent room after it, and the buffer reaches the rest of its storage again only once nothing else holds it, which an acquiring load of the holders' count establishes.
- **Owned-read safety.** A loan's room stays untouched by the buffer until it is restored or dropped by its holder, including after the read's future is abandoned and a backend keeps the loan until the kernel retires the operation.
- **Bounded memory.** An emptied buffer returns storage grown past twice its read size, and past room its owner reserved or retained, to that size. A shared storage too large to keep is released by the buffer when it empties; its holders free it. A piece taken from the buffer that is part of a heap block or pool slot, the buffer's own storage, another buffer's or a pool view converted from a `FrozenBuffer`, keeps alive at most about twice its own length of that storage, being copied otherwise; given data of any other kind, such as a vector or static bytes, is handed out without a copy.
- **Performance.** Against base-http's previous `Frame`, measured with base-http's bodies benchmark and the client benchmark's proxy role on hana, no case regresses beyond the noise between runs. Two cases do not meet this yet and are open, as [the comparison](#against-the-previous-frame) records: built 64 KiB responses, +13.3% with runs apart in one set of runs and +1.7% to +5.9% with overlapping runs in others, and 1 MiB chunked uploads through the proxy, 1.3–2.5% more CPU at concurrency 32 with runs apart.

## Design

### Shared bytes

```rust
/// Bytes shared without copying, cheap to clone, and read-only while shared.
pub struct SharedBytes { /* holder, address, length */ }

impl SharedBytes {
    pub const fn from_static(bytes: &'static [u8]) -> Self;
    pub fn from_owner<T: AsRef<[u8]> + Send + Sync + 'static>(owner: Arc<T>) -> Self;
    pub fn as_slice(&self) -> &[u8];
    pub fn advance(&mut self, n: usize);
    pub fn truncate(&mut self, n: usize);
    pub fn split_to(&mut self, n: usize) -> Self;
    pub fn range(&self, range: impl RangeBounds<usize>) -> Self;
    /// Mutable when nothing else holds its owner, a vector or stream buffer
    /// storage, for any range of it.
    pub fn as_mut_slice(&mut self) -> Option<&mut [u8]>;
    pub fn into_vec(self) -> Vec<u8>;
}
// From Vec<u8>, Box<[u8]>, String, &'static [u8], &'static [u8; N],
// &'static str, Arc<[u8]>, Arc<Vec<u8>>, FrozenBuffer and
// BufferSlice<FrozenBuffer>; Deref<Target = [u8]>, AsRef<[u8]>, Clone,
// Default, Eq, Hash, Debug, and PartialEq with byte arrays both ways;
// unsafe impl IoBuf.
```

A `SharedBytes` keeps its bytes' address and length beside its holder, as `bytes::Bytes` does, so reading it never asks the holder. Holders are a static slice, a vector behind an `Arc`, an `Arc<[u8]>`, any `Arc` of bytes, a stream buffer's heap block, or a pool slot. A vector is held behind one `Arc`, a small allocation beside the vector, so that `as_mut_slice` and `into_vec` can return it without a copy when nothing else holds it; an `Arc<[u8]>` keeps its own `Arc`, to avoid an allocation for each conversion. A pool's `FrozenBuffer`, or a `BufferSlice` of one, becomes a `SharedBytes` by joining the slot's holders, without an allocation. A `SharedBytes` never forms a reference to more than its own range, since a stream buffer may still be writing after it. It is an `IoBuf`, so a list of them is an `IoBufSequence` for owned vectored writes. A `StreamBuffer` built from a vector or a `SharedBytes` holds it as a given segment, without a copy, and has a threshold of 0, so it keeps whatever else it is given too.

### Stream buffer

```rust
pub struct StreamBuffer { /* segments, own storage, cursor, policy */ }

impl StreamBuffer {
    pub const READ_SIZE: usize = 16 * 1024;
    pub const fn new() -> Self;
    pub const fn with_read_size(read_size: usize) -> Self;
    pub const fn with_threshold(self, threshold: usize) -> Self;
    pub fn with_pool(self, pool: HeapBufferPool) -> Self;

    // Producers:
    pub fn spare(&mut self) -> &mut [u8];
    pub fn spare_up_to(&mut self, limit: usize) -> &mut [u8];
    pub fn filled(&mut self, n: usize);
    pub fn extend(&mut self, bytes: &[u8]);
    pub fn give(&mut self, data: impl Into<SharedBytes>);
    pub fn give_ref(&mut self, data: &SharedBytes);

    // Consumers:
    pub fn len(&self) -> usize;
    pub fn is_empty(&self) -> bool;
    pub fn data(&self) -> &[u8];
    pub fn data_mut(&mut self) -> &mut [u8];
    pub fn segments(&self) -> impl Iterator<Item = &[u8]>;
    pub fn advance(&mut self, n: usize);
    pub fn take_front(&mut self, limit: usize) -> Option<SharedBytes>;
    pub fn clear(&mut self);

    // Policy:
    pub fn reserve(&mut self, room: usize);
    pub fn set_read_size(&mut self, read_size: usize);
    pub fn set_read_limit(&mut self, limit: usize);
    pub fn read_limit(&self) -> usize;
    pub fn retain(&mut self, room: usize);
    pub fn capacity(&self) -> usize;

    // Owned reads:
    pub fn lend(&mut self) -> StreamBufferLoan;
    pub fn lend_up_to(&mut self, limit: usize) -> StreamBufferLoan;
    pub fn restore(&mut self, loan: StreamBufferLoan, n: usize);
}
```

- **Any byte source.** The buffer is not tied to a reader type: a socket stream reader's `read_into`, a pipe or file read, a TLS session or a protocol body fills its spare room, and anything that consumes bytes in order reads its front.
- **Data.** The data is a queue of `SharedBytes` segments, `front`, then the own storage's data, `storage[head..tail]`, then a second queue, `back`, of segments given after the own data; none is empty. `data` is the first of them, `segments` all of them in order, and `advance` pops and trims segments and moves `head` in that order. One count, `queued`, covers both queues, so that with nothing queued `advance` is one branch and moves `head`. Before own data is written while `back` holds segments, the own data is shared into a segment at the end of `front`, followed by `back`'s segments, and the own data starts empty after them: one atomic increment, only when own data follows a given segment.
- **Storage.** A heap block, one allocation holding the bytes and then an 8-byte header, an atomic count of its holders, with no weak count, and the size in 8-byte units, so the bytes keep the allocation's alignment and a block of a common size, such as a copied kilobyte, stays in the allocator's size class for it, or a pool slot, held jointly through the slot's count of readers. The buffer is one holder; every piece it shares and every loan is another. It reads and writes the storage through a pointer it keeps beside it, so that it never forms a reference to storage others share, and it initializes every byte before anyone reads it, keeping a high-water mark of what is initialized.
- **Spare room.** `spare` offers the read size, or the room reserved, limited by `limit` and the read limit, after the data. When the room after the data is short, the buffer moves its data to the front of what it may write and, if that is not enough, grows its storage while it is the only holder of a block, through the vector its allocation was made as, with every unit an element so that reallocating keeps them, as a vector grows, up to twice the read size unless room is reserved or retained, or moves its data to new storage of at least the read size while it is shared. A new buffer's first allocation is what `spare_up_to` asks for. A read limit of 0 offers no room, and `lend_up_to(0)` allocates nothing.
- **Pooled storage.** A buffer given a `HeapBufferPool` takes its storage from a free slot, without waiting, when the room it needs fits a slot, by acquiring a lease and freezing it, which makes the buffer the first holder counted in the slot's readers. When no slot is free, or the room is larger than a slot, it allocates a heap block instead. The slot returns to the pool once the buffer is cleared or dropped and nothing it shared or lent holds the slot; an emptied buffer keeps its slot.
- **Giving.** Data shorter than the threshold, the read size by default, is copied after the data, as a writer batches small pieces, unless segments were given after the own data, when it is written after them as own data is. Longer data is kept as a segment after the data, in `back` when there is own data or `back` is not empty, and in `front` otherwise, without sharing or touching the own data. A threshold of 0 keeps every piece, as a producer handing data on wants.
- **Taking.** `take_front(limit)` returns up to `limit` bytes from the front: a segment, split when longer, or the own data. The own data is shared when the piece is at least a floor of 512 bytes and at least half of the storage's capacity, and a segment that is part of a heap block or pool slot, another buffer's storage or a pool view converted from a `FrozenBuffer`, when it is at least half of that storage, so that a piece keeps alive at most about twice its own length; any other piece of either is copied into a heap block of its own length. The floor applies only to the own storage, where a copy of a small piece costs little and its storage is large; a small piece already copied into a block of its own is at least half of it, or, below 8 bytes, all of it but the block's rounding to 8 bytes, which counts as all of it, so it moves on through further buffers without another copy. Other given data, such as a vector or static bytes, is handed out as it is. Once own data is shared, the buffer writes after the taken range and moves to new storage only when it runs out of room while the taken data is still held. The floor and fraction are private constants, set by measurement, and tests reach both branches through crate-private hooks.
- **Contiguous data.** `data_mut` returns the own data in place, a single segment in place when nothing else holds its owner, and otherwise gathers every segment into new own storage, the one copy the buffer makes on its own initiative, for owners that need contiguous data.
- **Shrinking.** When its data empties, the buffer starts again at the front of its storage once nothing else holds it, checked with one atomic load when it had shared or lent some of it, so that the next write needs no reclaiming; and it returns storage grown past twice the read size, and past the room reserved or retained, to that size; a shared storage of that size is released rather than shrunk. `clear` also shrinks the segment queues' own memory back to a few segments.
- **Thread safety.** `StreamBuffer`, `SharedBytes` and `StreamBufferLoan` are `Send` and `Sync`: the storage's address travels in a private newtype whose `Send` and `Sync` rest on the holder beside it, shared ranges are read-only, and a loan's room is reached only through the loan.

### Lending to owned reads

`lend` returns a `StreamBufferLoan`, an `IoBufMut` over the spare room that is one more holder of the storage. Until it is restored the buffer treats its data's end as the end of its storage, so it writes nothing there; if it needs room meanwhile, or a second loan is asked for, it moves its data to new storage and leaves the loan's storage to the loan. `restore(loan, n)` adds the first `n` bytes in place when the buffer has not moved on, and copies them otherwise. A loan dropped without being restored, as a backend drops it when the kernel retires an abandoned read, releases its hold; once nothing else holds the storage, the buffer reclaims it. Each `lend` and each `restore` or drop costs one atomic increment or decrement.

### Relation to the pool's types

A pool's `BufferLease` is a slot its holder keeps and writes, and `FrozenBuffer` and `BufferSlice` are read-only views of a slot, typed by their storage; a `ReceiveBuffer` is one owned read's chunk. A stream buffer is different in kind: it keeps reading after the data it holds, and its storage may be a slot or the heap. Data it hands out is a `SharedBytes` whatever its storage, and a `FrozenBuffer` becomes one without an allocation. A `StreamBufferLoan` is returned to its buffer through `restore`, where a lease is a slot its holder keeps.

### Users

- **HTTP/1 bodies** read the transport straight into a buffer's spare room, or copy input the connection buffered with a head; `try_read` fills the spare room from buffered input without a future. The connection's head parser keeps its own vector and parses heads borrowed from it, since heads never escape it.
- **HTTP/1's writers** batch heads, small data and bodies read into the writer's buffer and send every segment in one vectored write. A chunk's size line and closing CRLF are slices of their own, placed by offset into the batch, so a batch of several reads goes out as one chunk, and no room is kept in front of the data.
- **Proxying** reads the incoming body into a buffer and writes the buffer to the outgoing body; on a cleartext connection neither the buffer nor the writer copies.
- **The body channel** takes each piece with `take_front`: given data moves, a large piece of the producer's own storage is shared, and a small one is copied, so the queue's memory stays near its byte limit; the reader's buffer batches small pieces or keeps large ones.
- **Content parsing** parses the buffer's data in place and keeps what the parser has not consumed, gathering only when data arrived in several segments.
- **The WebSocket decoder** keeps its input in a `StreamBuffer`, with a read size, reserved room for a message in one frame and retained room as its memory policy; a session reads its input body into it, `push` gives it a vector, and unmasking uses `data_mut`. A message is decoded with `decode_message()` and read borrowed with `message(&self)`; an owner that keeps it takes it with `take_front`. The decoder's wire module then depends on base-scheduler only, not on base-http.
- **An HTTP/2 framer** reads the connection into one buffer, parses frame headers in place and takes each DATA payload with `take_front` into the stream's body queue, so large payloads for many streams share one read without copies.
- **Completion-based reads and pools.** A reader that owns its operations lends the buffer's spare room and restores it. A buffer whose storage comes from a pool takes it with `with_pool`.

### Safety

The unsafe code is the storage holders' counts and allocation, the buffer's pointer into its storage, `SharedBytes`' cached address, the loan's room, and the pool's joint slot claim. Their invariants:

- Storage bytes are initialized before anyone reads them and never move while any holder exists; a block grows or shrinks in place only while the buffer is its only holder.
- Shared ranges end at or before the buffer's data, which only moves forward until the storage is unique again; lent room starts at the end of the data, which does not move while the loan is current.
- **Reclaiming.** The buffer writes a range it shared, or the room it lent, again only after an acquiring load of the holders' count shows it is the last holder; every other holder releases its hold with a releasing decrement, so their reads of the range happen before the buffer's writes. `debug_assert`s check uniqueness before every reclaim and the bounds of the room after every `make_room`.
- Sizes and offsets are computed with checked arithmetic; overflow panics rather than wrapping.
- A pool slot's readers count every holder of the slot, frozen views and the one stream buffer alike; the buffer is the only holder that writes, and only bytes no other holder reaches, and the slot returns to the pool when the last holder drops.
- Every holder is `Send` and `Sync`, and the address beside it is sent or shared only with it.

`src/stream_storage/tests.rs`, `src/stream_buffer/tests.rs`, `tests/stream_buffer.rs`, `tests/shared_bytes.rs` and `tests/retention.rs`, which counts what taken pieces keep alive, exercise sharing while writing, given data before and after own data, copying small pieces, growth too large for a block failing with the buffer whole, reclaiming, growing in place, gathering, pooled slots with mixed holders and exhaustion, lending, restoring in place and by copy, dropped loans, count overflow, adversarial sequences from review, a randomized model check against a plain vector, and moves across threads. They run under Miri with Stacked Borrows and Tree Borrows, the model check with many seeds, as does `heap_buffer_pool`'s own suite.

## Rationale

### Borrowed by default

Reference counting each read's data, as `BytesMut` splitting into `Bytes` does, costs an atomic increment and decrement on every read and every forwarded piece, and the bodies benchmark measured representation choices at 3–50% of the cost of 64-byte responses. Most data never leaves the buffer: parsers consume it, writers send it. Keeping a cursor over owned storage makes that case free, and sharing on demand gives the escaping case, a queued piece, a forwarded payload or a kept message, the same zero-copy result as an all-`Bytes` model. Mutable disjoint slices, as `BytesMut::split_to` returns, would add a second mutable owner of the same storage and the `unsafe` code to keep them apart, for no user in these crates: the buffer is the one writer, and what leaves it is read-only while shared.

### Copying small pieces

A shared piece keeps its whole storage alive, whether it was taken from the own data or from a segment of the buffer's storage shared to keep data in order. A producer that reads a transport asks for the read size each time, so after sharing even a small piece it must move to new storage, and each small queued piece then holds a 16 KiB block: sixteen 64-byte pieces in base-http's channel held 263,600 bytes for a 1,024-byte limit. Copying a piece below a floor and a fraction of the storage bounds what a kept piece holds to about twice its length, at the cost of a copy where copying is cheap, and leaves large pieces, which carry most bytes, shared.

### A queue of segments

Allowing any number of segments in order, before and after the own data, removes the old frame's single given segment and its rule that data added after it is gathered, a copy, and with it the writers' need to send before adding. Keeping given data after the own data without sharing it means a writer's head and a large body given after it go out in one vectored write with no atomic operation; sharing the own data costs one atomic increment, only when own data is written after a given segment, as a chunked body's last chunk after it is.

### A private counted block

An `Arc<Vec<u8>>` would make the storage two allocations, check uniqueness with two atomic loads, its strong and weak counts, and could not grow in place while shared views of it exist. A block holding only a strong count after its bytes is one allocation, is unique by one load, and is reallocated as the vector it was made from while unique, keeping its bytes as elements, so that a failed growth leaves it whole. It is private: users see `SharedBytes`.

### At the I/O layer

The buffer is not HTTP-specific: the WebSocket codec, an HTTP/2 framer and any stream protocol need the same storage, and a completion-based backend needs it to be owned. Placing it beside `IoBuf` lets its loan implement `IoBufMut` directly, lets `SharedBytes` implement `IoBuf`, lets it take pool slots, and leaves base-http's bodies with protocol meaning only. A separate small crate would add a published package and a version to coordinate without removing a dependency, since every user already depends on base-scheduler.

### Not `bytes`

`bytes::BytesMut` and `Bytes` give the same sharing, but splitting reference-counts every piece, `Bytes::from_owner` allocates for each `Arc` owner given, and their mutable views need storage that is not initialized, which `IoBufMut` excludes. The buffer here needs less: one writer, read-only escapes, initialized storage.

## Measurements

Measured on hana, an Intel Xeon E3-1240 v6, with base-http's [bodies benchmark](https://github.com/base-rs/base-http/blob/main/benchmarks/bodies/readme.md), whose readme records the method and the data: pinned to one CPU, with the host's other services stopped, five runs of each build alternating, medians. "Apart" means every run of one build was faster than every run of the other.

### The rule for taking pieces

Each rule was built into base-http's channel case, where a producer fills a buffer of the default 16 KiB read size a piece at a time and `BodyWriter` takes each piece with `take_front`, and compared with base-http's previous frame, which copied each piece into a new vector. The change in time to write a 64 MiB body, against the previous frame, † marking runs apart:

| Rule | 64 B | 1 KiB | 4 KiB | 8 KiB | 16 KiB |
| --- | --- | --- | --- | --- | --- |
| Always copy | +1.3% | +10.0% † | −14.7% † | −7.7% † | −13.6% † |
| Share at least all of the storage | +0.6% | +11.5% † | −14.7% † | −8.7% † | −17.9% † |
| Share at least half, 512 B floor | −0.3% | +11.1% † | −13.9% † | −8.9% † | −15.5% † |
| Share at least half, no floor | −0.3% | +10.8% † | −14.6% † | −11.2% † | −17.8% † |
| Share at least half, 4 KiB floor | −0.7% | +9.2% † | −14.6% † | −11.8% † | −17.8% † |
| Share at least a quarter, 512 B floor | −0.2% | +11.1% † | −18.1% † | −8.9% † | −15.3% † |
| Share at least an eighth, 512 B floor | −0.2% | +11.4% † | −17.8% † | −9.6% † | −15.5% † |
| Always share | +1.0% | −2.4% † | −12.5% † | −1.9% | −5.3% † |
| Pooled, always copy | +0.2% | +10.1% † | −10.4% | −3.1% | −5.2% † |
| Pooled, share at least all of the storage | +0.7% | +10.8% † | −9.2% † | −1.4% | −18.8% † |
| Pooled, share at least half, 512 B floor | +0.3% | +10.7% † | −9.3% † | −13.1% † | −18.7% † |
| Pooled, share at least a quarter, 512 B floor | −0.8% | +10.2% † | −20.8% † | −13.7% † | −19.0% † |
| Pooled, always share | +2.0% | −5.5% † | −19.7% † | −10.3% † | −18.3% † |

What the channel's queue keeps alive, counted by an allocator, when a producer that reads with `spare`, asking for the read size, writes until the queue is full, with the block header as built:

| Rule | 16 × 64 B, 1 KiB limit | 64 KiB of 1 KiB | 64 KiB of 4 KiB | 64 KiB of 8 KiB | 64 KiB of 16 KiB |
| --- | --- | --- | --- | --- | --- |
| Always copy | 1,936 B | 17,296 B | 66,448 B | 66,064 B | 65,872 B |
| Share at least all of the storage | 1,936 B | 17,296 B | 66,448 B | 66,064 B | 49,480 B |
| Share at least half, 512 B floor | 1,936 B | 17,296 B | 66,448 B | 115,208 B | 49,480 B |
| Share at least a quarter, 512 B floor | 1,936 B | 17,296 B | 246,664 B | 115,208 B | 49,480 B |
| Always share | 246,664 B | 246,664 B | 246,664 B | 115,208 B | 49,480 B |

- **Writes of 64 bytes** cost the same under every rule, within 2% with overlapping runs: copying them neither gains nor loses time here, and it removes their retention, 246,664 bytes kept alive for a 1 KiB limit when shared.
- **Writes of 4 KiB to 16 KiB** cost 8–18% less than the previous frame under every rule that shares large pieces, in these builds, made and measured together in one session to rank the rules against each other. The committed build, measured later beside other cases, gained less with heap storage, as [the comparison below](#against-the-previous-frame) records; these columns rank the rules, and that section gives the build's cost. Sharing at least a quarter of the storage gains about 4% more at 4 KiB, keeping 3.7 times the data alive; sharing at least all of it keeps no more than copying, but loses 12% at 8 KiB with pooled storage, where a copy is a heap allocation and sharing keeps the slot.
- **The floor**, from none to 4 KiB, made no difference in these cases, whose storage is 16 KiB; it bounds sharing only from small storage, where a copy costs little.
- **Writes of 1 KiB** cost 10% more than the previous frame under every rule that copies them, with the header first measured, 16 bytes: a 1 KiB copy with its header asked the allocator for 1,040 bytes, just past the 1,032 bytes that glibc's per-thread cache serves. With that cache raised to 4 KiB, through `GLIBC_TUNABLES`, the same build cost the same as the previous frame, −0.2% with overlapping runs, so the header is 8 bytes, a 32-bit count and a size in 8-byte units, which keeps a copied kilobyte within the cache.

The rule is to share a piece of at least 512 bytes and at least half of its storage, and copy any other: it keeps alive at most about twice a piece's length, and keeps the gains of sharing large pieces with heap and pooled storage.

### The block's layout

With the header before the bytes, the bytes start 8 or 16 bytes into the allocation; with it after them, they start where the allocation does, aligned as a vector's bytes are. Against base-http's previous frame, five runs of each: forwarding a `Content-Length` body measured +2.2% with an 8-byte header before the bytes, +3.6% with runs apart with a 16-byte one, and −2.4% with the header after them; writes of 8 KiB through the channel +4.9%, −8.9% and −3.3%, and of 1 KiB −0.3%, +11.9% and −2.6%. Responses cost the same under every layout. The header is after the bytes.

### Against the previous frame

The committed build against base-http's previous frame, at base-http `0d1ec075`, as the bodies benchmark's [results](https://github.com/base-rs/base-http/blob/main/benchmarks/bodies/readme.md#results-the-final-review-round-hana-2026-12-14) and the [proxy measurement](https://github.com/base-rs/base-http/blob/main/benchmarks/client/proxy-stream-buffers-final-20261214.md) record, in a session noisier than earlier ones:

- **Data that stays in the buffer:** reading request bodies, small requests and forwarding cost the same, every case's runs overlapping.
- **Given data after other data:** responses of 64 KiB given to base-http's writer after their head, cached or static, cost +1.3% to +9.2%, with overlapping runs, and the same cycles per response within ±5%: the head stays the buffer's own data and the given segment follows it, without an atomic operation, where sharing the head into a segment of its own had cost 8–11% with runs apart.
- **Small responses:** 1 KiB responses cost +0.7% to +4.6%, with overlapping runs. Writing a head checks for room and for given segments in one branch per field, and the instruction-cache misses per response, twice the previous frame's before, are now the same; static responses take the same cycles, built ones about 4% more for the same instructions.
- **Data that escapes:** writes through base-http's channel cost the same with heap storage, with overlapping runs, and 8 KiB and 16 KiB writes 13.5% less with pooled storage, with runs apart.
- **Open: built 64 KiB responses.** Five runs measured +5.9% with overlapping runs, ten that followed +13.3% with runs apart, and five more, run in the same way beside the build before this step, +1.7% against that build's +2.9%, with overlapping runs. Each response allocates and frees a 64 KiB vector, as with the previous frame, so the allocator's state after earlier cases may move it; the cause is not isolated.
- **Open: chunked uploads through the proxy.** The proxy's CPU per 1 MiB chunked upload is +2.5% with heap storage and +1.3% pooled at concurrency 32, with runs apart, and +4.4% and +2.6% at concurrency 1, with overlapping runs; it comes from reading chunked input into a stream buffer or writing it, and is not isolated. Every other proxy case is within −3.9% to +2.6%, with overlapping runs, or less than the previous frame.

These cover base-http's bodies; the uses this model is also for, the WebSocket decoder, an HTTP/2 framer and completion-based reads, are not built yet and not measured.

## Decisions

### Placement

Decided by the user on 2026-12-13: the buffer lives in base-scheduler's root crate, beside `IoBuf`, rather than in a separate crate that base-scheduler re-exports, or in base-http.

### Model

Decided by the user on 2026-12-13: the buffer is a cursor that shares its storage on demand, which keeps reads free of atomics and lets escapes avoid copies, rather than every read being a reference-counted slice, or keeping a frame's own storage with one given segment.

### Names

Decided by the user on 2026-12-13: `StreamBuffer`, `SharedBytes` and `StreamBufferLoan`, rather than `Buffer`, `Shared` and `Lent`, which named too little; the documentation says that a `StreamBuffer` serves any sequential byte source, and relates the three to `FrozenBuffer`, `BufferSlice`, `BufferLease` and `ReceiveBuffer`.

### Owned reads

Decided by the user on 2026-12-13: the buffer lends its spare room to owned reads now, with `lend` and `restore`, rather than waiting for a reader that uses them.

### Pooled storage

Decided by the user on 2026-12-13: a buffer can take its storage from a pool now, through a joint claim on the slot, covered under Miri, rather than later. The interface is decided below.

### Copying small pieces

Decided by the user on 2026-12-13: `take_front` copies a small piece of stream buffer storage rather than sharing it, by a rule relative to the storage, a fraction of its capacity, with an absolute floor. The rule is private, with no public option, tested through crate-private hooks, and its numbers set by measurement; `with_threshold`, which governs giving, stays separate. It supersedes the proposed decision to always share.

### A counted block, and conversions from the pool

Decided by the user on 2026-12-13: the heap storage is a private block holding only a strong count, one allocation whose uniqueness is one atomic load and which is reallocated in place while unique, and pool slots play the same role; `SharedBytes` converts from `FrozenBuffer` and `BufferSlice<FrozenBuffer>`. Holding a `Vec` without an `Arc` was considered and declined: it would need a holder kind of its own to keep `as_mut_slice` and `into_vec` copy-free, for one small allocation per converted vector.

### The pooled interface

Decided by the user on 2026-12-13: a buffer takes a pool as `with_pool(HeapBufferPool)`, falling back to the heap without waiting when no slot is free or the room needed is larger than a slot, as built. It adds a method and changes no trait, so the base-scheduler release containing these buffers is a patch release, 0.6.8.

The longer-term plan: buffers the kernel chooses, as io_uring's multishot receive with a provided buffer ring does ([`crates/iouring/src/io_uring_selector/multishot/pool.rs`](../crates/iouring/src/io_uring_selector/multishot/pool.rs)), arrive in a stream buffer as `SharedBytes` segments through `give`, without a copy. A separate abstraction for sources of blocks is added when a second storage kind exists, such as io_uring registered memory for fixed reads, and `with_pool` then accepts any such source. It is not an extension of the `BufferPool` trait, whose contract, whole receive chunks with waiting on exhaustion, differs from a source that hands out blocks synchronously and claims them jointly with the buffer.

### Given data after own data

Decided by the user on 2026-12-13, after measuring responses given to base-http's writer after their head 8–11% slower than the previous frame: a buffer holds given segments after its own data as well as before it, and shares its own data into a segment only when own data must be written after such a segment, applying the copy-or-share rule wherever stream buffer storage is taken out; and an emptied buffer whose storage was shared resets to its start once the storage is unique again, rather than sliding its head through the storage until it reclaims it.

## Scope

`StreamBuffer`, `SharedBytes` and `StreamBufferLoan` in base-scheduler's root crate, their storage, the pool's joint slot claim, their tests, and this note. Protocol crates' use of them, base-http's bodies and writers, is in base-http's [body frames](https://github.com/base-rs/base-http/blob/main/design/body-frames.md) design.

## Validation

- Run `cargo test` and, under Miri with Stacked Borrows and with `MIRIFLAGS=-Zmiri-tree-borrows`, each in its own target directory, `cargo miri test --lib -- stream_ heap_buffer_pool frozen_buffer` and `cargo miri test --test stream_buffer --test shared_bytes --test retention`, the model check with many values of `MIRI_SEED`, which reaches the program only with `-Zmiri-env-forward=MIRI_SEED` in `MIRIFLAGS`. CI runs seeds 1 to 3 under each model, the two models as parallel jobs; sixteen or more seeds are a local check before changing the storage or the buffer. Coverage stays at 100% of regions.
- Inspect that every `unsafe` block states the invariant it relies on, and that no file outside those listed reaches a buffer's storage.
- Measure base-http's bodies benchmark and the client benchmark's proxy role against base-http's previous frame, on hana, with the method its readme records.
