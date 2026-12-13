// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{
    HeapBufferPool, SharedBytes, StreamBufferLoan,
    stream_storage::{Block, BytePointer, HEADER, Holder, SlotClaim},
};
use std::{collections::VecDeque, fmt};

// Own data taken with `take_front` is shared only when the piece is at least
// this long and at least this fraction, as a divisor, of its storage, so that
// a shared piece keeps alive at most about twice its own length; shorter
// pieces are copied. Set by measurement; see design/buffers.md.
const SHARE_FLOOR: usize = 512;
const SHARE_DIVISOR: usize = 2;

// Each segment queue keeps room for this many segments when cleared.
const QUEUE_KEPT: usize = 8;

/// A reusable buffer for the data of a sequential byte source, which its
/// owner keeps across reads and writes: [`SharedBytes`] segments and the data
/// in its own storage, in the order they were added.
///
/// Any sequential source or sink of bytes can use it: a socket stream
/// reader's `read_into`, a pipe or file read, a TLS session, or a protocol
/// body; it is not tied to any reader type.
///
/// Producers add to the back: they read into [`spare`](Self::spare) and record
/// what they read with [`filled`](Self::filled), copy with
/// [`extend`](Self::extend), or give data they hold with
/// [`give`](Self::give), which copies data shorter than the buffer's threshold
/// into its own storage, as a writer batches, and keeps longer data as a
/// segment without a copy, after the data, own or given, already there.
/// Consumers take from the front, a segment at a time, with
/// [`data`](Self::data) and [`advance`](Self::advance), send every segment at
/// once from [`segments`](Self::segments), or keep data beyond the buffer's
/// next use with [`take_front`](Self::take_front), which shares stream buffer
/// storage or copies it, at the buffer's choice, so that a small piece kept
/// long does not keep much more storage alive.
///
/// The own storage is a heap allocation, or a slot of a [`HeapBufferPool`]
/// given with [`with_pool`](Self::with_pool). It is read into
/// [`READ_SIZE`](Self::READ_SIZE) bytes at a time unless its owner sets
/// another size, and reused in place while nothing else holds it; once data it
/// holds is shared, the buffer writes only after that data, and moves to new
/// storage when it needs room it cannot reuse, leaving the shared data with
/// its holders. Its spare room can also be [lent](Self::lend) to an owned
/// read, as completion-based I/O requires, and [restored](Self::restore)
/// once the read completes.
///
/// A pool's [`FrozenBuffer`](crate::FrozenBuffer) and
/// [`BufferSlice`](crate::BufferSlice) are views typed by their storage;
/// data a stream buffer hands out is a `SharedBytes` whatever its storage,
/// and a `FrozenBuffer` converts into one without an allocation. A
/// [`ReceiveBuffer`](crate::ReceiveBuffer) is one owned read's chunk; a
/// stream buffer keeps reading after the data it holds.
///
/// ```rust
/// use base_scheduler::{SharedBytes, StreamBuffer};
///
/// let mut buffer = StreamBuffer::new();
/// let spare = buffer.spare();
/// spare[..5].copy_from_slice(b"hello");
/// buffer.filled(5);
/// buffer.give(SharedBytes::from_static(&[b'!'; 32 * 1024]));
/// assert_eq!(buffer.len(), 5 + 32 * 1024);
/// assert_eq!(buffer.data(), b"hello");
/// buffer.advance(5);
/// assert_eq!(buffer.data().len(), 32 * 1024);
/// buffer.advance(32 * 1024);
/// assert!(buffer.is_empty());
/// ```
pub struct StreamBuffer {
    // Segments before the own storage's data, in order; none is empty.
    front: VecDeque<SharedBytes>,
    // Segments after the own storage's data, in order; none is empty. Own
    // data is never written while there are any: the own data and these move
    // to `front` first, so the data stays in order.
    back: VecDeque<SharedBytes>,
    // The length of both queues' data, 0 when the own data is all there is.
    queued: usize,
    // The own storage. Others hold it only while `shared_end > 0`, for the
    // ranges shared, or while `lent` is set, for the one loan.
    storage: Option<Holder>,
    // The storage's first byte, through which the buffer reads and writes it,
    // without a reference to the storage as a whole.
    base: BytePointer,
    capacity: usize,
    // The storage before this offset is initialized.
    initialized: usize,
    // The end of the room the buffer may write: the storage's length, or the
    // start of room lent to an owned read.
    end: usize,
    // The own data is `storage[head..tail]`.
    head: usize,
    tail: usize,
    // The storage before this offset may be shared, so the buffer writes it
    // again only once nothing else holds the storage.
    shared_end: usize,
    // Where room lent to an owned read starts, until it is restored.
    lent: Option<usize>,
    // What `filled` may still record of the last spare room offered.
    offered: usize,
    pool: Option<HeapBufferPool>,
    read_size: usize,
    // What one read may add, which a flow-controlled owner sets per read.
    read_limit: usize,
    reserved: usize,
    // What the storage keeps when it shrinks, beyond the read size.
    retained: usize,
    threshold: usize,
}

impl Default for StreamBuffer {
    fn default() -> Self {
        Self::new()
    }
}

impl From<Vec<u8>> for StreamBuffer {
    /// A buffer holding `data` without a copy, as a producer gives it, with a
    /// threshold of 0, so that it keeps whatever else it is given too.
    fn from(data: Vec<u8>) -> Self {
        Self::from(SharedBytes::from(data))
    }
}

impl From<SharedBytes> for StreamBuffer {
    /// A buffer holding `data` without a copy, as a producer gives it, with a
    /// threshold of 0, so that it keeps whatever else it is given too.
    fn from(data: SharedBytes) -> Self {
        let mut buffer = Self::new().with_threshold(0);
        buffer.give(data);
        buffer
    }
}

impl StreamBuffer {
    /// The default read size, which is also the default threshold for keeping
    /// given data without a copy.
    pub const READ_SIZE: usize = 16 * 1024;

    /// A buffer reading 16 KiB at a time. It allocates at its first use.
    #[inline]
    pub const fn new() -> Self {
        Self::with_read_size(Self::READ_SIZE)
    }

    /// A buffer reading `read_size` bytes at a time and keeping given data of
    /// `read_size` bytes or more without a copy.
    ///
    /// # Panics
    ///
    /// When `read_size` is 0.
    #[inline]
    pub const fn with_read_size(read_size: usize) -> Self {
        assert!(read_size > 0, "a buffer's read size must be positive");
        Self {
            front: VecDeque::new(),
            back: VecDeque::new(),
            queued: 0,
            storage: None,
            base: BytePointer::DANGLING,
            capacity: 0,
            initialized: 0,
            end: 0,
            head: 0,
            tail: 0,
            shared_end: 0,
            lent: None,
            offered: 0,
            pool: None,
            read_size,
            read_limit: usize::MAX,
            reserved: 0,
            retained: 0,
            threshold: read_size,
        }
    }

    /// Keep given data of at least `threshold` bytes without a copy; 0 for
    /// buffers that hand data on, such as a producer's.
    #[inline]
    pub const fn with_threshold(mut self, threshold: usize) -> Self {
        self.threshold = threshold;
        self
    }

    /// Take storage from `pool` when the room needed fits one of its slots
    /// and a slot is free, without waiting; otherwise, and for room larger
    /// than a slot, allocate from the heap. The buffer returns its slot to
    /// the pool when [cleared](Self::clear) or dropped, once nothing it
    /// shared or lent holds the slot.
    pub fn with_pool(mut self, pool: HeapBufferPool) -> Self {
        self.pool = Some(pool);
        self
    }

    // The own data.
    #[inline]
    fn own(&self) -> &[u8] {
        // SAFETY: `head..tail` is initialized storage within `end`, which no
        // segment shares, since sharing moves `head` past what it shares, and
        // which no lent room covers, since lent room starts at `tail`.
        unsafe {
            std::slice::from_raw_parts(self.base.add(self.head).as_ptr(), self.tail - self.head)
        }
    }

    #[inline]
    fn own_mut(&mut self) -> &mut [u8] {
        // SAFETY: as for `own`, borrowed exclusively through the buffer.
        unsafe {
            std::slice::from_raw_parts_mut(self.base.add(self.head).as_ptr(), self.tail - self.head)
        }
    }

    /// Writable space after the data, of the read size, compacting or growing
    /// the own storage when the room after the data is short; empty when the
    /// read limit is 0.
    #[inline]
    pub fn spare(&mut self) -> &mut [u8] {
        self.spare_up_to(usize::MAX)
    }

    /// As [`spare`](Self::spare), for a producer that needs at most `limit`
    /// bytes, so that a new buffer allocates no more than that; at least 1
    /// byte, so a read always has room to progress, unless the read limit is
    /// 0.
    #[inline]
    pub fn spare_up_to(&mut self, limit: usize) -> &mut [u8] {
        let size = self.read_size(limit);
        // One branch while writing a head or reading: room after the data,
        // and no segment given after it.
        if self.end - self.tail < size || !self.back.is_empty() {
            self.prepare(size);
        }
        debug_assert!(self.end - self.tail >= size);
        self.initialize(self.tail + size);
        self.offered = size;
        // SAFETY: there are `size` initialized bytes of room after the data,
        // which nothing shares or borrows.
        unsafe { std::slice::from_raw_parts_mut(self.base.add(self.tail).as_ptr(), size) }
    }

    // What one read offers, for a producer needing at most `limit` bytes.
    #[inline]
    fn read_size(&self, limit: usize) -> usize {
        self.read_size
            .max(self.reserved)
            .min(limit.max(1))
            .min(self.read_limit)
    }

    // Before writing `size` bytes of own data: settle, unless nothing is
    // written, and find room for them.
    #[cold]
    fn prepare(&mut self, size: usize) {
        if size != 0 {
            self.settle();
        }
        if self.end - self.tail < size {
            self.make_room(size);
        }
    }

    // Before own data is written: segments kept after the own data move to
    // the front, with the own data before them shared into a segment of its
    // own, so that what is written follows them.
    #[inline(always)]
    fn settle(&mut self) {
        if !self.back.is_empty() {
            self.settle_back();
        }
    }

    #[cold]
    fn settle_back(&mut self) {
        if self.tail > self.head {
            let own = self.share(self.tail - self.head);
            self.front.push_back(own);
        }
        self.front.append(&mut self.back);
    }

    // Initialize the room before `until`, which is within the room the buffer
    // may write; the bytes before `initialized` already are.
    #[inline]
    fn initialize(&mut self, until: usize) {
        if until > self.initialized {
            // SAFETY: `initialized..until` lies after the data, within `end`.
            unsafe {
                std::ptr::write_bytes(
                    self.base.add(self.initialized).as_ptr(),
                    0,
                    until - self.initialized,
                );
            }
            self.initialized = until;
        }
    }

    /// Record that `n` bytes were written at the start of the room the last
    /// [`spare`](Self::spare) offered.
    ///
    /// # Panics
    ///
    /// When `n` is more than what remains of that room, or the buffer changed
    /// since it was offered.
    #[inline]
    pub fn filled(&mut self, n: usize) {
        assert!(n <= self.offered, "filled past the spare room");
        self.offered -= n;
        self.tail += n;
    }

    // Whether the buffer may write anywhere in its storage: nothing else
    // holds it, so shared ranges and lent room are no longer read or written.
    #[inline]
    fn reclaim(&mut self) -> bool {
        // Others hold the storage only for shared ranges or the one loan.
        if self.shared_end == 0 && self.lent.is_none() {
            debug_assert!(self.storage.as_ref().is_none_or(Holder::is_unique));
            return true;
        }
        if let Some(storage) = &self.storage
            && storage.is_unique()
        {
            self.shared_end = 0;
            self.lent = None;
            self.end = self.capacity;
            return true;
        }
        false
    }

    // Room for `room` bytes after the own data: moving the data to the front
    // of what the buffer may write, growing a unique heap block in place, or
    // else moving the data to new storage.
    #[cold]
    fn make_room(&mut self, room: usize) {
        self.offered = 0;
        let reclaimed = self.reclaim();
        if !reclaimed && self.lent.is_some() {
            // Room lent and not restored stays with its reader.
            self.replace(room);
            return;
        }
        let floor = if reclaimed { 0 } else { self.shared_end };
        if self.head > floor {
            let length = self.tail - self.head;
            // SAFETY: both ranges are within the storage the buffer may write,
            // from `floor`, and `copy` allows them to overlap.
            unsafe {
                std::ptr::copy(
                    self.base.add(self.head).as_ptr(),
                    self.base.add(floor).as_ptr(),
                    length,
                );
            }
            self.head = floor;
            self.tail = floor + length;
        }
        if self.end - self.tail >= room {
            return;
        }
        let needed = self.tail.checked_add(room).expect("buffer size overflow");
        if floor == 0
            && let Some(Holder::Block(block)) = &mut self.storage
        {
            // Grown as a vector grows, so that data added in small pieces
            // grows the storage in few steps; no further than `shrink` keeps,
            // so that emptying the buffer does not shrink what the next read
            // grows again.
            let kept = self
                .read_size
                .saturating_mul(2)
                .max(self.reserved.max(self.retained));
            block.resize(needed.max(self.capacity.saturating_mul(2).min(kept)));
            self.base = block.bytes();
            self.capacity = block.capacity();
            self.end = self.capacity;
        } else if self.storage.is_none() {
            // A new buffer's first storage is what was asked for.
            self.relocate(needed);
        } else {
            self.replace(room);
        }
    }

    // Move the own data to new storage with at least `room` bytes after it,
    // and at least the read size, leaving the old storage to whoever shares
    // or borrows it.
    fn replace(&mut self, room: usize) {
        let size = (self.tail - self.head)
            .checked_add(room)
            .expect("buffer size overflow")
            .max(self.read_size.max(self.reserved));
        self.relocate(size);
    }

    // New storage of at least `size` bytes: a free pool slot when one fits,
    // or a heap block; its initialized length.
    fn allocate(&self, size: usize) -> (Holder, usize) {
        if let Some(pool) = &self.pool
            && size <= pool.buffer_size()
            && let Some(lease) = pool.try_acquire()
        {
            // Freezing makes the buffer the slot's first counted holder.
            let (slab, index, _) = lease.freeze().into_claim();
            let slot = SlotClaim::new(slab, index);
            let capacity = slot.capacity();
            return (Holder::Slot(slot), capacity);
        }
        (Holder::Block(Block::allocate(size)), 0)
    }

    // Move the own data to new storage of at least `size` bytes.
    fn relocate(&mut self, size: usize) {
        let length = self.tail - self.head;
        let (storage, initialized) = self.allocate(size);
        // SAFETY: the new storage holds at least `size >= length` bytes,
        // nothing else reaches it, and the old data stays valid until the old
        // storage is dropped below.
        unsafe {
            std::ptr::copy_nonoverlapping(
                self.base.add(self.head).as_ptr(),
                storage.bytes().0.as_ptr(),
                length,
            );
        }
        self.adopt(storage, initialized.max(length), length);
    }

    // Use `storage` as the own storage, holding `length` bytes of data, with
    // `initialized` bytes initialized.
    fn adopt(&mut self, storage: Holder, initialized: usize, length: usize) {
        self.base = storage.bytes();
        self.capacity = storage.capacity();
        self.storage = Some(storage);
        self.initialized = initialized;
        self.end = self.capacity;
        self.head = 0;
        self.tail = length;
        self.shared_end = 0;
        self.lent = None;
        self.offered = 0;
    }

    // Let the storage go, holding no data.
    fn release_storage(&mut self) {
        self.storage = None;
        self.base = BytePointer::DANGLING;
        self.capacity = 0;
        self.initialized = 0;
        self.end = 0;
        self.head = 0;
        self.tail = 0;
        self.shared_end = 0;
        self.lent = None;
        self.offered = 0;
    }

    // The own data is now empty: start again at the front of the storage
    // when nothing shares or borrows it, and return a storage grown past
    // twice the read size, and past the room reserved or retained, to them;
    // the slack keeps a batch that overflows a little from reallocating at
    // every message.
    #[inline]
    fn emptied(&mut self) {
        self.offered = 0;
        // Storage shared or lent is reused from its start once nothing else
        // holds it, one atomic load, so that the head does not slide through
        // the storage and the next write needs no reclaiming.
        if self.reclaim() {
            self.head = 0;
            self.tail = 0;
        }
        if self.end
            > self
                .read_size
                .saturating_mul(2)
                .max(self.reserved.max(self.retained))
        {
            self.shrink();
        }
    }

    #[cold]
    fn shrink(&mut self) {
        if !self.reclaim() {
            // Others hold the storage; it goes once they let it go.
            self.release_storage();
            return;
        }
        self.head = 0;
        self.tail = 0;
        if let Some(Holder::Block(block)) = &mut self.storage {
            let keep = self.read_size.max(self.reserved.max(self.retained));
            block.resize(keep);
            self.base = block.bytes();
            self.capacity = block.capacity();
            self.end = self.capacity;
            self.initialized = self.initialized.min(self.capacity);
        }
    }

    /// Copy `bytes` after the data.
    #[inline]
    pub fn extend(&mut self, bytes: &[u8]) {
        let length = bytes.len();
        if self.end - self.tail < length || !self.back.is_empty() {
            if length == 0 {
                return;
            }
            self.prepare(length);
        }
        self.write(bytes);
    }

    // Copy `bytes` into the room after the data, which holds them.
    #[inline(always)]
    fn write(&mut self, bytes: &[u8]) {
        debug_assert!(self.end - self.tail >= bytes.len());
        // SAFETY: there is room for the bytes after the data, which nothing
        // shares or borrows, and `bytes` cannot be in that room while the
        // buffer is borrowed exclusively.
        unsafe {
            std::ptr::copy_nonoverlapping(
                bytes.as_ptr(),
                self.base.add(self.tail).as_ptr(),
                bytes.len(),
            );
        }
        self.tail += bytes.len();
        self.initialized = self.initialized.max(self.tail);
        self.offered = 0;
    }

    // Copy small data after the data when it has room, the batching case,
    // reporting whether it did.
    #[inline(always)]
    fn batch(&mut self, bytes: &[u8]) -> bool {
        if bytes.len() < self.threshold
            && self.back.is_empty()
            && self.end - self.tail >= bytes.len()
        {
            self.write(bytes);
            return true;
        }
        false
    }

    /// Add data the producer holds: kept as a segment without a copy, after
    /// the data, when it is at least the threshold, and copied into the own
    /// storage otherwise. Own data written after a kept segment follows it:
    /// the own data before the segment is then shared into a segment of its
    /// own, without a copy, so the data stays in order.
    #[inline]
    pub fn give(&mut self, data: impl Into<SharedBytes>) {
        let data = data.into();
        if !self.batch(&data) {
            self.keep(data);
        }
    }

    /// As [`give`](Self::give), cloning the handle only when the buffer keeps
    /// it, so that small data is copied without touching the handle.
    #[inline]
    pub fn give_ref(&mut self, data: &SharedBytes) {
        if !self.batch(data) {
            self.keep(data.clone());
        }
    }

    fn keep(&mut self, data: SharedBytes) {
        let length = data.len();
        if length == 0 {
            return;
        }
        if length < self.threshold {
            self.extend(&data);
            return;
        }
        self.queued += length;
        // Room offered before is no longer after the data.
        self.offered = 0;
        if self.tail > self.head || !self.back.is_empty() {
            self.back.push_back(data);
        } else {
            self.front.push_back(data);
        }
    }

    // The first `n` bytes of the own data, shared without a copy, counted as
    // queued, since it leaves the own data for a segment.
    fn share(&mut self, n: usize) -> SharedBytes {
        self.queued += n;
        let holder = self.storage.as_ref().expect("storage holding data").share();
        // SAFETY: `head` is within the storage.
        let address = unsafe { self.base.add(self.head) };
        self.head += n;
        self.shared_end = self.head;
        self.offered = 0;
        SharedBytes::from_holder(holder, address, n)
    }

    // The first `n` bytes of the own data, copied into a block of their own.
    fn copy_front(&mut self, n: usize) -> SharedBytes {
        let block = Block::allocate(n);
        let address = block.bytes().0;
        // SAFETY: the new block holds `n` bytes, which the own data has.
        unsafe {
            std::ptr::copy_nonoverlapping(self.base.add(self.head).as_ptr(), address.as_ptr(), n);
        }
        self.head += n;
        self.queued += n;
        SharedBytes::from_holder(Holder::Block(block), address, n)
    }

    // Whether a piece of `n` bytes of the own storage, of `capacity` bytes,
    // is handed out shared, keeping at most about twice its length alive,
    // rather than copied: the floor keeps small pieces from small storage
    // copies, which cost little.
    #[inline]
    fn shares(n: usize, capacity: usize) -> bool {
        n >= SHARE_FLOOR && Self::bounded(n, capacity)
    }

    // Whether a piece of `n` bytes keeps at most about twice its length of
    // storage of `capacity` bytes alive. A block's capacity is rounded up to
    // a multiple of its header's 8 bytes, so a piece of up to 7 bytes copied into a block
    // of its own is not half of it; a piece that is all of its storage but
    // that rounding counts as all of it, so that it moves on without a copy.
    #[inline]
    fn bounded(n: usize, capacity: usize) -> bool {
        n.saturating_mul(SHARE_DIVISOR) >= capacity || capacity - n < HEADER
    }

    // A piece taken from a queue: as it is, unless it is a small part of
    // stream buffer storage, which is copied into a block of its own. No
    // floor applies, so a small piece already copied into a block its size
    // moves on without another copy.
    fn hand_out(piece: SharedBytes) -> SharedBytes {
        match piece.holder_capacity() {
            Some(capacity) if !Self::bounded(piece.len(), capacity) => {
                let block = Block::allocate(piece.len());
                let address = block.bytes().0;
                // SAFETY: the new block holds the piece's bytes.
                unsafe {
                    std::ptr::copy_nonoverlapping(piece.as_ptr(), address.as_ptr(), piece.len());
                }
                SharedBytes::from_holder(Holder::Block(block), address, piece.len())
            }
            _ => piece,
        }
    }

    // Take up to `limit` bytes from the front of `queue`.
    fn take_segment(queue: &mut VecDeque<SharedBytes>, limit: usize) -> Option<SharedBytes> {
        let front = queue.front_mut()?;
        let taken = if front.len() <= limit {
            queue.pop_front().expect("a front segment")
        } else {
            front.split_to(limit)
        };
        Some(taken)
    }

    /// Take up to `limit` bytes from the front of the data: a segment, split
    /// when it is longer, or data from the own storage, so that a piece kept
    /// alive keeps at most about twice its length of storage. The own data is
    /// shared when the piece is at least 512 bytes and half of the storage,
    /// and copied otherwise; a segment that is part of a heap block or pool
    /// slot, another buffer's storage or a pool view converted from a
    /// `FrozenBuffer`, is shared when it is at least half of that storage,
    /// and copied otherwise; any other given data is handed out without a
    /// copy. `None` when the buffer is
    /// empty or `limit` is 0. A writable body that queues data takes it this
    /// way.
    pub fn take_front(&mut self, limit: usize) -> Option<SharedBytes> {
        if limit == 0 {
            return None;
        }
        if let Some(taken) = Self::take_segment(&mut self.front, limit) {
            self.queued -= taken.len();
            return Some(Self::hand_out(taken));
        }
        if self.tail > self.head {
            let n = (self.tail - self.head).min(limit);
            let taken = if Self::shares(n, self.capacity) {
                self.share(n)
            } else {
                self.copy_front(n)
            };
            self.queued -= n;
            if self.head == self.tail {
                self.emptied();
            }
            return Some(taken);
        }
        let taken = Self::take_segment(&mut self.back, limit)?;
        self.queued -= taken.len();
        Some(Self::hand_out(taken))
    }

    /// Keep room for at least `room` bytes after the data, past the read
    /// size, until [`clear`](Self::clear), for an owner that needs data
    /// contiguous.
    #[inline]
    pub fn reserve(&mut self, room: usize) {
        self.reserved = room;
        if self.end - self.tail < room {
            self.make_room(room);
        }
    }

    /// Set the read size, which [`spare`](Self::spare) offers and the own
    /// storage returns to.
    ///
    /// # Panics
    ///
    /// When `read_size` is 0.
    #[inline]
    pub fn set_read_size(&mut self, read_size: usize) {
        assert!(read_size > 0, "a buffer's read size must be positive");
        self.read_size = read_size;
    }

    /// Limit what [`spare`](Self::spare) offers, as a flow-controlled writer
    /// limits a read to its credit, without changing the read size; 0 means
    /// not to read. Given data is not limited, so such a writer sends at most
    /// its credit and keeps the rest. The limit stays, through
    /// [`clear`](Self::clear), until its owner sets it again, to `usize::MAX`
    /// for none.
    #[inline]
    pub fn set_read_limit(&mut self, limit: usize) {
        self.read_limit = limit;
    }

    /// The current read limit, `usize::MAX` when there is none.
    #[inline]
    pub fn read_limit(&self) -> usize {
        self.read_limit
    }

    /// Keep up to `room` bytes of the own storage when it shrinks, so that an
    /// owner such as a WebSocket decoder reuses what it grew.
    #[inline]
    pub fn retain(&mut self, room: usize) {
        self.retained = room;
    }

    /// The length of the own storage, which the buffer keeps between uses.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// The length of all the data.
    #[inline]
    pub fn len(&self) -> usize {
        self.queued + self.tail - self.head
    }

    /// Whether the buffer holds no data.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The front segment of the data: the first segment, given or shared, or
    /// the own storage's data, whichever comes first.
    #[inline]
    pub fn data(&self) -> &[u8] {
        // Nothing queued, as while reading or writing a head: the own data.
        if self.queued == 0 {
            return self.own();
        }
        match self.front.front() {
            Some(front) => front,
            None if self.tail > self.head || self.back.is_empty() => self.own(),
            None => &self.back[0],
        }
    }

    /// All the data, contiguous and mutable: gathered into new own storage
    /// first when it is in several segments, or shared with others. A single
    /// segment that is the only holder of its bytes, such as a vector given
    /// to the buffer, is changed in place.
    pub fn data_mut(&mut self) -> &mut [u8] {
        if self.queued != 0 {
            if self.tail == self.head && self.front.len() + self.back.len() == 1 {
                let in_front = !self.front.is_empty();
                if Self::only(self, in_front).as_mut_slice().is_some() {
                    return Self::only(self, in_front)
                        .as_mut_slice()
                        .expect("an unshared segment");
                }
            }
            self.gather();
        }
        self.own_mut()
    }

    // The one segment, in the front queue or the back one.
    fn only(&mut self, in_front: bool) -> &mut SharedBytes {
        match in_front {
            true => &mut self.front[0],
            false => &mut self.back[0],
        }
    }

    // Move all the data into new own storage, in order.
    fn gather(&mut self) {
        let length = self.len();
        let block = Block::allocate(length);
        let address = block.bytes();
        let mut offset = 0;
        for segment in self.segments() {
            // SAFETY: the new block holds every segment's bytes, in order.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    segment.as_ptr(),
                    address.add(offset).as_ptr(),
                    segment.len(),
                );
            }
            offset += segment.len();
        }
        self.front.clear();
        self.back.clear();
        self.queued = 0;
        self.adopt(Holder::Block(block), length, length);
    }

    /// All the data, in order, a segment at a time; none is empty. A writer
    /// sends them in one vectored write, then advances past what was
    /// accepted.
    #[inline]
    pub fn segments(&self) -> impl Iterator<Item = &[u8]> {
        let own = (self.tail > self.head).then(|| self.own());
        self.front
            .iter()
            .map(SharedBytes::as_slice)
            .chain(own)
            .chain(self.back.iter().map(SharedBytes::as_slice))
    }

    /// Drop `n` bytes from the front, as a writer does with what it sent.
    ///
    /// # Panics
    ///
    /// When `n` is more than the data.
    #[inline]
    pub fn advance(&mut self, n: usize) {
        if self.queued == 0 {
            assert!(n <= self.tail - self.head, "advancing past the data");
            self.head += n;
            if self.head == self.tail {
                self.emptied();
            }
            return;
        }
        self.advance_segments(n);
    }

    fn advance_segments(&mut self, n: usize) {
        assert!(n <= self.len(), "advancing past the data");
        let mut n = self.advance_queue(Queue::Front, n);
        if n > 0 && self.tail > self.head {
            let own = n.min(self.tail - self.head);
            self.head += own;
            n -= own;
            if self.head == self.tail {
                self.emptied();
            }
        }
        self.advance_queue(Queue::Back, n);
    }

    // Drop up to `n` bytes from the front of a queue, returning what is left
    // of `n`.
    fn advance_queue(&mut self, queue: Queue, mut n: usize) -> usize {
        let queue = match queue {
            Queue::Front => &mut self.front,
            Queue::Back => &mut self.back,
        };
        while n > 0
            && let Some(front) = queue.front_mut()
        {
            let taken = front.len().min(n);
            if taken == front.len() {
                queue.pop_front();
            } else {
                front.advance(taken);
            }
            self.queued -= taken;
            n -= taken;
        }
        n
    }

    /// Drop all the data and the room reserved, keeping the read size, read
    /// limit, threshold and retained room. Heap storage is kept for the next
    /// use; a pool slot returns to the pool once nothing shared or lent holds
    /// it.
    /// A loan still out is not cancelled: restoring it after `clear` adds
    /// what was read as the buffer's data, in place or by copy.
    pub fn clear(&mut self) {
        for queue in [&mut self.front, &mut self.back] {
            queue.clear();
            if queue.capacity() > QUEUE_KEPT {
                queue.shrink_to(QUEUE_KEPT);
            }
        }
        self.queued = 0;
        self.reserved = 0;
        self.head = self.tail;
        if let Some(Holder::Slot(_)) = self.storage {
            self.release_storage();
        } else {
            self.emptied();
        }
    }

    /// Lend the spare room, as [`spare`](Self::spare) offers it, to an owned
    /// read, such as a completion-based receive, which may keep it after its
    /// future is dropped. [`restore`](Self::restore) adds what was read in it.
    /// Until then the buffer does not write that room; if it needs room, or
    /// lends again, while the loan is out, it moves to new storage, unless
    /// the loan was dropped and nothing else holds the storage. Each loan of
    /// nonempty room takes one count on the storage, which restoring or
    /// dropping it gives back; an empty loan, as with a read limit of 0, holds
    /// no storage.
    #[inline]
    pub fn lend(&mut self) -> StreamBufferLoan {
        self.lend_up_to(usize::MAX)
    }

    /// As [`lend`](Self::lend), for a read that needs at most `limit` bytes.
    pub fn lend_up_to(&mut self, limit: usize) -> StreamBufferLoan {
        let size = self.read_size(limit);
        if size == 0 {
            return StreamBufferLoan::new(None, BytePointer::DANGLING, 0, self.tail);
        }
        self.settle();
        // One loan at a time: an earlier one not restored keeps its storage.
        if self.lent.is_some() || self.end - self.tail < size {
            self.make_room(size);
        }
        debug_assert!(self.end - self.tail >= size && self.lent.is_none());
        self.initialize(self.tail + size);
        let holder = self.storage.as_ref().expect("storage with room").share();
        // SAFETY: `tail` is within the storage.
        let address = BytePointer(unsafe { self.base.add(self.tail) });
        self.lent = Some(self.tail);
        self.end = self.tail;
        self.offered = 0;
        StreamBufferLoan::new(Some(holder), address, size, self.tail)
    }

    /// Add the first `n` bytes of lent room, which an owned read filled, after
    /// the data: in place when the buffer has not moved on since lending it,
    /// and copied otherwise, as for a loan from another buffer. Bytes are added
    /// even when the buffer was [cleared](Self::clear) since, after whatever
    /// data it holds now.
    ///
    /// # Panics
    ///
    /// When `n` is more than the lent room.
    pub fn restore(&mut self, loan: StreamBufferLoan, n: usize) {
        assert!(n <= loan.length, "restored past the lent room");
        // Segments given since the loan precede what was read into it;
        // restoring nothing writes nothing after them.
        if n > 0 {
            self.settle();
        }
        if let Some(holder) = &loan.holder
            && self.lent == Some(loan.offset)
            && self.tail == loan.offset
            && self
                .storage
                .as_ref()
                .is_some_and(|storage| storage.same(holder))
        {
            drop(loan);
            self.lent = None;
            self.end = self.capacity;
            self.tail += n;
            self.offered = 0;
            return;
        }
        self.extend(&loan.as_ref()[..n]);
    }
}

impl fmt::Debug for StreamBuffer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StreamBuffer")
            .field("front", &self.front)
            .field("own", &self.own())
            .field("back", &self.back)
            .finish_non_exhaustive()
    }
}

// Which queue of segments.
#[derive(Clone, Copy)]
enum Queue {
    Front,
    Back,
}

#[cfg(test)]
mod tests;
