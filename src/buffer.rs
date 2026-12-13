// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{Lent, Shared};
use std::{collections::VecDeque, fmt, ptr::NonNull, sync::Arc};

/// A reusable buffer for a stream's data, which its owner keeps across reads
/// and writes: [`Shared`] segments, followed by the data in its own storage.
///
/// Producers add to the back: they read into [`spare`](Self::spare) and record
/// what they read with [`filled`](Self::filled), copy with
/// [`extend`](Self::extend), or give data they hold with
/// [`give`](Self::give), which copies data shorter than the buffer's threshold
/// into its own storage, as a writer batches, and keeps longer data as a
/// segment without a copy. Consumers take from the front, a segment at a
/// time, with [`data`](Self::data) and [`advance`](Self::advance), send every
/// segment at once from [`segments`](Self::segments), or keep data beyond the
/// buffer's next use with [`take_front`](Self::take_front), which shares the
/// own storage's data rather than copying it.
///
/// The own storage is read into [`READ_SIZE`](Self::READ_SIZE) bytes at a time
/// unless its owner sets another size. It is reused in place while nothing
/// shares it; once data it holds is shared, the buffer writes only after that
/// data, and moves to new storage when it needs room it cannot reuse, leaving
/// the shared data with its holders. Its spare room can also be
/// [lent](Self::lend) to an owned read, as completion-based I/O requires.
///
/// ```rust
/// use base_scheduler::{Buffer, Shared};
///
/// let mut buffer = Buffer::new();
/// let spare = buffer.spare();
/// spare[..5].copy_from_slice(b"hello");
/// buffer.filled(5);
/// buffer.give(Shared::from_static(&[b'!'; 32 * 1024]));
/// assert_eq!(buffer.len(), 5 + 32 * 1024);
/// assert_eq!(buffer.data(), b"hello");
/// buffer.advance(5);
/// assert_eq!(buffer.data().len(), 32 * 1024);
/// buffer.advance(32 * 1024);
/// assert!(buffer.is_empty());
/// ```
pub struct Buffer {
    // Segments before the own storage's data, in order; none is empty.
    queue: VecDeque<Shared>,
    // The length of the queue's data.
    queued: usize,
    storage: Storage,
    // The storage's first byte, through which the buffer reads and writes it,
    // without borrowing the storage as a whole while other owners share it.
    base: NonNull<u8>,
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
    read_size: usize,
    // What one read may add, which a flow-controlled owner sets per read.
    read_limit: usize,
    reserved: usize,
    // What the storage keeps when it shrinks, beyond the read size.
    retained: usize,
    threshold: usize,
}

// The own storage, initialized throughout. Shared once any of its data is.
enum Storage {
    Unique(Vec<u8>),
    Shared(Arc<Vec<u8>>),
}

impl Storage {
    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::Unique(storage) => storage.len(),
            Self::Shared(storage) => storage.len(),
        }
    }
}

// SAFETY: the buffer owns its storage, or shares it through an `Arc` whose
// holders only read ranges the buffer no longer writes; the address is only
// used through the buffer's own borrows, so the buffer may be sent and shared
// as its storage and segments may.
unsafe impl Send for Buffer {}
// SAFETY: as for `Send`; a shared borrow of the buffer only reads.
unsafe impl Sync for Buffer {}

impl Default for Buffer {
    fn default() -> Self {
        Self::new()
    }
}

impl From<Vec<u8>> for Buffer {
    /// A buffer holding `data` without a copy, as a producer gives it.
    fn from(data: Vec<u8>) -> Self {
        Self::from(Shared::from(data))
    }
}

impl From<Shared> for Buffer {
    /// A buffer holding `data` without a copy, as a producer gives it.
    fn from(data: Shared) -> Self {
        let mut buffer = Self::new().with_threshold(0);
        buffer.give(data);
        buffer
    }
}

impl Buffer {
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
            queue: VecDeque::new(),
            queued: 0,
            storage: Storage::Unique(Vec::new()),
            base: NonNull::dangling(),
            end: 0,
            head: 0,
            tail: 0,
            shared_end: 0,
            lent: None,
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

    // The own data.
    #[inline]
    fn own(&self) -> &[u8] {
        // SAFETY: `head..tail` is initialized storage within `end`, which no
        // segment shares, since sharing moves `head` past what it shares, and
        // which no lent room covers, since lent room starts at `tail`.
        unsafe {
            std::slice::from_raw_parts(self.base.as_ptr().add(self.head), self.tail - self.head)
        }
    }

    #[inline]
    fn own_mut(&mut self) -> &mut [u8] {
        // SAFETY: as for `own`, borrowed exclusively through the buffer.
        unsafe {
            std::slice::from_raw_parts_mut(self.base.as_ptr().add(self.head), self.tail - self.head)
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
        if self.end - self.tail < size {
            self.make_room(size);
        }
        // SAFETY: `make_room` left at least `size` bytes of initialized room
        // after the data, which nothing shares or borrows.
        unsafe { std::slice::from_raw_parts_mut(self.base.as_ptr().add(self.tail), size) }
    }

    // What one read offers, for a producer needing at most `limit` bytes.
    #[inline]
    fn read_size(&self, limit: usize) -> usize {
        self.read_size
            .max(self.reserved)
            .min(limit.max(1))
            .min(self.read_limit)
    }

    /// Record that `n` bytes were written at the start of
    /// [`spare`](Self::spare).
    ///
    /// # Panics
    ///
    /// When `n` is more than the spare room.
    #[inline]
    pub fn filled(&mut self, n: usize) {
        assert!(n <= self.end - self.tail, "filled past the spare room");
        self.tail += n;
    }

    // Whether the buffer may write anywhere in its storage: nothing else
    // holds it, so shared ranges and lent room are no longer read or written.
    #[inline]
    fn reclaim(&mut self) -> bool {
        if self.shared_end == 0 && self.lent.is_none() {
            return true;
        }
        if let Storage::Shared(storage) = &mut self.storage
            && Arc::get_mut(storage).is_some()
        {
            self.shared_end = 0;
            self.lent = None;
            self.end = storage.len();
            return true;
        }
        false
    }

    // Room for `room` bytes after the own data: moving the data to the front
    // of what the buffer may write, growing unique storage in place, or else
    // moving the data to new storage.
    #[cold]
    fn make_room(&mut self, room: usize) {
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
                    self.base.as_ptr().add(self.head),
                    self.base.as_ptr().add(floor),
                    length,
                );
            }
            self.head = floor;
            self.tail = floor + length;
        }
        if self.end - self.tail >= room {
            return;
        }
        let needed = self.tail + room;
        if floor != 0 {
            self.replace(room);
            return;
        }
        // Grown as a vector grows, and initialized to its capacity, so that
        // data added in small pieces grows the storage in few steps; new
        // storage is allocated as asked. No further than `shrink` keeps, so
        // that emptying the buffer does not shrink what the next read grows
        // again.
        let kept = self
            .read_size
            .saturating_mul(2)
            .max(self.reserved.max(self.retained));
        let storage = self.unique_storage();
        storage.reserve(needed - storage.len());
        storage.resize(storage.capacity().min(kept).max(needed), 0);
        let (base, end) = (storage.as_mut_ptr(), storage.len());
        self.base = NonNull::new(base).expect("allocated storage");
        self.end = end;
    }

    // The storage as a vector, once `reclaim` found nothing else holds it.
    fn unique_storage(&mut self) -> &mut Vec<u8> {
        match &mut self.storage {
            Storage::Unique(storage) => storage,
            Storage::Shared(storage) => Arc::get_mut(storage).expect("unique storage"),
        }
    }

    // Move the own data to new storage with at least `room` bytes after it,
    // and at least the read size, leaving the old storage to whoever shares
    // or borrows it.
    fn replace(&mut self, room: usize) {
        let length = self.tail - self.head;
        let size = (length + room).max(self.read_size.max(self.reserved));
        let mut storage = vec![0; size];
        storage[..length].copy_from_slice(self.own());
        self.adopt(storage, length);
    }

    // Use `storage` as the own storage, holding `length` bytes of data.
    fn adopt(&mut self, mut storage: Vec<u8>, length: usize) {
        self.base = NonNull::new(storage.as_mut_ptr()).expect("allocated storage");
        self.end = storage.len();
        self.storage = Storage::Unique(storage);
        self.head = 0;
        self.tail = length;
        self.shared_end = 0;
        self.lent = None;
    }

    // The own data is now empty: start again at the front of the storage
    // when nothing shares or borrows it, and return a storage grown past
    // twice the read size, and past the room reserved or retained, to them;
    // the slack keeps a batch that overflows a little from reallocating at
    // every message.
    #[inline]
    fn emptied(&mut self) {
        if self.shared_end == 0 && self.lent.is_none() {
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
            self.adopt(Vec::new(), 0);
            return;
        }
        self.head = 0;
        self.tail = 0;
        let keep = self.read_size.max(self.reserved.max(self.retained));
        let storage = self.unique_storage();
        storage.truncate(keep);
        storage.shrink_to(keep);
        let (base, end) = (storage.as_mut_ptr(), storage.len());
        self.base = NonNull::new(base).expect("allocated storage");
        self.end = end;
    }

    /// Copy `bytes` after the data.
    #[inline]
    pub fn extend(&mut self, bytes: &[u8]) {
        let length = bytes.len();
        if self.end - self.tail < length {
            self.make_room(length);
        }
        // SAFETY: there is room for `length` bytes after the data, which
        // nothing shares or borrows, and `bytes` cannot be in that room while
        // the buffer is borrowed exclusively.
        unsafe {
            std::ptr::copy_nonoverlapping(
                bytes.as_ptr(),
                self.base.as_ptr().add(self.tail),
                length,
            );
        }
        self.tail += length;
    }

    // Copy small data after the data when it has room, the batching case,
    // reporting whether it did.
    #[inline(always)]
    fn batch(&mut self, bytes: &[u8]) -> bool {
        let length = bytes.len();
        if length < self.threshold && self.end - self.tail >= length {
            // SAFETY: as for `extend`.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    bytes.as_ptr(),
                    self.base.as_ptr().add(self.tail),
                    length,
                );
            }
            self.tail += length;
            return true;
        }
        false
    }

    /// Add data the producer holds: kept as a segment without a copy, after
    /// the data, when it is at least the threshold, and copied into the own
    /// storage otherwise. Data in the own storage before it is shared into a
    /// segment first, without a copy, so the data stays in order.
    #[inline]
    pub fn give(&mut self, data: impl Into<Shared>) {
        let data = data.into();
        if !self.batch(&data) {
            self.keep(data);
        }
    }

    /// As [`give`](Self::give), cloning the handle only when the buffer keeps
    /// it, so that small data is copied without touching the handle.
    #[inline]
    pub fn give_ref(&mut self, data: &Shared) {
        if !self.batch(data) {
            self.keep(data.clone());
        }
    }

    fn keep(&mut self, data: Shared) {
        let length = data.len();
        if length == 0 {
            return;
        }
        if length < self.threshold {
            self.extend(&data);
            return;
        }
        if self.tail > self.head {
            let own = self.share(self.tail - self.head);
            self.queued += own.len();
            self.queue.push_back(own);
        }
        self.queued += length;
        self.queue.push_back(data);
    }

    // The storage, shared from now on: a handle to it.
    fn shared_storage(&mut self) -> Arc<Vec<u8>> {
        // Moving the vector into the `Arc` does not move its bytes.
        let storage = match std::mem::replace(&mut self.storage, Storage::Unique(Vec::new())) {
            Storage::Unique(storage) => Arc::new(storage),
            Storage::Shared(storage) => storage,
        };
        self.storage = Storage::Shared(storage.clone());
        storage
    }

    // The first `n` bytes of the own data, shared without a copy.
    fn share(&mut self, n: usize) -> Shared {
        let storage = self.shared_storage();
        // SAFETY: `head` is within the storage.
        let address = unsafe { self.base.as_ptr().add(self.head) };
        self.head += n;
        self.shared_end = self.head;
        Shared::from_storage(storage, address, n)
    }

    /// Take up to `limit` bytes from the front of the data without a copy: a
    /// segment, split when it is longer, or the own storage's data, which is
    /// shared. `None` when the buffer is empty or `limit` is 0. A writable
    /// body that queues data takes it this way.
    pub fn take_front(&mut self, limit: usize) -> Option<Shared> {
        if limit == 0 {
            return None;
        }
        if let Some(front) = self.queue.front_mut() {
            let taken = if front.len() <= limit {
                self.queue.pop_front().expect("a front segment")
            } else {
                front.split_to(limit)
            };
            self.queued -= taken.len();
            return Some(taken);
        }
        if self.tail == self.head {
            return None;
        }
        let taken = self.share((self.tail - self.head).min(limit));
        if self.head == self.tail {
            self.emptied();
        }
        Some(taken)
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
    /// its credit and keeps the rest. The limit stays until it is set again.
    #[inline]
    pub fn set_read_limit(&mut self, limit: usize) {
        self.read_limit = limit;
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
        self.storage.len()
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

    /// The front segment of the data: the first given or shared segment, or
    /// else the own storage's data.
    #[inline]
    pub fn data(&self) -> &[u8] {
        match self.queue.front() {
            Some(front) => front,
            None => self.own(),
        }
    }

    /// All the data, contiguous and mutable: gathered into new own storage
    /// first when it is in several segments, or shared with others. A single
    /// vector given to the buffer, which nothing else shares, is changed in
    /// place.
    pub fn data_mut(&mut self) -> &mut [u8] {
        if self.queued != 0 {
            if self.tail == self.head
                && self.queue.len() == 1
                && self.queue[0].as_mut_slice().is_some()
            {
                return self.queue[0].as_mut_slice().expect("an unshared vector");
            }
            self.gather();
        }
        self.own_mut()
    }

    // Move all the data into new own storage, in order.
    fn gather(&mut self) {
        let length = self.len();
        let mut storage = Vec::with_capacity(length);
        for segment in self.segments() {
            storage.extend_from_slice(segment);
        }
        self.queue.clear();
        self.queued = 0;
        self.adopt(storage, length);
    }

    /// All the data, in order: each segment, then the own storage's data;
    /// none is empty. A writer sends them in one vectored write, then
    /// advances past what was accepted.
    #[inline]
    pub fn segments(&self) -> impl Iterator<Item = &[u8]> {
        let own = (self.tail > self.head).then(|| self.own());
        self.queue.iter().map(Shared::as_slice).chain(own)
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

    fn advance_segments(&mut self, mut n: usize) {
        assert!(n <= self.len(), "advancing past the data");
        while n > 0
            && let Some(front) = self.queue.front_mut()
        {
            let taken = front.len().min(n);
            if taken == front.len() {
                self.queue.pop_front();
            } else {
                front.advance(taken);
            }
            self.queued -= taken;
            n -= taken;
        }
        if n > 0 {
            self.head += n;
            if self.head == self.tail {
                self.emptied();
            }
        }
    }

    /// Drop all the data, keeping the own storage, and the room reserved.
    #[inline]
    pub fn clear(&mut self) {
        self.queue.clear();
        self.queued = 0;
        self.reserved = 0;
        self.head = self.tail;
        self.emptied();
    }

    /// Lend the spare room, as [`spare`](Self::spare) offers it, to an owned
    /// read, such as a completion-based receive, which may keep it after its
    /// future is dropped. [`restore`](Self::restore) adds what was read in it.
    /// Until then the buffer does not write that room; if it needs room, or the
    /// loan is never restored, it moves to new storage, unless the loan was
    /// dropped and nothing else holds the storage.
    #[inline]
    pub fn lend(&mut self) -> Lent {
        self.lend_up_to(usize::MAX)
    }

    /// As [`lend`](Self::lend), for a read that needs at most `limit` bytes.
    pub fn lend_up_to(&mut self, limit: usize) -> Lent {
        let size = self.read_size(limit);
        // One loan at a time: an earlier one not restored keeps its storage.
        if self.lent.is_some() || self.end - self.tail < size {
            self.make_room(size);
        }
        let storage = self.shared_storage();
        // SAFETY: `tail` is within the storage.
        let address = unsafe { NonNull::new_unchecked(self.base.as_ptr().add(self.tail)) };
        self.lent = Some(self.tail);
        self.end = self.tail;
        Lent::new(storage, address, size, self.tail)
    }

    /// Add the first `n` bytes of lent room, which an owned read filled, after
    /// the data: in place when the buffer has not moved on since lending it,
    /// and copied otherwise.
    ///
    /// # Panics
    ///
    /// When `n` is more than the lent room.
    pub fn restore(&mut self, lent: Lent, n: usize) {
        assert!(n <= lent.length, "restored past the lent room");
        if self.lent == Some(lent.offset)
            && self.tail == lent.offset
            && let Storage::Shared(storage) = &self.storage
            && Arc::ptr_eq(storage, &lent.storage)
        {
            drop(lent);
            self.lent = None;
            self.end = self.storage.len();
            self.tail += n;
            return;
        }
        self.extend(&lent.as_ref()[..n]);
    }
}

impl fmt::Debug for Buffer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Buffer")
            .field("segments", &self.queue)
            .field("own", &self.own())
            .finish()
    }
}
