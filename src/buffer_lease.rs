// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{FrozenBuffer, IoBuf, IoBufMut, heap_buffer_pool::Slab};
use std::{ops::Range, ptr::NonNull, sync::atomic::Ordering};

/// An exclusive writable pool lease. Its initialized length can be shortened after a read, without copying or borrowing the receiver. Drop returns storage to the pool; an I/O backend must retain this owner until its access retires. A lease keeps its backing slab alive even after the pool is dropped.
///
/// [`split_to`](Self::split_to) freezes the front of the lease's range as a view and leaves the lease with the rest, so a reader can hand out what it has read and keep writing after it in the same slot. After a split, the lease and its views hold the slot together, and it returns to the pool when the last of them is dropped; [`reclaim`](Self::reclaim) regains the whole slot once no view remains.
pub struct BufferLease {
    slab: Option<NonNull<Slab>>,
    index: usize,
    // The lease's range within the slot: views split from it lie before
    // `start`, and it may write only within the range.
    start: usize,
    end: usize,
    // Whether the lease holds the slot jointly with views split from it,
    // counted in the slot's readers, rather than alone.
    joint: bool,
}

impl BufferLease {
    pub(crate) fn new(slab: NonNull<Slab>, index: usize, length: usize) -> Self {
        Self {
            slab: Some(slab),
            index,
            start: 0,
            end: length,
            joint: false,
        }
    }

    fn slab(&self) -> &Slab {
        // SAFETY: A lease that has not been consumed owns, alone or jointly, a claim on its slot, which keeps the slab alive.
        unsafe { self.slab.unwrap().as_ref() }
    }

    /// Limit the visible initialized prefix of the lease's range. Panics if the requested length exceeds the current prefix.
    pub fn truncate(&mut self, length: usize) {
        assert!(
            length <= self.end - self.start,
            "buffer length out of bounds"
        );
        self.end = self.start + length;
    }

    /// Freeze the first `n` bytes of the lease's range as an immutable view, without a copy, and leave the lease with the rest of its range. The first split makes the slot held jointly by the lease and its views, so it returns to the pool when the last of them is dropped. Panics if `n` exceeds the lease's length.
    pub fn split_to(&mut self, n: usize) -> FrozenBuffer {
        assert!(n <= self.end - self.start, "split past the lease's length");
        let slab = self.slab.unwrap();
        if !self.joint {
            // The lease is the slot's only holder, so nothing else reads the
            // count until the view below is created.
            self.slab().slots[self.index]
                .readers
                .store(1, Ordering::Relaxed);
            self.joint = true;
        }
        self.slab().retain(self.index);
        let view = FrozenBuffer::new(slab, self.index, self.start..self.start + n);
        self.start += n;
        view
    }

    /// Whether no view split from the lease remains, so that the lease is the slot's only holder. Acquires the views' release, so their reads happen before writes the lease makes after it.
    pub fn is_unique(&self) -> bool {
        !self.joint
            || self.slab().slots[self.index]
                .readers
                .load(Ordering::Acquire)
                == 1
    }

    /// Regain the whole slot when no view split from the lease remains: the lease's range becomes all of the slot, initialized with contents that are not specified, and it holds the slot alone again. This applies to any lease, so a lease that was truncated but never split is also widened back to the whole slot. Returns `false`, leaving the lease unchanged, while a view remains.
    pub fn reclaim(&mut self) -> bool {
        if !self.is_unique() {
            return false;
        }
        if self.joint {
            // The views are gone, so nothing else reads the count.
            self.slab().slots[self.index]
                .readers
                .store(0, Ordering::Relaxed);
            self.joint = false;
        }
        self.start = 0;
        self.end = self.slab().size;
        true
    }

    /// Transfer this lease into immutable, independently retainable storage. No allocation or payload copy is required. After splits, the frozen range is the lease's remaining range, and it joins the views in holding the slot.
    pub fn freeze(mut self) -> FrozenBuffer {
        let slab = self.slab.take().unwrap();
        if !self.joint {
            // SAFETY: This lease owns the slot's persistent slab claim.
            unsafe { slab.as_ref() }.slots[self.index]
                .readers
                .store(1, Ordering::Relaxed);
        }
        // A joint lease's reader count passes to the frozen view.
        FrozenBuffer::new(
            slab,
            self.index,
            Range {
                start: self.start,
                end: self.end,
            },
        )
    }
}

impl AsRef<[u8]> for BufferLease {
    fn as_ref(&self) -> &[u8] {
        // SAFETY: This lease holds its slot's slab claim; the allocation and its initialized range remain stable until release, and views split from it never write.
        unsafe {
            std::slice::from_raw_parts(
                self.slab().pointer(self.index).add(self.start),
                self.end - self.start,
            )
        }
    }
}
impl AsMut<[u8]> for BufferLease {
    fn as_mut(&mut self) -> &mut [u8] {
        // SAFETY: The lease and an exclusive borrow prevent other accesses to its range. Views split from it cover only bytes before `start`, and other frozen views cannot coexist with a mutable lease.
        unsafe {
            std::slice::from_raw_parts_mut(
                self.slab().pointer(self.index).add(self.start),
                self.end - self.start,
            )
        }
    }
}
impl Drop for BufferLease {
    fn drop(&mut self) {
        if let Some(slab) = self.slab.take() {
            if self.joint {
                // SAFETY: A joint lease is one of the holders counted in readers.
                unsafe { Slab::release_reader(slab, self.index) };
            } else {
                // SAFETY: Drop consumes the unique mutable slot claim.
                unsafe { Slab::release(slab, self.index) };
            }
        }
    }
}

// SAFETY: Pool storage is initialized, fixed in size, and stable as its exclusive lease moves. Only the owned lease permits mutation, of its own range; operations retain it through retirement.
unsafe impl IoBuf for BufferLease {}
unsafe impl IoBufMut for BufferLease {}

// SAFETY: The owned slot claim keeps the slab alive, and only an exclusive borrow permits writes.
unsafe impl Send for BufferLease {}
unsafe impl Sync for BufferLease {}

impl std::fmt::Debug for BufferLease {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut debug = formatter.debug_struct("BufferLease");
        debug.field("length", &(self.end - self.start));
        if self.joint {
            debug.field("split", &self.start);
        }
        debug.finish_non_exhaustive()
    }
}

impl crate::ReceiveBuffer for BufferLease {
    type Frozen = FrozenBuffer;
    fn truncate(&mut self, length: usize) {
        BufferLease::truncate(self, length);
    }
    fn freeze(self) -> FrozenBuffer {
        BufferLease::freeze(self)
    }
}
