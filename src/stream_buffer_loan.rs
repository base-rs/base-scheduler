// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{
    IoBuf, IoBufMut,
    stream_storage::{BytePointer, Holder},
};
use std::fmt;

/// Spare room of a [`StreamBuffer`](crate::StreamBuffer), lent to an owned
/// read: stable, initialized storage that the buffer neither reads nor
/// writes until the loan is [restored](crate::StreamBuffer::restore), and
/// which outlives the buffer if it must, as a completion-based backend keeps
/// a read's storage until the kernel retires it.
///
/// A loan is borrowed and given back: restoring it adds what was read to the
/// buffer's data in place. A pool's [`BufferLease`](crate::BufferLease) is a
/// slot its holder keeps, and a loan from a pooled buffer holds part of such
/// a slot, which returns to the pool once the loan and every other holder of
/// the slot are gone.
pub struct StreamBufferLoan {
    // None for an empty loan, which holds no storage.
    pub(crate) holder: Option<Holder>,
    address: BytePointer,
    pub(crate) length: usize,
    pub(crate) offset: usize,
}

impl StreamBufferLoan {
    // `length` bytes at `address`, `offset` bytes into the holder's storage.
    pub(crate) fn new(
        holder: Option<Holder>,
        address: BytePointer,
        length: usize,
        offset: usize,
    ) -> Self {
        Self {
            holder,
            address,
            length,
            offset,
        }
    }
}

impl AsRef<[u8]> for StreamBufferLoan {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        // SAFETY: the room is initialized storage the holder keeps alive,
        // which its buffer neither reads nor writes while it is lent, and
        // which no `SharedBytes` covers, since shared ranges end before the
        // buffer's data and the room starts after it.
        unsafe { std::slice::from_raw_parts(self.address.0.as_ptr(), self.length) }
    }
}

impl AsMut<[u8]> for StreamBufferLoan {
    #[inline]
    fn as_mut(&mut self) -> &mut [u8] {
        // SAFETY: as for `as_ref`, borrowed exclusively through the loan.
        unsafe { std::slice::from_raw_parts_mut(self.address.0.as_ptr(), self.length) }
    }
}

// SAFETY: the room's address and length never change, moving the loan moves
// only its holder, and its buffer does not access the room until it is
// restored, so an operation owning the loan has it exclusively and stably.
unsafe impl IoBuf for StreamBufferLoan {}
// SAFETY: as for `IoBuf`; `as_mut` exposes the same room as `as_ref`.
unsafe impl IoBufMut for StreamBufferLoan {}

impl fmt::Debug for StreamBufferLoan {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StreamBufferLoan")
            .field("length", &self.length)
            .finish_non_exhaustive()
    }
}
