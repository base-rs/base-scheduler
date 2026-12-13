// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{IoBuf, IoBufMut};
use std::{fmt, ptr::NonNull, sync::Arc};

/// Spare room of a [`Buffer`](crate::Buffer), lent to an owned read: stable, initialized
/// storage that the buffer neither reads nor writes until it is
/// [restored](crate::Buffer::restore), and which outlives the buffer if it must.
pub struct Lent {
    pub(crate) storage: Arc<Vec<u8>>,
    address: NonNull<u8>,
    pub(crate) length: usize,
    pub(crate) offset: usize,
}

impl Lent {
    // `length` bytes at `address`, `offset` bytes into `storage`.
    pub(crate) fn new(
        storage: Arc<Vec<u8>>,
        address: NonNull<u8>,
        length: usize,
        offset: usize,
    ) -> Self {
        Self {
            storage,
            address,
            length,
            offset,
        }
    }
}

// SAFETY: a `Lent` exclusively borrows its room of storage that an `Arc` it
// holds keeps alive; it may be sent and shared as a `Vec<u8>` may.
unsafe impl Send for Lent {}
// SAFETY: as for `Send`; a shared borrow only reads.
unsafe impl Sync for Lent {}

impl AsRef<[u8]> for Lent {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        // SAFETY: the room is initialized storage the `Arc` keeps alive, which
        // its buffer neither reads nor writes while it is lent, and which no
        // `Shared` covers, since shared ranges end before the buffer's data.
        unsafe { std::slice::from_raw_parts(self.address.as_ptr(), self.length) }
    }
}

impl AsMut<[u8]> for Lent {
    #[inline]
    fn as_mut(&mut self) -> &mut [u8] {
        // SAFETY: as for `as_ref`, borrowed exclusively through the loan.
        unsafe { std::slice::from_raw_parts_mut(self.address.as_ptr(), self.length) }
    }
}

// SAFETY: the room's address and length never change, moving the loan moves
// only its `Arc`, and its buffer does not access the room until it is
// restored, so an operation owning the loan has it exclusively and stably.
unsafe impl IoBuf for Lent {}
// SAFETY: as for `IoBuf`; `as_mut` exposes the same room as `as_ref`.
unsafe impl IoBufMut for Lent {}

impl fmt::Debug for Lent {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Lent")
            .field("length", &self.length)
            .finish_non_exhaustive()
    }
}
