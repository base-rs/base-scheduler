// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{
    BufferSlice, FrozenBuffer, IoBuf,
    stream_storage::{BytePointer, Holder, SlotClaim},
};
use std::{
    fmt,
    hash::{Hash, Hasher},
    ops::{Bound, Deref, RangeBounds},
    ptr::NonNull,
    sync::Arc,
};

/// Bytes shared without copying: a handle, cheap to clone, which many owners
/// can hold at once. The bytes are read-only while they are shared;
/// [`as_mut_slice`](Self::as_mut_slice) changes them only through a handle
/// that is the only one.
///
/// A `SharedBytes` is built without copying its bytes from a static slice, a
/// `Vec<u8>` or `Box<[u8]>`, which it keeps behind an `Arc`, an `Arc<[u8]>`,
/// an `Arc<Vec<u8>>`, any owner of bytes behind an `Arc` with
/// [`from_owner`](Self::from_owner), or a pool's [`FrozenBuffer`] or a
/// [`BufferSlice`] of one, whose slot claim it takes over without an
/// allocation. A [`StreamBuffer`](crate::StreamBuffer) hands out the data it
/// holds as `SharedBytes` too, sharing its heap block or pool slot. The
/// address and length are kept beside the owner, so reading the bytes never
/// asks the owner, and a `SharedBytes` reaches only its own range of a block
/// or slot, never the whole of it.
///
/// Where a `FrozenBuffer` or `BufferSlice` is a pool's own view, typed by its
/// storage, `SharedBytes` is one type for bytes from any owner, which a
/// protocol can queue, forward or keep; it is an [`IoBuf`], so a list of them
/// is an owned gather for vectored writes.
///
/// ```rust
/// use base_scheduler::SharedBytes;
///
/// let shared = SharedBytes::from(b"hello".to_vec());
/// let clone = shared.clone();
/// assert_eq!(&clone[..], b"hello");
/// assert_eq!(SharedBytes::from_static(b"hello"), shared);
/// ```
pub struct SharedBytes {
    owner: Owner,
    address: BytePointer,
    length: usize,
}

/// Whoever owns a `SharedBytes`'s bytes. Moving the owner's handle does not
/// move the bytes, and every owner is `Send` and `Sync`.
enum Owner {
    Static,
    Holder(Holder),
    Vec(Arc<Vec<u8>>),
    // Held only to keep the bytes alive, which are read through the address.
    Slice(#[allow(dead_code)] Arc<[u8]>),
    Foreign(#[allow(dead_code)] Arc<dyn AsRef<[u8]> + Send + Sync>),
}

impl Clone for SharedBytes {
    #[inline]
    fn clone(&self) -> Self {
        let owner = match &self.owner {
            Owner::Static => Owner::Static,
            Owner::Holder(holder) => Owner::Holder(holder.share()),
            Owner::Vec(vector) => Owner::Vec(Arc::clone(vector)),
            Owner::Slice(slice) => Owner::Slice(Arc::clone(slice)),
            Owner::Foreign(owner) => Owner::Foreign(Arc::clone(owner)),
        };
        Self {
            owner,
            address: self.address,
            length: self.length,
        }
    }
}

impl SharedBytes {
    /// Bytes that live for the program, as a static response's.
    pub const fn from_static(bytes: &'static [u8]) -> Self {
        Self {
            owner: Owner::Static,
            // SAFETY: a slice's address is never null.
            address: BytePointer(unsafe { NonNull::new_unchecked(bytes.as_ptr().cast_mut()) }),
            length: bytes.len(),
        }
    }

    /// Bytes an owner keeps, such as `Bytes`, a `String` or a memory map,
    /// which every clone shares. The owner's bytes at this call are the ones
    /// shared, whatever it returns later.
    pub fn from_owner<T: AsRef<[u8]> + Send + Sync + 'static>(owner: Arc<T>) -> Self {
        let bytes = (*owner).as_ref();
        let (address, length) = (pointer(bytes), bytes.len());
        Self {
            owner: Owner::Foreign(owner),
            address,
            length,
        }
    }

    // A range of a stream buffer's storage, which it no longer writes.
    pub(crate) fn from_holder(holder: Holder, address: NonNull<u8>, length: usize) -> Self {
        Self {
            owner: Owner::Holder(holder),
            address: BytePointer(address),
            length,
        }
    }

    // The capacity of the stream buffer storage these bytes are a range of,
    // or `None` for bytes held any other way.
    pub(crate) fn holder_capacity(&self) -> Option<usize> {
        match &self.owner {
            Owner::Holder(holder) => Some(holder.capacity()),
            _ => None,
        }
    }

    /// The bytes.
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: the owner keeps these bytes alive and unchanged while it is
        // held, and moving its handle does not move them: a vector's bytes
        // are on the heap, an `Arc`'s are inside its allocation, a block's or
        // slot's stay where they are while any holder lives, and a static
        // slice's are static. A stream buffer sharing its storage writes it
        // only after the ranges it shared, or once no other holder is left.
        // An owner's `as_ref` may return other bytes later, but the bytes it
        // returned stay valid while it lives, since they were reached through
        // a shared reference to a `Sync` value that nothing can mutate
        // meanwhile.
        unsafe { std::slice::from_raw_parts(self.address.0.as_ptr(), self.length) }
    }

    /// Drop `n` bytes from the front, keeping the owner.
    ///
    /// # Panics
    ///
    /// When `n` is longer than the bytes.
    #[inline]
    pub fn advance(&mut self, n: usize) {
        assert!(n <= self.length, "advancing past the end of shared bytes");
        // SAFETY: within the bytes the address refers to, as just checked.
        self.address = BytePointer(unsafe { self.address.add(n) });
        self.length -= n;
    }

    /// Keep only the first `n` bytes, keeping the owner.
    #[inline]
    pub fn truncate(&mut self, n: usize) {
        self.length = self.length.min(n);
    }

    /// Split off the first `n` bytes, which share the owner, keeping the
    /// rest.
    ///
    /// # Panics
    ///
    /// When `n` is longer than the bytes.
    #[inline]
    pub fn split_to(&mut self, n: usize) -> Self {
        let mut front = self.clone();
        self.advance(n);
        front.length = n;
        front
    }

    /// A range of the bytes, sharing the owner.
    ///
    /// # Panics
    ///
    /// When the range is outside the bytes.
    pub fn range(&self, range: impl RangeBounds<usize>) -> Self {
        let start = match range.start_bound() {
            Bound::Included(&start) => start,
            Bound::Excluded(&start) => start.checked_add(1).expect("range start overflow"),
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(&end) => end.checked_add(1).expect("range end overflow"),
            Bound::Excluded(&end) => end,
            Bound::Unbounded => self.length,
        };
        assert!(
            start <= end && end <= self.length,
            "shared range out of bounds"
        );
        let mut range = self.clone();
        range.advance(start);
        range.length = end - start;
        range
    }

    /// The bytes, mutable, when this handle is the only holder of a vector,
    /// heap block or pool slot: a buffer given a `Vec<u8>` changes it in
    /// place. `None` when anything else holds the owner, including a stream
    /// buffer that shared these bytes, and for static and foreign owners.
    pub fn as_mut_slice(&mut self) -> Option<&mut [u8]> {
        let address = match &mut self.owner {
            Owner::Vec(vector) => {
                let vector = Arc::get_mut(vector)?;
                let offset = self.address.0.as_ptr() as usize - vector.as_ptr() as usize;
                // SAFETY: the range is within the vector, and the pointer
                // derives from the vector's own, without a reference to its
                // bytes, so reads through the address stay valid after
                // writes through the returned borrow.
                let address = unsafe { NonNull::new_unchecked(vector.as_mut_ptr().add(offset)) };
                self.address = BytePointer(address);
                address
            }
            Owner::Holder(holder) if holder.is_unique() => self.address.0,
            _ => return None,
        };
        // SAFETY: nothing else holds the owner, so nothing else reads or
        // writes this range until the borrow ends.
        Some(unsafe { std::slice::from_raw_parts_mut(address.as_ptr(), self.length) })
    }

    /// Copy the bytes into an owned buffer, or take the vector when nothing
    /// else shares it and these are all its bytes.
    pub fn into_vec(self) -> Vec<u8> {
        if let Owner::Vec(vector) = &self.owner
            && self.address.0.as_ptr().cast_const() == vector.as_ptr()
            && self.length == vector.len()
        {
            let vector = Arc::clone(vector);
            drop(self);
            return Arc::try_unwrap(vector).unwrap_or_else(|vector| vector.as_slice().to_vec());
        }
        self.as_slice().to_vec()
    }
}

// The address of a slice's first byte, which is never null.
fn pointer(bytes: &[u8]) -> BytePointer {
    BytePointer(NonNull::from(bytes).cast())
}

// SAFETY: every owner keeps the bytes at the address alive and unchanged while
// any `SharedBytes` holds it, and moving a `SharedBytes` moves only the owner's
// handle, not the bytes, so the exposed range is stable for an operation's
// whole duration.
unsafe impl IoBuf for SharedBytes {}

impl Deref for SharedBytes {
    type Target = [u8];
    #[inline]
    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl AsRef<[u8]> for SharedBytes {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl From<Vec<u8>> for SharedBytes {
    /// Keep the vector behind an `Arc`, without copying its bytes.
    fn from(bytes: Vec<u8>) -> Self {
        Self::from(Arc::new(bytes))
    }
}

impl From<Box<[u8]>> for SharedBytes {
    /// Keep the bytes behind an `Arc`, as a vector, without copying them.
    fn from(bytes: Box<[u8]>) -> Self {
        Self::from(Vec::from(bytes))
    }
}

impl From<&'static [u8]> for SharedBytes {
    fn from(bytes: &'static [u8]) -> Self {
        Self::from_static(bytes)
    }
}

impl<const N: usize> From<&'static [u8; N]> for SharedBytes {
    fn from(bytes: &'static [u8; N]) -> Self {
        Self::from_static(bytes)
    }
}

impl From<&'static str> for SharedBytes {
    fn from(text: &'static str) -> Self {
        Self::from_static(text.as_bytes())
    }
}

impl From<String> for SharedBytes {
    fn from(text: String) -> Self {
        Self::from(text.into_bytes())
    }
}

impl From<Arc<[u8]>> for SharedBytes {
    fn from(bytes: Arc<[u8]>) -> Self {
        let (address, length) = (pointer(&bytes), bytes.len());
        Self {
            owner: Owner::Slice(bytes),
            address,
            length,
        }
    }
}

impl From<Arc<Vec<u8>>> for SharedBytes {
    fn from(bytes: Arc<Vec<u8>>) -> Self {
        let (address, length) = (pointer(&bytes), bytes.len());
        Self {
            owner: Owner::Vec(bytes),
            address,
            length,
        }
    }
}

impl From<FrozenBuffer> for SharedBytes {
    /// Take over the frozen view's slot claim, without an allocation.
    fn from(frozen: FrozenBuffer) -> Self {
        let (slab, index, range) = frozen.into_claim();
        let slot = SlotClaim::new(slab, index);
        // SAFETY: the view's range is within its slot; the address derives
        // from the slot's own pointer, as a writer's would.
        let address = unsafe { slot.bytes().add(range.start) };
        Self::from_holder(Holder::Slot(slot), address, range.len())
    }
}

impl From<BufferSlice<FrozenBuffer>> for SharedBytes {
    /// Take over the view's slot claim, keeping its range, without an
    /// allocation.
    fn from(slice: BufferSlice<FrozenBuffer>) -> Self {
        let (start, length) = (slice.as_ref().as_ptr() as usize, slice.as_ref().len());
        let mut shared = Self::from(slice.into_inner());
        let offset = start - shared.address.0.as_ptr() as usize;
        shared.advance(offset);
        shared.length = length;
        shared
    }
}

impl Default for SharedBytes {
    fn default() -> Self {
        Self::from_static(&[])
    }
}

impl PartialEq for SharedBytes {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for SharedBytes {}

impl Hash for SharedBytes {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_slice().hash(state);
    }
}

macro_rules! symmetric_eq {
    ($($other:ty),*) => {
        $(
            impl PartialEq<$other> for SharedBytes {
                fn eq(&self, other: &$other) -> bool {
                    self.as_slice() == &other[..]
                }
            }
            impl PartialEq<SharedBytes> for $other {
                fn eq(&self, other: &SharedBytes) -> bool {
                    &self[..] == other.as_slice()
                }
            }
        )*
    };
}

symmetric_eq!([u8], &[u8], Vec<u8>);

impl<const N: usize> PartialEq<[u8; N]> for SharedBytes {
    fn eq(&self, other: &[u8; N]) -> bool {
        self.as_slice() == &other[..]
    }
}

impl<const N: usize> PartialEq<&[u8; N]> for SharedBytes {
    fn eq(&self, other: &&[u8; N]) -> bool {
        self.as_slice() == &other[..]
    }
}

impl<const N: usize> PartialEq<SharedBytes> for [u8; N] {
    fn eq(&self, other: &SharedBytes) -> bool {
        &self[..] == other.as_slice()
    }
}

impl fmt::Debug for SharedBytes {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("SharedBytes")
            .field(&self.as_slice())
            .finish()
    }
}
