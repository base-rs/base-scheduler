// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::IoBuf;
use std::{
    fmt,
    ops::{Bound, Deref, RangeBounds},
    sync::Arc,
};

/// Bytes shared without copying: an immutable handle, cheap to clone, which
/// many owners can hold at once, as a frozen string is shared.
///
/// A `Shared` is built without copying its bytes, from a `Vec<u8>`, which it
/// keeps behind an `Arc`, a static slice, an `Arc<[u8]>`, or any owner of
/// bytes behind an `Arc` with [`from_owner`](Self::from_owner). A
/// [`Buffer`](crate::Buffer) also hands out the data it holds as `Shared`
/// ranges of its own storage, without a copy. Its address and length are kept
/// beside its owner, so reading it does not depend on the owner's kind.
///
/// ```rust
/// use base_scheduler::Shared;
///
/// let shared = Shared::from(b"hello".to_vec());
/// let clone = shared.clone();
/// assert_eq!(&clone[..], b"hello");
/// assert_eq!(Shared::from_static(b"hello"), shared);
/// ```
#[derive(Clone)]
pub struct Shared {
    owner: Owner,
    address: Address,
    length: usize,
}

/// Whoever owns a `Shared`'s bytes. Moving the owner's handle does not move
/// the bytes, which are on the heap, inside an `Arc`'s allocation, or static,
/// and every owner is `Send` and `Sync`.
#[derive(Clone)]
enum Owner {
    Static,
    // A vector, or a buffer's storage. A buffer keeps writing its storage
    // after every range it shared, so a `Shared` reaches only its own range,
    // never the whole vector.
    Vec(Arc<Vec<u8>>),
    // Held only to keep the bytes alive, which are read through the address.
    Slice(#[allow(dead_code)] Arc<[u8]>),
    Any(#[allow(dead_code)] Arc<dyn AsRef<[u8]> + Send + Sync>),
}

/// The address of bytes an owner beside it keeps alive.
#[derive(Clone, Copy)]
struct Address(*const u8);

// SAFETY: an `Address` only refers to bytes that an owner beside it keeps
// alive and unchanged, and every such owner is `Send` and `Sync`, so the
// address may be sent and shared as the owner may.
unsafe impl Send for Address {}
// SAFETY: as for `Send`.
unsafe impl Sync for Address {}

impl Shared {
    /// Bytes that live for the program, as a static response's.
    pub const fn from_static(bytes: &'static [u8]) -> Self {
        Self {
            owner: Owner::Static,
            address: Address(bytes.as_ptr()),
            length: bytes.len(),
        }
    }

    /// Bytes an owner keeps, such as `Bytes`, a `String` or a pooled buffer,
    /// which every clone shares. The owner's bytes at this call are the ones
    /// shared, whatever it returns later.
    pub fn from_owner<T: AsRef<[u8]> + Send + Sync + 'static>(owner: Arc<T>) -> Self {
        let bytes = (*owner).as_ref();
        let (address, length) = (bytes.as_ptr(), bytes.len());
        Self {
            owner: Owner::Any(owner),
            address: Address(address),
            length,
        }
    }

    // A range of a buffer's storage, which the buffer no longer writes.
    pub(crate) fn from_storage(storage: Arc<Vec<u8>>, address: *const u8, length: usize) -> Self {
        Self {
            owner: Owner::Vec(storage),
            address: Address(address),
            length,
        }
    }

    /// The bytes.
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: the owner keeps these bytes alive and unchanged while it is
        // held, and moving its handle does not move them: a vector's bytes
        // are on the heap, an `Arc`'s are inside its allocation, and a static
        // slice's are static. A buffer sharing its storage writes it only
        // after the ranges it shared, or once no `Shared` holds it. An
        // owner's `as_ref` may return other bytes later, but the bytes it
        // returned stay valid while it lives, since they were reached through
        // a shared reference to a `Sync` value that nothing can mutate
        // meanwhile.
        unsafe { std::slice::from_raw_parts(self.address.0, self.length) }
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
        self.address = Address(unsafe { self.address.0.add(n) });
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
        let mut slice = self.clone();
        slice.advance(start);
        slice.length = end - start;
        slice
    }

    /// The bytes, mutable, when nothing else shares them and their owner is
    /// a vector: a buffer given a `Vec<u8>` changes it in place.
    pub fn as_mut_slice(&mut self) -> Option<&mut [u8]> {
        let Owner::Vec(vector) = &mut self.owner else {
            return None;
        };
        let vector = Arc::get_mut(vector)?;
        // The range's offset within the vector, from addresses into it.
        let offset = self.address.0 as usize - vector.as_ptr() as usize;
        // SAFETY: the range is within the vector, which nothing else holds.
        // The returned borrow and the address both derive from the vector's
        // own pointer, without a reference to its bytes, so reads through
        // the address stay valid after writes through the borrow.
        let address = unsafe { vector.as_mut_ptr().add(offset) };
        self.address = Address(address);
        Some(unsafe { std::slice::from_raw_parts_mut(address, self.length) })
    }

    /// Copy the bytes into an owned buffer, or take the vector when nothing
    /// else shares it and these are all its bytes.
    pub fn into_vec(self) -> Vec<u8> {
        if let Owner::Vec(vector) = &self.owner
            && self.address.0 == vector.as_ptr()
            && self.length == vector.len()
        {
            let vector = Arc::clone(vector);
            drop(self);
            // These are all the vector's bytes, so no buffer writes any of
            // them while it is shared.
            return Arc::try_unwrap(vector).unwrap_or_else(|vector| vector.as_slice().to_vec());
        }
        self.as_slice().to_vec()
    }
}

// SAFETY: every owner keeps the bytes at the address alive and unchanged while
// any `Shared` holds it, and moving a `Shared` moves only the owner's handle,
// not the bytes, so the exposed range is stable for an operation's whole
// duration.
unsafe impl IoBuf for Shared {}

impl Deref for Shared {
    type Target = [u8];
    #[inline]
    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl AsRef<[u8]> for Shared {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl From<Vec<u8>> for Shared {
    /// Keep the vector behind an `Arc`, without copying its bytes.
    fn from(bytes: Vec<u8>) -> Self {
        Self::from(Arc::new(bytes))
    }
}

impl From<&'static [u8]> for Shared {
    fn from(bytes: &'static [u8]) -> Self {
        Self::from_static(bytes)
    }
}

impl<const N: usize> From<&'static [u8; N]> for Shared {
    fn from(bytes: &'static [u8; N]) -> Self {
        Self::from_static(bytes)
    }
}

impl From<&'static str> for Shared {
    fn from(text: &'static str) -> Self {
        Self::from_static(text.as_bytes())
    }
}

impl From<String> for Shared {
    fn from(text: String) -> Self {
        Self::from(text.into_bytes())
    }
}

impl From<Arc<[u8]>> for Shared {
    fn from(bytes: Arc<[u8]>) -> Self {
        let (address, length) = (bytes.as_ptr(), bytes.len());
        Self {
            owner: Owner::Slice(bytes),
            address: Address(address),
            length,
        }
    }
}

impl From<Arc<Vec<u8>>> for Shared {
    fn from(bytes: Arc<Vec<u8>>) -> Self {
        let (address, length) = (bytes.as_ptr(), bytes.len());
        Self::from_storage(bytes, address, length)
    }
}

impl Default for Shared {
    fn default() -> Self {
        Self::from_static(&[])
    }
}

impl PartialEq for Shared {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for Shared {}

impl PartialEq<[u8]> for Shared {
    fn eq(&self, other: &[u8]) -> bool {
        self.as_slice() == other
    }
}

impl PartialEq<&[u8]> for Shared {
    fn eq(&self, other: &&[u8]) -> bool {
        self.as_slice() == *other
    }
}

impl<const N: usize> PartialEq<&[u8; N]> for Shared {
    fn eq(&self, other: &&[u8; N]) -> bool {
        self.as_slice() == &other[..]
    }
}

impl PartialEq<Vec<u8>> for Shared {
    fn eq(&self, other: &Vec<u8>) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl fmt::Debug for Shared {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("Shared")
            .field(&self.as_slice())
            .finish()
    }
}
