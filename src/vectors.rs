// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The vectors a stream transfer passes to the system. Shared by this workspace's backends; not a stable interface.
//!
//! Linux and the BSDs, including macOS, define `IOV_MAX` as 1024 and fail a send or receive with more vectors (`EMSGSIZE`) rather than transferring a prefix. A stream transfer may be short, so it passes a window of the caller's ranges instead: leading empty ranges are skipped, so that the cap cannot hide nonempty storage and report a zero write or a false end of file, then at most [`STREAM_VECTOR_COUNT_LIMIT`] follow. Winsock has no such limit, but the cap is harmless there. A packet cannot be split, so packet transfers pass every range.

use crate::IoBufSequence;
use std::ops::{Deref, Range};

/// The most vectors one stream transfer passes to the system.
pub const STREAM_VECTOR_COUNT_LIMIT: usize = 1024;

/// The window of `count` ranges, whose lengths `length` reports, that a stream transfer passes.
pub fn stream_window(count: usize, length: impl Fn(usize) -> usize) -> Range<usize> {
    let start = (0..count)
        .find(|&index| length(index) != 0)
        .unwrap_or(count);
    start..count.min(start + STREAM_VECTOR_COUNT_LIMIT)
}

/// The window of borrowed ranges, such as `IoSlice` or `IoSliceMut`, that a stream transfer passes.
pub fn stream_range<T: Deref<Target = [u8]>>(buffers: &[T]) -> Range<usize> {
    stream_window(buffers.len(), |index| buffers[index].len())
}

/// The borrowed ranges a stream send passes.
pub fn stream_slices<T: Deref<Target = [u8]>>(buffers: &[T]) -> &[T] {
    &buffers[stream_range(buffers)]
}

/// The borrowed ranges a stream receive passes.
pub fn stream_slices_mut<T: Deref<Target = [u8]>>(buffers: &mut [T]) -> &mut [T] {
    let window = stream_range(buffers);
    &mut buffers[window]
}

/// The bytes a stream receive into borrowed ranges can fill, those of its window.
pub fn stream_capacity<T: Deref<Target = [u8]>>(buffers: &[T]) -> usize {
    buffers[stream_range(buffers)]
        .iter()
        .map(|buffer| buffer.len())
        .sum()
}

/// The window of an owned sequence that a stream transfer passes.
pub fn sequence_window<B: IoBufSequence + ?Sized>(buffers: &B) -> Range<usize> {
    stream_window(buffers.buffer_count(), |index| buffers.buffer(index).len())
}

/// The bytes a stream receive into an owned sequence can fill, those of its window.
pub fn sequence_capacity<B: IoBufSequence + ?Sized>(buffers: &B) -> usize {
    sequence_window(buffers)
        .map(|index| buffers.buffer(index).len())
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{IoSlice, IoSliceMut};

    #[test]
    fn windows_skip_leading_empty_ranges_and_cap_the_vector_count() {
        let window = |empty: usize, full: usize| {
            let lengths = [vec![0; empty], vec![1; full]].concat();
            stream_window(lengths.len(), |index| lengths[index])
        };
        assert_eq!(window(0, 0), 0..0);
        assert_eq!(window(3, 0), 3..3);
        assert_eq!(window(2, 5), 2..7);
        assert_eq!(window(1100, 2000), 1100..1100 + STREAM_VECTOR_COUNT_LIMIT);
        let bytes = [1, 2];
        let slices = [IoSlice::new(&[]), IoSlice::new(&bytes), IoSlice::new(&[])];
        assert_eq!(stream_range(&slices), 1..3);
        assert_eq!(stream_slices(&slices).len(), 2);
        let mut storage = vec![[0u8; 2]; STREAM_VECTOR_COUNT_LIMIT + 1];
        let mut slices: Vec<IoSliceMut<'_>> = std::iter::once(IoSliceMut::new(&mut []))
            .chain(storage.iter_mut().map(|bytes| IoSliceMut::new(bytes)))
            .collect();
        assert_eq!(stream_capacity(&slices), 2 * STREAM_VECTOR_COUNT_LIMIT);
        assert_eq!(
            stream_slices_mut(&mut slices).len(),
            STREAM_VECTOR_COUNT_LIMIT
        );
        let ranges = [vec![], vec![1; 3], vec![]];
        assert_eq!(sequence_window(&ranges), 1..3);
        assert_eq!(sequence_capacity(&ranges), 3);
    }
}
