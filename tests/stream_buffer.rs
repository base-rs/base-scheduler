// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_scheduler::{IoBuf, IoBufMut, SharedBytes, StreamBuffer, StreamBufferLoan};
use std::panic::{AssertUnwindSafe, catch_unwind};

// Fill the buffer's spare room with `bytes`.
fn read(buffer: &mut StreamBuffer, bytes: &[u8]) {
    let spare = buffer.spare_up_to(bytes.len());
    spare[..bytes.len()].copy_from_slice(bytes);
    buffer.filled(bytes.len());
}

fn collect(buffer: &StreamBuffer) -> Vec<u8> {
    buffer.segments().flatten().copied().collect()
}

#[test]
fn reads_and_consumes_data_reusing_its_storage() {
    let mut buffer = StreamBuffer::default();
    assert!(buffer.is_empty());
    assert_eq!(buffer.capacity(), 0);
    assert_eq!(buffer.spare().len(), StreamBuffer::READ_SIZE);
    read(&mut buffer, b"hello");
    assert_eq!(buffer.data(), b"hello");
    assert_eq!(buffer.len(), 5);
    let address = buffer.data().as_ptr();
    buffer.advance(2);
    assert_eq!(buffer.data(), b"llo");
    buffer.advance(3);
    assert!(buffer.is_empty());
    // An emptied buffer reads at the front of its storage again.
    read(&mut buffer, b"again");
    assert_eq!(buffer.data().as_ptr(), address);
    assert_eq!(buffer.capacity(), StreamBuffer::READ_SIZE);
}

#[test]
fn a_new_buffer_allocates_what_its_first_read_needs() {
    let mut buffer = StreamBuffer::new();
    assert_eq!(buffer.spare_up_to(1024).len(), 1024);
    assert_eq!(buffer.capacity(), 1024);
    // At least one byte, so a read can progress.
    assert_eq!(StreamBuffer::new().spare_up_to(0).len(), 1);
}

#[test]
fn spare_room_moves_unread_data_to_the_front() {
    let mut buffer = StreamBuffer::with_read_size(16);
    read(&mut buffer, b"abcdefghijklmnop");
    buffer.advance(14);
    let address = buffer.data().as_ptr();
    assert_eq!(buffer.spare().len(), 16);
    assert_eq!(buffer.data(), b"op");
    assert_ne!(buffer.data().as_ptr(), address);
    assert_eq!(buffer.capacity(), 32);
}

#[test]
fn read_limits_cap_spare_room_without_changing_the_read_size() {
    let mut buffer = StreamBuffer::with_read_size(64);
    buffer.set_read_limit(0);
    assert_eq!(buffer.read_limit(), 0);
    assert!(buffer.spare().is_empty());
    buffer.set_read_limit(10);
    assert_eq!(buffer.spare().len(), 10);
    buffer.set_read_limit(usize::MAX);
    assert_eq!(buffer.spare().len(), 64);
    buffer.set_read_size(32);
    assert_eq!(buffer.spare().len(), 32);
}

#[test]
fn reserved_room_grows_and_empty_storage_shrinks_back() {
    let mut buffer = StreamBuffer::with_read_size(16);
    buffer.reserve(100);
    assert_eq!(buffer.spare().len(), 100);
    assert!(buffer.capacity() >= 100);
    // Reserving room that exists changes nothing.
    buffer.reserve(10);
    buffer.extend(&[1; 100]);
    // Clearing forgets the reservation and shrinks to the read size.
    buffer.clear();
    assert!(buffer.is_empty());
    assert_eq!(buffer.capacity(), 16);
    // Retained room survives emptying.
    buffer.retain(64);
    buffer.extend(&[1; 64]);
    buffer.advance(64);
    assert_eq!(buffer.capacity(), 64);
    buffer.extend(&[1; 200]);
    buffer.advance(200);
    assert_eq!(buffer.capacity(), 64);
}

#[test]
fn small_given_data_is_copied_and_large_data_kept() {
    let mut buffer = StreamBuffer::with_read_size(8);
    buffer.give(b"abc".to_vec());
    buffer.give_ref(&SharedBytes::from_static(b"de"));
    assert_eq!(buffer.data(), b"abcde");
    let large = SharedBytes::from(vec![7; 8]);
    buffer.give_ref(&large);
    // The own data before it became a segment, so the order holds.
    assert_eq!(buffer.data(), b"abcde");
    assert_eq!(buffer.segments().count(), 2);
    buffer.advance(5);
    assert_eq!(buffer.data().as_ptr(), large.as_ptr());
    // Small data after a segment is copied after it.
    buffer.give(SharedBytes::from_static(b"f"));
    buffer.give(Vec::new());
    assert_eq!(collect(&buffer), b"\x07\x07\x07\x07\x07\x07\x07\x07f");
    assert_eq!(buffer.len(), 9);
}

#[test]
fn small_data_without_room_grows_the_own_storage() {
    let mut buffer = StreamBuffer::with_read_size(4);
    buffer.give(SharedBytes::from_static(b"abc"));
    buffer.give(SharedBytes::from_static(b"def"));
    assert_eq!(buffer.data(), b"abcdef");
    // A threshold of 0 keeps every piece.
    let mut buffer = StreamBuffer::new().with_threshold(0);
    buffer.give(SharedBytes::from_static(b"a"));
    buffer.give(SharedBytes::from_static(b"b"));
    assert_eq!(buffer.segments().count(), 2);
}

#[test]
fn advancing_crosses_segments() {
    let mut buffer = StreamBuffer::new().with_threshold(0);
    read(&mut buffer, b"head");
    buffer.give(SharedBytes::from_static(b"body"));
    read(&mut buffer, b"tail");
    assert_eq!(collect(&buffer), b"headbodytail");
    buffer.advance(6);
    assert_eq!(buffer.data(), b"dy");
    buffer.advance(4);
    assert_eq!(buffer.data(), b"il");
    buffer.advance(2);
    assert!(buffer.is_empty());
    assert!(catch_unwind(AssertUnwindSafe(|| buffer.advance(1))).is_err());
    let mut buffer = StreamBuffer::from(SharedBytes::from_static(b"one"));
    assert!(catch_unwind(AssertUnwindSafe(|| buffer.advance(4))).is_err());
    buffer.advance(3);
    assert!(buffer.is_empty());
    // Advancing past every segment and the own data at once empties both.
    buffer.give(Vec::new());
    buffer.give(SharedBytes::from_static(b"two"));
    read(&mut buffer, b"three");
    buffer.advance(8);
    assert!(buffer.is_empty());
    read(&mut buffer, b"four");
    assert_eq!(buffer.data(), b"four");
}

#[test]
fn taken_data_is_the_data_whether_shared_or_copied() {
    for size in [1, 100, 1000, 10_000, StreamBuffer::READ_SIZE] {
        let mut buffer = StreamBuffer::new();
        let data: Vec<u8> = (0..size).map(|index| index as u8).collect();
        read(&mut buffer, &data);
        let front = buffer.take_front(size / 2 + 1).unwrap();
        // The buffer reads on without touching what was taken.
        buffer.advance(buffer.len());
        read(&mut buffer, &vec![0xff; size]);
        let rest = buffer.take_front(usize::MAX).unwrap();
        assert_eq!(front, data[..size / 2 + 1]);
        assert_eq!(rest, vec![0xff; size]);
        assert!(buffer.take_front(1).is_none());
        assert!(buffer.take_front(0).is_none());
    }
}

#[test]
fn every_kind_is_send_and_sync() {
    fn check<T: Send + Sync>() {}
    check::<StreamBuffer>();
    check::<SharedBytes>();
    check::<StreamBufferLoan>();
}

#[test]
fn taking_from_segments_splits_without_copying() {
    let mut buffer = StreamBuffer::new().with_threshold(0);
    let data = SharedBytes::from(b"0123456789".to_vec());
    buffer.give_ref(&data);
    let front = buffer.take_front(4).unwrap();
    assert_eq!(front, b"0123");
    assert_eq!(front.as_ptr(), data.as_ptr());
    let rest = buffer.take_front(100).unwrap();
    assert_eq!(rest, b"456789");
    assert!(buffer.is_empty());
}

#[test]
fn data_mut_is_contiguous() {
    let mut buffer = StreamBuffer::new();
    read(&mut buffer, b"abc");
    buffer.data_mut()[0] = b'A';
    assert_eq!(buffer.data(), b"Abc");
    // A single vector nothing else shares changes in place.
    let mut buffer = StreamBuffer::from(b"xyz".to_vec());
    let address = buffer.data().as_ptr();
    buffer.data_mut()[0] = b'X';
    assert_eq!(buffer.data(), b"Xyz");
    assert_eq!(buffer.data().as_ptr(), address);
    // Several segments, or shared ones, are gathered.
    let mut buffer = StreamBuffer::new().with_threshold(0);
    buffer.give(SharedBytes::from_static(b"ab"));
    read(&mut buffer, b"cd");
    assert_eq!(buffer.data_mut(), b"abcd");
    assert_eq!(buffer.segments().count(), 1);
    let mut buffer = StreamBuffer::from(SharedBytes::from_static(b"static"));
    buffer.data_mut()[0] = b'S';
    assert_eq!(buffer.data(), b"Static");
}

// An owned read, as a completion-based backend performs it.
fn owned_read<B: IoBufMut>(mut buffer: B, bytes: &[u8]) -> (usize, B) {
    buffer.as_mut()[..bytes.len()].copy_from_slice(bytes);
    (bytes.len(), buffer)
}

#[test]
fn lent_room_is_an_owned_buffer() {
    fn stable<B: IoBuf>(buffer: &B) -> *const u8 {
        buffer.as_ref().as_ptr()
    }
    let mut buffer = StreamBuffer::new();
    let lent = buffer.lend();
    let address = stable(&lent);
    let (n, lent) = owned_read(lent, b"owned");
    assert_eq!(stable(&lent), address);
    assert!(format!("{lent:?}").contains("StreamBufferLoan"));
    buffer.restore(lent, n);
    assert_eq!(buffer.data(), b"owned");
}

#[test]
fn panics_on_misuse() {
    assert!(catch_unwind(|| StreamBuffer::with_read_size(0)).is_err());
    assert!(catch_unwind(|| StreamBuffer::new().set_read_size(0)).is_err());
    assert!(
        catch_unwind(|| {
            let mut buffer = StreamBuffer::new();
            buffer.spare_up_to(1);
            buffer.filled(StreamBuffer::READ_SIZE + 1);
        })
        .is_err()
    );
}

#[test]
fn debug_shows_segments_and_own_data() {
    let mut buffer = StreamBuffer::new().with_threshold(0);
    buffer.give(SharedBytes::from_static(b"a"));
    read(&mut buffer, b"b");
    buffer.give(SharedBytes::from_static(b"c"));
    let debug = format!("{buffer:?}");
    assert!(debug.contains("front") && debug.contains("own") && debug.contains("back"));
    let _: fn(StreamBufferLoan) = drop;
}
