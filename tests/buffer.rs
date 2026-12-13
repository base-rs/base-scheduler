// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_scheduler::{Buffer, IoBuf, IoBufMut, Lent, Shared};
use std::panic::{AssertUnwindSafe, catch_unwind};

// Fill the buffer's spare room with `bytes`.
fn read(buffer: &mut Buffer, bytes: &[u8]) {
    let spare = buffer.spare_up_to(bytes.len());
    spare[..bytes.len()].copy_from_slice(bytes);
    buffer.filled(bytes.len());
}

fn collect(buffer: &Buffer) -> Vec<u8> {
    buffer.segments().flatten().copied().collect()
}

#[test]
fn reads_and_consumes_data_reusing_its_storage() {
    let mut buffer = Buffer::default();
    assert!(buffer.is_empty());
    assert_eq!(buffer.capacity(), 0);
    assert_eq!(buffer.spare().len(), Buffer::READ_SIZE);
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
    assert_eq!(buffer.capacity(), Buffer::READ_SIZE);
}

#[test]
fn a_new_buffer_allocates_what_its_first_read_needs() {
    let mut buffer = Buffer::new();
    assert_eq!(buffer.spare_up_to(1024).len(), 1024);
    assert_eq!(buffer.capacity(), 1024);
    // At least one byte, so a read can progress.
    assert_eq!(Buffer::new().spare_up_to(0).len(), 1);
}

#[test]
fn spare_room_moves_unread_data_to_the_front() {
    let mut buffer = Buffer::with_read_size(8);
    read(&mut buffer, b"abcdefgh");
    buffer.advance(6);
    let address = buffer.data().as_ptr();
    assert_eq!(buffer.spare().len(), 8);
    assert_eq!(buffer.data(), b"gh");
    assert_ne!(buffer.data().as_ptr(), address);
    assert_eq!(buffer.capacity(), 16);
}

#[test]
fn read_limits_cap_spare_room_without_changing_the_read_size() {
    let mut buffer = Buffer::with_read_size(64);
    buffer.set_read_limit(0);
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
    let mut buffer = Buffer::with_read_size(16);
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
    let mut buffer = Buffer::with_read_size(8);
    buffer.give(b"abc".to_vec());
    buffer.give_ref(&Shared::from_static(b"de"));
    assert_eq!(buffer.data(), b"abcde");
    let large = Shared::from(vec![7; 8]);
    buffer.give_ref(&large);
    // The own data before it became a segment, so the order holds.
    assert_eq!(buffer.data(), b"abcde");
    assert_eq!(buffer.segments().count(), 2);
    buffer.advance(5);
    assert_eq!(buffer.data().as_ptr(), large.as_ptr());
    // Small data after a segment is copied after it.
    buffer.give(Shared::from_static(b"f"));
    buffer.give(Vec::new());
    assert_eq!(collect(&buffer), b"\x07\x07\x07\x07\x07\x07\x07\x07f");
    assert_eq!(buffer.len(), 9);
}

#[test]
fn small_data_without_room_grows_the_own_storage() {
    let mut buffer = Buffer::with_read_size(4);
    buffer.give(Shared::from_static(b"abc"));
    buffer.give(Shared::from_static(b"def"));
    assert_eq!(buffer.data(), b"abcdef");
    // A threshold of 0 keeps every piece.
    let mut buffer = Buffer::new().with_threshold(0);
    buffer.give(Shared::from_static(b"a"));
    buffer.give(Shared::from_static(b"b"));
    assert_eq!(buffer.segments().count(), 2);
}

#[test]
fn advancing_crosses_segments() {
    let mut buffer = Buffer::new().with_threshold(0);
    read(&mut buffer, b"head");
    buffer.give(Shared::from_static(b"body"));
    read(&mut buffer, b"tail");
    assert_eq!(collect(&buffer), b"headbodytail");
    buffer.advance(6);
    assert_eq!(buffer.data(), b"dy");
    buffer.advance(4);
    assert_eq!(buffer.data(), b"il");
    buffer.advance(2);
    assert!(buffer.is_empty());
    assert!(catch_unwind(AssertUnwindSafe(|| buffer.advance(1))).is_err());
    let mut buffer = Buffer::from(Shared::from_static(b"one"));
    assert!(catch_unwind(AssertUnwindSafe(|| buffer.advance(4))).is_err());
    buffer.advance(3);
    assert!(buffer.is_empty());
    // Advancing past every segment and the own data at once empties both.
    buffer.give(Vec::new());
    buffer.give(Shared::from_static(b"two"));
    read(&mut buffer, b"three");
    buffer.advance(8);
    assert!(buffer.is_empty());
    read(&mut buffer, b"four");
    assert_eq!(buffer.data(), b"four");
}

#[test]
fn shared_data_is_not_overwritten() {
    let mut buffer = Buffer::with_read_size(8);
    read(&mut buffer, b"abcdefgh");
    let taken = buffer.take_front(5).unwrap();
    assert_eq!(taken, b"abcde");
    assert_eq!(buffer.data(), b"fgh");
    buffer.advance(3);
    // The buffer cannot reuse storage that is shared, so it moves on.
    read(&mut buffer, b"12345678");
    assert_eq!(taken, b"abcde");
    assert_eq!(buffer.data(), b"12345678");
    let second = buffer.take_front(usize::MAX).unwrap();
    assert!(buffer.is_empty());
    assert!(buffer.take_front(8).is_none());
    assert!(buffer.take_front(0).is_none());
    drop(second);
    // Once nothing else holds it, the storage is reused from its front.
    let capacity = buffer.capacity();
    read(&mut buffer, b"xy");
    assert_eq!(buffer.capacity(), capacity);
    assert_eq!(taken, b"abcde");
}

#[test]
fn shared_storage_is_reclaimed_once_released() {
    let mut buffer = Buffer::with_read_size(8);
    read(&mut buffer, b"abcd");
    let taken = buffer.take_front(2).unwrap();
    buffer.advance(2);
    drop(taken);
    // The storage is unique again, so it compacts and grows in place.
    read(&mut buffer, &[1; 8]);
    buffer.extend(&[2; 20]);
    assert_eq!(buffer.len(), 28);
    let first = buffer.take_front(28).unwrap();
    // Emptied while shared: the next read moves to new storage.
    read(&mut buffer, b"z");
    assert_eq!(first.len(), 28);
    drop(first);
}

#[test]
fn taking_from_segments_splits_without_copying() {
    let mut buffer = Buffer::new().with_threshold(0);
    let data = Shared::from(b"0123456789".to_vec());
    buffer.give_ref(&data);
    let front = buffer.take_front(4).unwrap();
    assert_eq!(front, b"0123");
    assert_eq!(front.as_ptr(), data.as_ptr());
    let rest = buffer.take_front(100).unwrap();
    assert_eq!(rest, b"456789");
    assert!(buffer.is_empty());
}

#[test]
fn a_large_storage_shared_when_emptied_is_released() {
    let mut buffer = Buffer::with_read_size(4);
    buffer.extend(&[1; 64]);
    let taken = buffer.take_front(64).unwrap();
    // Too large to keep, and shared: the buffer lets it go.
    assert_eq!(buffer.capacity(), 0);
    assert_eq!(taken.len(), 64);
}

#[test]
fn data_mut_is_contiguous() {
    let mut buffer = Buffer::new();
    read(&mut buffer, b"abc");
    buffer.data_mut()[0] = b'A';
    assert_eq!(buffer.data(), b"Abc");
    // A single vector nothing else shares changes in place.
    let mut buffer = Buffer::from(b"xyz".to_vec());
    let address = buffer.data().as_ptr();
    buffer.data_mut()[0] = b'X';
    assert_eq!(buffer.data(), b"Xyz");
    assert_eq!(buffer.data().as_ptr(), address);
    // Several segments, or shared ones, are gathered.
    let mut buffer = Buffer::new().with_threshold(0);
    buffer.give(Shared::from_static(b"ab"));
    read(&mut buffer, b"cd");
    assert_eq!(buffer.data_mut(), b"abcd");
    assert_eq!(buffer.segments().count(), 1);
    let mut buffer = Buffer::from(Shared::from_static(b"static"));
    buffer.data_mut()[0] = b'S';
    assert_eq!(buffer.data(), b"Static");
}

#[test]
fn spare_room_is_lent_and_restored_in_place() {
    let mut buffer = Buffer::with_read_size(8);
    read(&mut buffer, b"ab");
    let mut lent = buffer.lend();
    assert_eq!(lent.as_ref().len(), 8);
    lent.as_mut()[..3].copy_from_slice(b"cde");
    // The data stays readable meanwhile.
    assert_eq!(buffer.data(), b"ab");
    buffer.restore(lent, 3);
    assert_eq!(buffer.data(), b"abcde");
    let lent = buffer.lend_up_to(2);
    assert_eq!(lent.as_ref().len(), 2);
    assert!(catch_unwind(AssertUnwindSafe(|| buffer.restore(lent, 3))).is_err());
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
    let mut buffer = Buffer::new();
    let lent = buffer.lend();
    let address = stable(&lent);
    let (n, lent) = owned_read(lent, b"owned");
    assert_eq!(stable(&lent), address);
    assert!(format!("{lent:?}").contains("Lent"));
    buffer.restore(lent, n);
    assert_eq!(buffer.data(), b"owned");
}

#[test]
fn a_buffer_moves_on_from_room_lent_and_not_restored() {
    let mut buffer = Buffer::with_read_size(8);
    read(&mut buffer, b"ab");
    let lent = buffer.lend();
    // The buffer needs room while the read keeps its loan.
    buffer.extend(b"cd");
    let (n, lent) = owned_read(lent, b"ef");
    assert_eq!(buffer.data(), b"abcd");
    // Restoring after the buffer moved on copies.
    buffer.restore(lent, n);
    assert_eq!(buffer.data(), b"abcdef");
    // A second loan while the first is out takes other room.
    let first = buffer.lend();
    let second = buffer.lend();
    assert_ne!(first.as_ref().as_ptr(), second.as_ref().as_ptr());
    buffer.restore(second, 0);
    drop(first);
    // A dropped loan's storage is reused once nothing holds it.
    let lent = buffer.lend();
    drop(lent);
    read(&mut buffer, b"g");
    assert_eq!(buffer.data(), b"abcdefg");
    buffer.clear();
    let lent = buffer.lend();
    buffer.clear();
    buffer.set_read_limit(0);
    let empty = buffer.lend();
    assert!(empty.as_ref().is_empty());
    drop(lent);
}

#[test]
fn shared_data_moves_between_threads_while_the_buffer_writes() {
    let mut buffer = Buffer::with_read_size(64);
    read(&mut buffer, &[1; 32]);
    let taken = buffer.take_front(32).unwrap();
    let reader = std::thread::spawn(move || taken.iter().map(|&byte| byte as usize).sum::<usize>());
    read(&mut buffer, &[2; 32]);
    assert_eq!(reader.join().unwrap(), 32);
    let lent = buffer.lend_up_to(8);
    let writer = std::thread::spawn(move || owned_read(lent, &[3; 8]));
    assert_eq!(buffer.data(), &[2; 32]);
    let (n, lent) = writer.join().unwrap();
    buffer.restore(lent, n);
    assert_eq!(&buffer.data()[32..], &[3; 8]);
}

#[test]
fn panics_on_misuse() {
    assert!(catch_unwind(|| Buffer::with_read_size(0)).is_err());
    assert!(catch_unwind(|| Buffer::new().set_read_size(0)).is_err());
    assert!(
        catch_unwind(|| {
            let mut buffer = Buffer::new();
            buffer.spare_up_to(1);
            buffer.filled(Buffer::READ_SIZE + 1);
        })
        .is_err()
    );
}

#[test]
fn debug_shows_segments_and_own_data() {
    let mut buffer = Buffer::new().with_threshold(0);
    buffer.give(Shared::from_static(b"a"));
    read(&mut buffer, b"b");
    let debug = format!("{buffer:?}");
    assert!(debug.contains("segments") && debug.contains("own"));
    let _: fn(Lent) = drop;
}
