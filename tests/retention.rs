// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! What a piece taken from a stream buffer keeps alive, counted by an
//! allocator: a small piece is copied, whether it was the buffer's own data
//! or a segment of its storage shared to keep data in order, so it never
//! holds the buffer's storage. The allocator counts the process's live bytes,
//! so this is its own test binary with one test, which runs the cases in
//! turn while nothing else in the binary allocates.

use base_scheduler::{HeapBufferPool, SharedBytes, StreamBuffer};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::atomic::{AtomicUsize, Ordering},
};

struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller's layout is passed on unchanged.
        let pointer = unsafe { System.alloc(layout) };
        LIVE.fetch_add(layout.size(), Ordering::Relaxed);
        pointer
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        // SAFETY: the pointer was allocated by `alloc` with this layout.
        unsafe { System.dealloc(pointer, layout) };
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

// The bytes a piece taken from `buffer` by `take` keeps alive once the buffer
// is dropped, with the piece's bytes checked.
fn kept(mut buffer: StreamBuffer, take: impl FnOnce(&mut StreamBuffer) -> SharedBytes) -> usize {
    let before = LIVE.load(Ordering::Relaxed);
    let piece = take(&mut buffer);
    drop(buffer);
    let kept = LIVE.load(Ordering::Relaxed).saturating_sub(before);
    assert!(piece.iter().all(|&byte| byte == 7));
    kept
}

fn a_small_piece_of_own_data_keeps_little_alive() {
    let mut buffer = StreamBuffer::new();
    buffer.reserve(1 << 20);
    buffer.extend(&[7; 10]);
    // Given data after the own data keeps it where it is.
    buffer.give(SharedBytes::from(vec![8; StreamBuffer::READ_SIZE]));
    let kept = kept(buffer, |buffer| buffer.take_front(10).unwrap());
    assert!(kept < 256, "{kept} bytes kept by 10");
}

fn a_small_piece_of_shared_own_data_keeps_little_alive() {
    let mut buffer = StreamBuffer::new();
    buffer.extend(&[7; 1]);
    buffer.give(SharedBytes::from(vec![8; StreamBuffer::READ_SIZE]));
    // Own data written after the given data shares the byte before it into
    // a segment of its own.
    buffer.extend(&[9; 4]);
    let kept = kept(buffer, |buffer| buffer.take_front(1).unwrap());
    assert!(kept < 256, "{kept} bytes kept by 1");
}

fn a_small_piece_taken_through_two_buffers_keeps_little_alive() {
    let before = LIVE.load(Ordering::Relaxed);
    let mut first = StreamBuffer::new();
    first.extend(&[7; 16 * 1024]);
    let whole = first.take_front(usize::MAX).unwrap();
    let mut second = StreamBuffer::new().with_threshold(0);
    second.give(whole);
    let mut third = StreamBuffer::new().with_threshold(0);
    third.give(second.take_front(10).unwrap());
    let piece = third.take_front(10).unwrap();
    drop((first, second, third));
    let kept = LIVE.load(Ordering::Relaxed).saturating_sub(before);
    assert_eq!(piece, [7; 10]);
    assert!(kept < 256, "{kept} bytes kept by 10");
}

fn a_small_pooled_piece_holds_no_slot() {
    let pool = HeapBufferPool::new(1, StreamBuffer::READ_SIZE).unwrap();
    let mut buffer = StreamBuffer::new().with_pool(pool.clone());
    buffer.extend(&[7; 3]);
    buffer.give(SharedBytes::from(vec![8; StreamBuffer::READ_SIZE]));
    buffer.extend(&[9; 4]);
    let piece = buffer.take_front(3).unwrap();
    drop(buffer);
    assert_eq!(piece, [7; 3]);
    assert!(pool.try_acquire().is_some(), "a 3-byte piece held the slot");
}

#[test]
fn small_pieces_keep_little_alive() {
    a_small_piece_of_own_data_keeps_little_alive();
    a_small_piece_of_shared_own_data_keeps_little_alive();
    a_small_piece_taken_through_two_buffers_keeps_little_alive();
    a_small_pooled_piece_holds_no_slot();
}
