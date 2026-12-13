// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! What a piece taken from a stream buffer keeps alive, counted by an
//! allocator: a small piece is copied, whether it was the buffer's own data
//! or a segment of its storage shared to keep data in order, so it never
//! holds the buffer's storage. The allocator counts live bytes, so this is
//! its own test binary, and its cases run one at a time.

use base_scheduler::{HeapBufferPool, SharedBytes, StreamBuffer};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
// The cases share the count, so they run one at a time.
static SERIAL: Mutex<()> = Mutex::new(());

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

#[test]
fn a_small_piece_of_own_data_keeps_little_alive() {
    let _serial = SERIAL.lock().unwrap();
    let mut buffer = StreamBuffer::new();
    buffer.reserve(1 << 20);
    buffer.extend(&[7; 10]);
    // Given data after the own data keeps it where it is.
    buffer.give(SharedBytes::from(vec![8; StreamBuffer::READ_SIZE]));
    let kept = kept(buffer, |buffer| buffer.take_front(10).unwrap());
    assert!(kept < 256, "{kept} bytes kept by 10");
}

#[test]
fn a_small_piece_of_shared_own_data_keeps_little_alive() {
    let _serial = SERIAL.lock().unwrap();
    let mut buffer = StreamBuffer::new();
    buffer.extend(&[7; 1]);
    buffer.give(SharedBytes::from(vec![8; StreamBuffer::READ_SIZE]));
    // Own data written after the given data shares the byte before it into
    // a segment of its own.
    buffer.extend(&[9; 4]);
    let kept = kept(buffer, |buffer| buffer.take_front(1).unwrap());
    assert!(kept < 256, "{kept} bytes kept by 1");
}

#[test]
fn a_small_pooled_piece_holds_no_slot() {
    let _serial = SERIAL.lock().unwrap();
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
