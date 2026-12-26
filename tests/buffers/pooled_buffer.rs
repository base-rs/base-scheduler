// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// Splitting a pooled buffer: pieces shared off its front while it keeps
// writing after them in the same slot, which returns to the pool after its
// last holder.

use base_scheduler::{HeapBufferPool, OwnedBuffer, SharedBuffer};
use std::sync::{Arc, Barrier};

fn filled(pool: &HeapBufferPool) -> OwnedBuffer {
    let mut buffer = pool.try_acquire().unwrap();
    for (index, byte) in buffer.as_mut().iter_mut().enumerate() {
        *byte = index as u8;
    }
    buffer
}

#[test]
fn a_shared_piece_keeps_its_bytes_while_the_buffer_writes_after_it() {
    let pool = HeapBufferPool::new(1, 16).unwrap();
    let mut buffer = filled(&pool);
    let pointer = buffer.as_ref().as_ptr();
    let piece = buffer.split_to(4).share();
    assert_eq!(piece.as_ref(), [0, 1, 2, 3]);
    assert_eq!(piece.as_ref().as_ptr(), pointer);
    assert_eq!(buffer.len(), 12);
    assert_eq!(buffer.as_ref()[0], 4);
    buffer.as_mut().fill(9);
    assert_eq!(piece.as_ref(), [0, 1, 2, 3]);
    assert_eq!(buffer.as_ref(), [9; 12]);
    // A second split, and clones of pieces, hold the slot too.
    let second = buffer.split_to(2).share();
    let clone = second.clone();
    drop((buffer, piece, second));
    assert!(pool.try_acquire().is_none());
    assert_eq!(clone.as_ref(), [9; 2]);
    drop(clone);
    let whole = pool.try_acquire().unwrap();
    assert_eq!(whole.len(), 16);
    assert_eq!(whole.as_ref().as_ptr(), pointer);
}

#[test]
fn the_slot_returns_after_the_last_holder_whichever_drops_last() {
    let pool = HeapBufferPool::new(1, 8).unwrap();
    // The buffer first, then the piece.
    let mut buffer = filled(&pool);
    let piece = buffer.split_to(3);
    drop(buffer);
    assert!(pool.try_acquire().is_none());
    assert_eq!(piece.as_ref(), [0, 1, 2]);
    drop(piece);
    // The piece first, then the buffer.
    let mut buffer = pool.try_acquire().unwrap();
    let piece = buffer.split_to(3).share();
    drop(piece);
    assert!(pool.try_acquire().is_none());
    drop(buffer);
    assert!(pool.try_acquire().is_some());
}

#[test]
fn pieces_dropped_on_other_threads_return_the_slot() {
    let pool = HeapBufferPool::new(1, 64).unwrap();
    let mut buffer = filled(&pool);
    let pieces: Vec<SharedBuffer> = (0..4).map(|_| buffer.split_to(8).share()).collect();
    drop(buffer);
    let barrier = Arc::new(Barrier::new(pieces.len()));
    std::thread::scope(|scope| {
        for (index, piece) in pieces.into_iter().enumerate() {
            let barrier = barrier.clone();
            scope.spawn(move || {
                barrier.wait();
                let start = index as u8 * 8;
                assert!(piece.as_ref().iter().copied().eq(start..start + 8));
            });
        }
    });
    let mut buffer = pool.try_acquire().unwrap();
    buffer.as_mut().fill(1);
    assert_eq!(buffer.as_ref(), [1; 64]);
}

// Nothing joins the threads before the slot is acquired again and written,
// so only the release of its last holder orders the pieces' reads before
// the write.
#[test]
fn reacquiring_orders_after_remote_piece_reads_without_join() {
    for _ in 0..if cfg!(miri) { 8 } else { 2000 } {
        let pool = HeapBufferPool::new(1, 16).unwrap();
        let mut buffer = pool.try_acquire().unwrap();
        buffer.as_mut().fill(5);
        let piece = buffer.split_to(8).share();
        let clone = piece.clone();
        std::thread::scope(|scope| {
            let first = scope.spawn(move || {
                let again = clone.clone();
                let sum: u32 = again.as_ref().iter().copied().map(u32::from).sum();
                drop((again, clone));
                sum
            });
            let second = scope.spawn(move || {
                let part = piece.range(2..);
                let sum: u32 = part.as_ref().iter().copied().map(u32::from).sum();
                drop((part, piece));
                sum
            });
            // The buffer writes its own window while the pieces read theirs.
            buffer.as_mut().fill(6);
            drop(buffer);
            let mut again = loop {
                match pool.try_acquire() {
                    Some(buffer) => break buffer,
                    None => std::hint::spin_loop(),
                }
            };
            again.as_mut().fill(7);
            assert_eq!(first.join().unwrap(), 40);
            assert_eq!(second.join().unwrap(), 30);
            assert_eq!(again.as_ref(), [7; 16]);
        });
        assert!(pool.try_acquire().is_some());
    }
}

#[test]
fn a_split_buffer_and_its_pieces_outlive_the_pool() {
    let pool = HeapBufferPool::new(2, 8).unwrap();
    let mut buffer = filled(&pool);
    let piece = buffer.split_to(5).share();
    drop(pool);
    buffer.as_mut().fill(7);
    assert_eq!(piece.as_ref(), [0, 1, 2, 3, 4]);
    std::thread::spawn(move || drop(piece)).join().unwrap();
    assert_eq!(buffer.as_ref(), [7; 3]);
    drop(buffer);
}

#[test]
fn sharing_after_a_split_shares_the_rest() {
    let pool = HeapBufferPool::new(1, 8).unwrap();
    let mut buffer = filled(&pool);
    let front = buffer.split_to(2);
    buffer.truncate(4);
    let rest = buffer.share();
    assert_eq!(rest.as_ref(), [2, 3, 4, 5]);
    assert_eq!(rest.range(1..).as_ref(), [3, 4, 5]);
    drop(rest);
    assert!(pool.try_acquire().is_none());
    drop(front);
    // Sharing a buffer that never split shares the whole slot.
    let shared = pool.try_acquire().unwrap().share();
    assert_eq!(shared.as_ref().len(), 8);
    drop(shared);
    assert!(pool.try_acquire().is_some());
}

#[test]
fn splits_of_nothing_and_truncation_follow_the_window() {
    let pool = HeapBufferPool::new(1, 8).unwrap();
    let mut buffer = filled(&pool);
    let empty = buffer.split_to(0);
    assert!(empty.is_empty());
    assert_eq!(buffer.len(), 8);
    let front = buffer.split_to(3);
    assert_eq!(front.as_ref(), [0, 1, 2]);
    buffer.truncate(2);
    assert_eq!(buffer.as_ref(), [3, 4]);
    assert_eq!(buffer.tailroom(), 3);
    buffer.truncate(5);
    assert_eq!(buffer.as_ref(), [3, 4]);
}

#[test]
fn splitting_the_whole_window_leaves_the_buffer_empty() {
    let pool = HeapBufferPool::new(1, 8).unwrap();
    let mut buffer = filled(&pool);
    let whole = buffer.split_to(8).share();
    assert!(buffer.is_empty());
    let empty = buffer.split_to(0);
    assert!(empty.is_empty());
    assert_eq!(whole.as_ref(), [0, 1, 2, 3, 4, 5, 6, 7]);
    let part = whole.range(..);
    drop((whole, buffer, empty));
    assert!(pool.try_acquire().is_none());
    drop(part);
    assert!(pool.try_acquire().is_some());
}

#[test]
#[should_panic(expected = "split past the window")]
fn splitting_past_the_window_panics() {
    let pool = HeapBufferPool::new(1, 8).unwrap();
    let mut buffer = pool.try_acquire().unwrap();
    let _piece = buffer.split_to(2);
    let _ = buffer.split_to(7);
}

// A small xorshift generator, seeded per run.
struct Random(u64);

impl Random {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % bound.max(1) as u64) as usize
    }
}

// Random splits, writes, shares, clones, drops, advances and truncations
// against a model of the slot, checking every piece's bytes and that the slot
// returns at the end. Miri runs one seed, chosen with MIRI_SEED, which
// reaches the program only with `MIRIFLAGS=-Zmiri-env-forward=MIRI_SEED`.
#[test]
fn random_splits_keep_every_piece_intact() {
    let (steps, seeds) = if cfg!(miri) {
        let seed = std::env::var("MIRI_SEED").map_or(1, |seed| seed.parse().unwrap());
        (60, seed..=seed)
    } else {
        (400, 1..=64)
    };
    const SIZE: usize = 64;
    for seed in seeds {
        let mut random = Random(0x9e37_79b9_7f4a_7c15 ^ seed);
        let pool = HeapBufferPool::new(1, SIZE).unwrap();
        let mut buffer = pool.try_acquire().unwrap();
        // The slot's bytes, and where the buffer's window is in it.
        let mut slot = [0u8; SIZE];
        let (mut start, mut end) = (0, SIZE);
        let mut pieces: Vec<(SharedBuffer, Vec<u8>)> = Vec::new();
        let mut counter = 0u8;
        for _ in 0..steps {
            match random.below(6) {
                0 => {
                    let n = random.below(buffer.len() + 1);
                    let piece = buffer.split_to(n).share();
                    pieces.push((piece, slot[start..start + n].to_vec()));
                    start += n;
                }
                1 => {
                    for (offset, byte) in buffer.as_mut().iter_mut().enumerate() {
                        counter = counter.wrapping_add(1);
                        *byte = counter;
                        slot[start + offset] = counter;
                    }
                }
                2 if !pieces.is_empty() => {
                    let index = random.below(pieces.len());
                    pieces.swap_remove(index);
                }
                3 if !pieces.is_empty() => {
                    let (piece, expected) = &pieces[random.below(pieces.len())];
                    pieces.push((piece.clone(), expected.clone()));
                }
                4 => {
                    let n = random.below(buffer.len() + 1);
                    buffer.advance(n);
                    start += n;
                }
                5 => {
                    let length = random.below(buffer.len() + 2);
                    buffer.truncate(length);
                    end = end.min(start + length);
                }
                _ => {}
            }
            assert_eq!(buffer.as_ref(), &slot[start..end]);
            for (piece, expected) in &pieces {
                assert_eq!(piece.as_ref(), &expected[..]);
            }
        }
        drop(buffer);
        assert_eq!(pool.try_acquire().is_some(), pieces.is_empty());
        drop(pieces);
        assert!(pool.try_acquire().is_some());
    }
}
