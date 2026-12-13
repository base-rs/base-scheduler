// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Sharing, reclaiming, lending and pooled storage, with sizes derived from
//! the private rule for sharing or copying taken pieces, and adversarial
//! cases run under Miri.

use super::{SHARE_DIVISOR, SHARE_FLOOR, StreamBuffer};
use crate::{HeapBufferPool, IoBufMut, SharedBytes, StreamBufferLoan};
use std::panic::{AssertUnwindSafe, catch_unwind};

// A read size whose half is the shortest piece shared from a full storage.
const R: usize = if SHARE_FLOOR * SHARE_DIVISOR > 16 {
    SHARE_FLOOR * SHARE_DIVISOR
} else {
    16
};
// The shortest piece of an `R`-byte storage that is shared.
const SHARED: usize = R.div_ceil(SHARE_DIVISOR);

fn read(buffer: &mut StreamBuffer, mut bytes: &[u8]) {
    while !bytes.is_empty() {
        let spare = buffer.spare_up_to(bytes.len());
        let n = spare.len().min(bytes.len());
        spare[..n].copy_from_slice(&bytes[..n]);
        buffer.filled(n);
        bytes = &bytes[n..];
    }
}

// Whether `piece` shares the buffer's storage, rather than being a copy.
fn shares(buffer: &StreamBuffer, piece: &SharedBytes) -> bool {
    let start = buffer.base.0.as_ptr() as usize;
    let address = piece.as_ptr() as usize;
    address >= start && address < start + buffer.capacity
}

#[test]
fn long_pieces_share_and_short_ones_copy() {
    let mut buffer = StreamBuffer::with_read_size(R);
    read(&mut buffer, &vec![1; R]);
    let short = buffer.take_front(SHARED - 1).unwrap();
    assert!(!shares(&buffer, &short));
    let long = buffer.take_front(SHARED).unwrap();
    assert!(shares(&buffer, &long));
    // A copied piece leaves the storage reusable at once.
    let mut buffer = StreamBuffer::with_read_size(R);
    read(&mut buffer, &vec![2; R]);
    let address = buffer.data().as_ptr();
    let copied = buffer.take_front(SHARE_FLOOR - 1).unwrap();
    buffer.advance(buffer.len());
    read(&mut buffer, b"x");
    assert_eq!(buffer.data().as_ptr(), address);
    assert_eq!(copied, vec![2; SHARE_FLOOR - 1]);
    // A piece above the floor but a small fraction of its storage copies.
    let mut buffer = StreamBuffer::with_read_size(R * 4);
    read(&mut buffer, &vec![3; R * 4]);
    let piece = buffer.take_front(SHARED).unwrap();
    assert!(!shares(&buffer, &piece));
}

// Writing nothing after a given segment, or offering no room, leaves the own
// data unshared.
#[test]
fn empty_writes_after_given_data_share_nothing() {
    let mut buffer = StreamBuffer::with_read_size(R);
    read(&mut buffer, b"head");
    buffer.give(SharedBytes::from(vec![1; R]));
    buffer.extend(&[]);
    buffer.set_read_limit(0);
    assert!(buffer.spare().is_empty());
    assert_eq!(buffer.lend().as_ref().len(), 0);
    assert_eq!(buffer.shared_end, 0);
    assert_eq!(buffer.segments().count(), 2);
}

// Restoring nothing after a given segment shares nothing, and still ends the
// loan in place.
#[test]
fn restoring_nothing_after_given_data_shares_nothing() {
    let mut buffer = StreamBuffer::with_read_size(R);
    read(&mut buffer, b"head");
    let loan = buffer.lend();
    buffer.give(SharedBytes::from(vec![1; R]));
    buffer.restore(loan, 0);
    assert_eq!(buffer.shared_end, 0);
    assert!(buffer.lent.is_none());
    assert_eq!(buffer.segments().count(), 2);
    // Writing after the given data then shares the head, as it must.
    read(&mut buffer, b"tail");
    let data: Vec<u8> = buffer.segments().flatten().copied().collect();
    let mut expected = b"head".to_vec();
    expected.extend(vec![1; R]);
    expected.extend(b"tail");
    assert_eq!(data, expected);
}

// A small piece copied into a block of its own moves through further
// buffers without another copy, while a small part of a large storage given
// on is still copied.
#[test]
fn a_copied_piece_moves_on_without_another_copy() {
    // Every length, including those below a block's 8-byte rounding.
    for length in 1..=10 {
        let mut first = StreamBuffer::with_read_size(R);
        read(&mut first, &vec![4; length]);
        let piece = first.take_front(length).unwrap();
        assert!(!shares(&first, &piece));
        let address = piece.as_ptr();
        let mut second = StreamBuffer::new().with_threshold(0);
        second.give(piece);
        let mut third = StreamBuffer::new().with_threshold(0);
        third.give(second.take_front(usize::MAX).unwrap());
        let moved = third.take_front(usize::MAX).unwrap();
        assert_eq!(moved.as_ptr(), address, "{length} bytes copied again");
        assert_eq!(moved, vec![4; length]);
    }
    // Ten bytes of a shared storage of R bytes are copied when taken.
    let mut source = StreamBuffer::with_read_size(R);
    read(&mut source, &vec![5; R]);
    let whole = source.take_front(R).unwrap();
    let mut next = StreamBuffer::new().with_threshold(0);
    next.give(whole.clone());
    let small = next.take_front(10).unwrap();
    assert!(small.as_ptr() != whole.as_ptr());
    // The rest, at least half of the storage, is shared.
    let rest = next.take_front(usize::MAX).unwrap();
    assert_eq!(rest.as_ptr(), whole[10..].as_ptr());
}

#[test]
fn shared_data_is_not_overwritten_and_storage_is_reclaimed() {
    let mut buffer = StreamBuffer::with_read_size(R);
    read(&mut buffer, &vec![1; R]);
    let taken = buffer.take_front(SHARED).unwrap();
    buffer.advance(buffer.len());
    // The buffer cannot reuse storage that is shared, so it moves on.
    read(&mut buffer, &vec![2; R]);
    assert_eq!(taken, vec![1; SHARED]);
    let second = buffer.take_front(usize::MAX).unwrap();
    assert!(buffer.is_empty());
    drop(second);
    // Once nothing else holds it, the storage is reused from its front.
    let capacity = buffer.capacity();
    read(&mut buffer, b"xy");
    assert_eq!(buffer.capacity(), capacity);
    assert_eq!(taken, vec![1; SHARED]);
}

#[test]
fn unique_storage_compacts_and_grows_in_place_once_released() {
    let mut buffer = StreamBuffer::with_read_size(R);
    read(&mut buffer, &vec![1; R]);
    let taken = buffer.take_front(SHARED).unwrap();
    buffer.advance(1);
    drop(taken);
    // Unique again: the data moves to the front and the block grows.
    read(&mut buffer, &vec![2; R]);
    buffer.extend(&vec![3; R]);
    assert_eq!(buffer.len(), R - SHARED - 1 + 2 * R);
    let first = buffer.take_front(usize::MAX).unwrap();
    // Emptied while shared, and large: the buffer lets its storage go.
    assert_eq!(buffer.capacity(), 0);
    read(&mut buffer, b"z");
    assert_eq!(first.len(), R - SHARED - 1 + 2 * R);
}

#[test]
fn shared_dropped_on_another_thread_then_reclaimed() {
    let mut buffer = StreamBuffer::with_read_size(R);
    read(&mut buffer, &vec![1; R]);
    let taken = buffer.take_front(R).unwrap();
    let reader = std::thread::spawn(move || {
        let sum: usize = taken.iter().map(|&byte| byte as usize).sum();
        drop(taken);
        sum
    });
    assert_eq!(reader.join().unwrap(), R);
    read(&mut buffer, &vec![2; R]);
    assert_eq!(buffer.data(), &vec![2; R][..]);
}

#[test]
fn a_reader_races_the_buffer_reclaiming() {
    for _ in 0..3 {
        let mut buffer = StreamBuffer::with_read_size(R);
        read(&mut buffer, &vec![1; R]);
        let taken = buffer.take_front(R).unwrap();
        let clone = taken.clone();
        let reader = std::thread::spawn(move || {
            let first = clone[0];
            drop(clone);
            first
        });
        drop(taken);
        // The buffer may reclaim as soon as the other thread's drop lands.
        for byte in 0..4 {
            read(&mut buffer, &vec![byte; R]);
            buffer.advance(R);
        }
        assert_eq!(reader.join().unwrap(), 1);
    }
}

#[test]
fn ranges_of_buffer_storage_are_mutable_and_taken_only_when_unique() {
    let mut buffer = StreamBuffer::with_read_size(R);
    read(&mut buffer, &vec![b'a'; R]);
    let mut front = buffer.take_front(SHARED).unwrap();
    let rest = buffer.take_front(usize::MAX).unwrap();
    assert!(front.as_mut_slice().is_none());
    drop(buffer);
    // `rest` still holds the block.
    assert!(front.as_mut_slice().is_none());
    drop(rest);
    front.as_mut_slice().unwrap()[0] = b'X';
    assert_eq!(front[0], b'X');
    assert_eq!(front.clone().into_vec().len(), SHARED);
}

#[test]
fn data_mut_while_lent() {
    let mut buffer = StreamBuffer::with_read_size(R);
    read(&mut buffer, b"ab");
    buffer.give(SharedBytes::from(vec![9; R]));
    buffer.advance(R + 2);
    read(&mut buffer, b"cd");
    buffer.give(SharedBytes::from(vec![7; R]));
    let loan = buffer.lend();
    buffer.advance(2);
    buffer.data_mut()[0] = 1;
    drop(loan);
    assert_eq!(buffer.data()[0], 1);
}

#[test]
fn a_loan_dropped_on_another_thread_is_reclaimed() {
    let mut buffer = StreamBuffer::with_read_size(R);
    read(&mut buffer, b"ab");
    let loan = buffer.lend();
    std::thread::spawn(move || {
        let mut loan = loan;
        loan.as_mut()[0] = 1;
    })
    .join()
    .unwrap();
    read(&mut buffer, &vec![b'c'; R]);
    assert_eq!(&buffer.data()[..3], b"abc");
}

#[test]
fn a_loan_outlives_its_buffer() {
    let mut buffer = StreamBuffer::with_read_size(R);
    let mut loan = buffer.lend();
    drop(buffer);
    loan.as_mut().fill(3);
    assert_eq!(loan.as_ref(), &vec![3; R][..]);
}

#[test]
fn a_loan_restored_into_another_buffer_is_copied() {
    let mut first = StreamBuffer::with_read_size(R);
    let mut second = StreamBuffer::with_read_size(R);
    let mut loan = first.lend();
    loan.as_mut()[..2].copy_from_slice(b"xy");
    let other = second.lend();
    second.restore(loan, 2);
    assert_eq!(second.data(), b"xy");
    drop(other);
    first.restore(second.lend(), 0);
    assert!(first.is_empty());
}

#[test]
fn an_empty_loan_holds_no_storage() {
    let mut buffer = StreamBuffer::new();
    buffer.set_read_limit(0);
    let loan = buffer.lend();
    assert!(loan.as_ref().is_empty());
    assert_eq!(buffer.capacity(), 0);
    buffer.restore(loan, 0);
    assert_eq!(buffer.capacity(), 0);
}

// An owned read, as a completion-based backend performs it.
fn owned_read<B: IoBufMut>(mut buffer: B, bytes: &[u8]) -> (usize, B) {
    buffer.as_mut()[..bytes.len()].copy_from_slice(bytes);
    (bytes.len(), buffer)
}

#[test]
fn loans_restore_in_place_and_copy_once_the_buffer_moved_on() {
    let mut buffer = StreamBuffer::with_read_size(8);
    read(&mut buffer, b"ab");
    let loan = buffer.lend();
    let address = loan.as_ref().as_ptr();
    let (n, loan) = owned_read(loan, b"cde");
    assert_eq!(buffer.data(), b"ab");
    buffer.restore(loan, n);
    assert_eq!(buffer.data(), b"abcde");
    assert_eq!(buffer.data()[2..].as_ptr(), address);
    // The buffer needs room while the read keeps its loan.
    let loan = buffer.lend();
    buffer.extend(b"fg");
    let (n, loan) = owned_read(loan, b"hi");
    buffer.restore(loan, n);
    assert_eq!(buffer.data(), b"abcdefghi");
    // A second loan while the first is out takes other room.
    let first = buffer.lend();
    let second = buffer.lend();
    assert_ne!(first.as_ref().as_ptr(), second.as_ref().as_ptr());
    buffer.restore(second, 0);
    drop(first);
    let loan = buffer.lend_up_to(2);
    assert_eq!(loan.as_ref().len(), 2);
    assert!(catch_unwind(AssertUnwindSafe(|| buffer.restore(loan, 3))).is_err());
}

#[test]
fn pooled_storage_comes_from_the_pool_and_returns_when_cleared() {
    let pool = HeapBufferPool::new(1, R).unwrap();
    let mut buffer = StreamBuffer::with_read_size(R).with_pool(pool.clone());
    read(&mut buffer, &vec![1; R]);
    assert_eq!(buffer.capacity(), R);
    assert!(pool.try_acquire().is_none());
    // A shared front keeps the slot while the buffer writes after it.
    let front = buffer.take_front(SHARED).unwrap();
    assert!(shares(&buffer, &front));
    buffer.advance(buffer.len());
    read(&mut buffer, b"more");
    buffer.clear();
    assert!(pool.try_acquire().is_none());
    assert_eq!(front, vec![1; SHARED]);
    drop(front);
    // The last holder returns the slot.
    drop(pool.try_acquire().unwrap());
    // The pool exhausted, the buffer allocates from the heap instead.
    let lease = pool.try_acquire().unwrap();
    read(&mut buffer, b"heap");
    assert_eq!(buffer.data(), b"heap");
    buffer.clear();
    drop(lease);
    // Room larger than a slot comes from the heap too.
    buffer.reserve(R * 2);
    assert!(buffer.capacity() >= R * 2);
    drop(buffer);
}

#[test]
fn pooled_storage_is_reclaimed_from_other_threads_and_moves_on_to_the_heap() {
    let pool = HeapBufferPool::new(2, R).unwrap();
    let mut buffer = StreamBuffer::with_read_size(R).with_pool(pool.clone());
    read(&mut buffer, &vec![1; R]);
    let taken = buffer.take_front(R).unwrap();
    let reader = std::thread::spawn(move || taken.iter().filter(|&&byte| byte == 1).count());
    assert_eq!(reader.join().unwrap(), R);
    // Unique again: the slot is reused in place.
    read(&mut buffer, &vec![2; R]);
    let address = buffer.data().as_ptr();
    let taken = buffer.take_front(R).unwrap();
    // Shared: the buffer moves on to the second slot.
    read(&mut buffer, &vec![3; R]);
    assert_ne!(buffer.data().as_ptr(), address);
    // A slot cannot grow, so more room moves the data to the heap.
    buffer.extend(&vec![4; R]);
    assert_eq!(buffer.len(), 2 * R);
    drop(taken);
    let loan = buffer.lend();
    buffer.clear();
    drop(loan);
    // A loan of pooled room restored after the buffer moved to the heap.
    let mut buffer = StreamBuffer::with_read_size(R).with_pool(pool);
    let (n, loan) = owned_read(buffer.lend(), b"slot");
    buffer.reserve(R * 2);
    buffer.restore(loan, n);
    assert_eq!(buffer.data(), b"slot");
}

#[test]
fn a_slot_larger_than_twice_the_read_size_is_kept_when_emptied() {
    let pool = HeapBufferPool::new(1, 4 * R).unwrap();
    let mut buffer = StreamBuffer::with_read_size(R).with_pool(pool.clone());
    read(&mut buffer, &vec![1; R]);
    assert_eq!(buffer.capacity(), 4 * R);
    let address = buffer.data().as_ptr();
    // Emptied past twice its read size, the buffer keeps the slot, which
    // cannot shrink, and reads into it again from its start.
    buffer.advance(R);
    assert_eq!(buffer.capacity(), 4 * R);
    assert!(pool.try_acquire().is_none());
    read(&mut buffer, b"again");
    assert_eq!(buffer.data(), b"again");
    assert_eq!(buffer.data().as_ptr(), address);
}

// Storage too large for a block fails before the block is touched, so the
// buffer keeps its data and frees its storage once.
#[test]
fn growth_too_large_for_a_block_panics_and_leaves_the_buffer_whole() {
    let mut buffer = StreamBuffer::new();
    buffer.extend(b"x");
    assert!(catch_unwind(AssertUnwindSafe(|| buffer.reserve(1 << 40))).is_err());
    assert_eq!(buffer.data(), b"x");
    buffer.set_read_size(usize::MAX / 2);
    assert!(catch_unwind(AssertUnwindSafe(|| buffer.spare().len())).is_err());
    assert_eq!(buffer.data(), b"x");
    buffer.set_read_size(R);
    read(&mut buffer, b"y");
    assert_eq!(buffer.data(), b"xy");
}

// Data given after the own data follows it without sharing it; own data
// written after the given data shares what came before into a segment.
#[test]
fn given_data_follows_own_data_until_own_data_is_written_after_it() {
    let mut buffer = StreamBuffer::with_read_size(R);
    read(&mut buffer, b"head");
    let body = SharedBytes::from(vec![1; R]);
    buffer.give(body.clone());
    // Room offered before the given data is no longer after the data.
    assert!(catch_unwind(AssertUnwindSafe(|| buffer.filled(1))).is_err());
    assert_eq!(buffer.data(), b"head");
    assert_eq!(buffer.segments().count(), 2);
    assert_eq!(buffer.shared_end, 0);
    buffer.advance(4);
    assert_eq!(buffer.data().as_ptr(), body.as_ptr());
    // The given data alone, after the own data emptied, is changed in place
    // only when unshared.
    assert!(buffer.data_mut().as_ptr() != body.as_ptr());
    buffer.clear();
    read(&mut buffer, b"a");
    buffer.give(SharedBytes::from(vec![2; R]));
    buffer.give(SharedBytes::from(vec![3; R]));
    read(&mut buffer, b"z");
    let parts: Vec<usize> = buffer.segments().map(<[u8]>::len).collect();
    assert_eq!(parts, [1, R, R, 1]);
    assert!(buffer.shared_end > 0);
    // Taking hands out the shared byte as a copy, and given data as it is.
    let first = buffer.take_front(usize::MAX).unwrap();
    assert!(!shares(&buffer, &first));
    assert_eq!(first, [b'a']);
    assert_eq!(buffer.take_front(usize::MAX).unwrap(), vec![2; R]);
    buffer.advance(R + 1);
    assert!(buffer.is_empty());
    drop(first);
    // Emptied, with nothing else holding it, the storage is reused from its
    // start.
    assert_eq!(buffer.shared_end, 0);
    assert_eq!(buffer.head, 0);
}

// A buffer whose only data is given after emptied own data takes its front
// from the given data; a loan restored after data was given follows it.
#[test]
fn given_data_after_emptied_own_data_and_loans_stay_in_order() {
    let mut buffer = StreamBuffer::with_read_size(R);
    read(&mut buffer, b"ab");
    buffer.give(SharedBytes::from(vec![5; R]));
    buffer.advance(2);
    assert_eq!(buffer.data(), &vec![5; R][..]);
    let unique = buffer.data_mut().as_ptr();
    assert_eq!(buffer.data().as_ptr(), unique);
    assert_eq!(buffer.take_front(R).unwrap(), vec![5; R]);
    read(&mut buffer, b"cd");
    let loan = buffer.lend();
    buffer.give(SharedBytes::from(vec![6; R]));
    let (n, loan) = owned_read(loan, b"ef");
    buffer.restore(loan, n);
    let data: Vec<u8> = buffer.segments().flatten().copied().collect();
    let mut expected = b"cd".to_vec();
    expected.extend(vec![6; R]);
    expected.extend(b"ef");
    assert_eq!(data, expected);
}

#[test]
fn frozen_pool_views_become_shared_bytes_without_an_allocation() {
    let pool = HeapBufferPool::new(1, 8).unwrap();
    let mut lease = pool.try_acquire().unwrap();
    lease.as_mut().copy_from_slice(b"abcdefgh");
    let frozen = lease.freeze();
    let view = frozen.view(2..5);
    let whole = SharedBytes::from(frozen);
    let part = SharedBytes::from(view);
    assert_eq!(whole, b"abcdefgh");
    assert_eq!(part, b"cde");
    let mut clone = part.clone();
    assert!(clone.as_mut_slice().is_none());
    drop((whole, part));
    clone.as_mut_slice().unwrap()[0] = b'C';
    assert_eq!(clone, b"Cde");
    assert!(pool.try_acquire().is_none());
    drop(clone);
    assert!(pool.try_acquire().is_some());
}

// A small xorshift generator, seeded per run.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: usize) -> usize {
        (self.next() % bound as u64) as usize
    }
}

// Random operations against a model of the data, checking that the data,
// every kept piece and every loan's room stay intact.
fn model_check(seed: u64, steps: usize, pool: Option<HeapBufferPool>) {
    let mut random = Random(seed);
    let mut buffer = StreamBuffer::with_read_size(R);
    if let Some(pool) = pool {
        buffer = buffer.with_pool(pool);
    }
    let mut model: Vec<u8> = Vec::new();
    let mut held: Vec<(SharedBytes, Vec<u8>)> = Vec::new();
    let mut loans: Vec<StreamBufferLoan> = Vec::new();
    let mut counter = 0u8;
    let mut fresh = |n: usize| -> Vec<u8> {
        (0..n)
            .map(|_| {
                counter = counter.wrapping_add(1);
                counter
            })
            .collect()
    };
    for _ in 0..steps {
        match random.below(13) {
            0 => {
                let data = fresh(random.below(2 * R));
                read(&mut buffer, &data);
                model.extend(&data);
            }
            1 => {
                let data = fresh(random.below(2 * R));
                buffer.give(data.clone());
                model.extend(&data);
            }
            2 => {
                let limit = random.below(2 * R);
                if let Some(piece) = buffer.take_front(limit) {
                    let expected: Vec<u8> = model.drain(..piece.len()).collect();
                    assert_eq!(piece, expected);
                    held.push((piece, expected));
                }
            }
            3 => {
                let n = random.below(model.len() + 1);
                buffer.advance(n);
                model.drain(..n);
            }
            4 => {
                if !held.is_empty() {
                    let index = random.below(held.len());
                    held.swap_remove(index);
                }
            }
            5 => {
                let mut loan = buffer.lend();
                let n = random.below(loan.as_ref().len() + 1);
                let data = fresh(n);
                loan.as_mut()[..n].copy_from_slice(&data);
                if random.below(3) == 0 {
                    loans.push(loan);
                } else {
                    buffer.restore(loan, n);
                    model.extend(&data);
                }
            }
            6 => {
                if let Some(loan) = loans.pop() {
                    if random.below(2) == 0 {
                        drop(loan);
                    } else {
                        let n = loan.as_ref().len().min(3);
                        let data = loan.as_ref()[..n].to_vec();
                        buffer.restore(loan, n);
                        model.extend(&data);
                    }
                }
            }
            7 => {
                let data = buffer.data_mut();
                assert_eq!(data, &model[..]);
                if !data.is_empty() {
                    data[0] = 0;
                    model[0] = 0;
                }
            }
            8 => {
                if random.below(5) == 0 {
                    buffer.clear();
                    model.clear();
                }
            }
            9 => buffer.reserve(random.below(3 * R)),
            // A piece of stream buffer storage given back, which taking
            // splits and copies or shares by the rule.
            12 => {
                if !held.is_empty() {
                    let (piece, expected) = &held[random.below(held.len())];
                    buffer.give(piece.clone());
                    model.extend(expected);
                }
            }
            10 => {
                let data = fresh(random.below(8));
                buffer.give_ref(&SharedBytes::from(data.clone()));
                model.extend(&data);
            }
            _ => {
                let data = fresh(random.below(R / 2));
                buffer.extend(&data);
                model.extend(&data);
            }
        }
        let all: Vec<u8> = buffer.segments().flatten().copied().collect();
        assert_eq!(all, model);
        assert!(model.starts_with(buffer.data()));
        assert_eq!(buffer.data().is_empty(), model.is_empty());
        assert_eq!(buffer.len(), model.len());
        for (piece, expected) in &held {
            assert_eq!(piece, expected);
        }
        for loan in &mut loans {
            loan.as_mut().fill(0xee);
        }
    }
}

// Miri runs one seed of fewer steps, chosen with MIRI_SEED, so that many
// seeds run as separate processes. Miri isolates the program from the
// environment, so the variable reaches it only with
// `MIRIFLAGS=-Zmiri-env-forward=MIRI_SEED`; without it, every run is seed 1.
#[cfg(miri)]
fn runs() -> (usize, std::ops::RangeInclusive<u64>) {
    let seed = std::env::var("MIRI_SEED").map_or(1, |seed| seed.parse().unwrap());
    (120, seed..=seed)
}

#[cfg(not(miri))]
fn runs() -> (usize, std::ops::RangeInclusive<u64>) {
    (3000, 1..=16)
}

#[test]
fn random_operations_keep_data_pieces_and_loans_intact() {
    let (steps, seeds) = runs();
    for seed in seeds {
        model_check(0x9e37_79b9_7f4a_7c15 ^ seed, steps, None);
        model_check(
            0x2545_f491_4f6c_dd1d ^ seed,
            steps,
            Some(HeapBufferPool::new(2, R).unwrap()),
        );
    }
}
