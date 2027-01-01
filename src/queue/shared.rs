// Released under the MIT License.
// Copyright, 2026-2027, by Samuel Williams.

// The ring that a queue's senders and its receiver share: Dmitry Vyukov's
// bounded queue, as crossbeam's `ArrayQueue` implements it, with its consuming
// side made single-threaded.
//
// Each slot has a stamp saying whose turn it is. A position is a lap and an
// index: `one_lap` is a power of two above the length, so the index is the
// position's low bits and the lap its high bits, and the ring holds exactly
// `length` values. A slot whose stamp is its position is free for that
// position's sender; one whose stamp is the position plus one holds that
// position's value.
//
// - A sender reads the tail, checks its slot's stamp, claims the position by
//   moving the tail on with a compare-and-swap, writes its value, and stores
//   the stamp one on.
// - The receiver keeps its head to itself: it checks the stamp at its head,
//   moves the value out, and stores the stamp the next lap's sender expects.
//
// No counter is shared between the two sides, so the receiver writes nothing
// that senders read except the stamps it frees.
//
// # Waking the receiver
//
// The receiver's state word says whether it is parked, with its waker stored
// beside it. A receiver that finds nothing stores its waker, sets `PARKED`,
// fences, and looks again before it waits. A sender that has published a value
// fences, then loads the state: either the receiver's second look finds the
// value, or the sender finds `PARKED`. The one sender that exchanges `PARKED`
// for `WAKING` wakes the stored waker by reference, and clears `WAKING`. So a
// receiver is woken once each time it parks, and while it is busy
// senders only read the state, whose line then stays shared in their caches.
// The waker cell belongs to the receiver while neither bit is set, and to the
// waking sender while `WAKING` is.
//
// A receiver woken at once, as by an executor on another thread, may take
// what is ready and park again, with the same waker, while its sender is
// still waking it. That sender's values were ready for the receiver's second
// look, so it wakes the receiver again only if another sender, finding it
// parked meanwhile, left the wake to it, which that sender records with
// `WAKE_AGAIN`. A sender streaming to a receiver that keeps up so wakes it
// once per park, rather than once more each time it catches up; a park made
// while a sender is waking the one before may be woken by both.

use super::waiters::Registry;
use crate::sync::{Arc, AtomicUsize, Ordering, UnsafeCell, fence};
use std::mem::MaybeUninit;
use std::task::{Context, Waker};

// The receiver waits, its waker stored.
pub(super) const PARKED: usize = 1;
// A sender is waking the stored waker.
pub(super) const WAKING: usize = 2;
// The receiver is gone: sends fail.
pub(super) const RECEIVER_GONE: usize = 4;
// Every sender is gone: once empty, the queue stays empty.
pub(super) const SENDERS_GONE: usize = 8;
// A sender found the receiver parked while another was waking it, and left
// the wake to that one, which then wakes it again.
pub(super) const WAKE_AGAIN: usize = 16;

// Keeps what senders write on every send off the line they only read, and both
// off the allocator's neighbours. 128 bytes, as adjacent lines are fetched in
// pairs on x86-64 and Apple's arm64 lines are 128 bytes.
#[repr(align(128))]
pub(super) struct Padded<T>(pub(super) T);

struct Slot<T> {
    stamp: AtomicUsize,
    value: UnsafeCell<MaybeUninit<T>>,
}

#[repr(C)]
pub(super) struct Shared<T> {
    // Read by every send and receive, and written only as the queue is made,
    // so that it stays in every side's cache however often the line below is
    // written.
    ring: Padded<Ring<T>>,
    // Read by every send and receive; written when the receiver parks or is
    // woken, when senders wait, and as senders are cloned and dropped.
    pub(super) control: Padded<Control>,
    // The next position a sender claims, written by every send.
    tail: Padded<AtomicUsize>,
}

struct Ring<T> {
    slots: Box<[Slot<T>]>,
    one_lap: usize,
}

pub(super) struct Control {
    pub(super) state: AtomicUsize,
    // The receiver's waker, while it is parked or being woken.
    waker: UnsafeCell<Option<Waker>>,
    pub(super) senders: AtomicUsize,
    pub(super) registry: Registry,
}

// SAFETY: Values move from senders to the receiver, so they must be `Send`; a
// slot's value is reached only by the sender that claimed it, before it
// publishes it, and then by the receiver, after it is published. The waker cell
// is reached as the module comment says.
unsafe impl<T: Send> Send for Shared<T> {}
unsafe impl<T: Send> Sync for Shared<T> {}

// What one try at claiming a position found.
enum Claim<'a, T> {
    // The position is this sender's, in this slot.
    Won(&'a Slot<T>),
    // Every slot holds a value or is claimed by a sender that has not yet
    // published.
    Full,
    // Another sender claimed the position, before this try or during it.
    Taken,
}

// A sender that finds its position taken spins `1 << step` times before its
// next try, the step growing by one a try up to this.
const SPIN_LIMIT: u32 = 6;

// The least power of two above `length_limit`, which numbers each position's
// lap. Up to `QUEUE_LENGTH_LIMIT` it is at most a quarter of the positions,
// so that `behind` tells a stamp a lap ahead from one a lap behind.
pub(super) fn one_lap(length_limit: usize) -> usize {
    (length_limit + 1).next_power_of_two()
}

// Whether a slot's stamp is behind position `tail`, as a stamp a lap behind
// is, rather than ahead of it, as one up to a lap ahead is.
#[inline(always)]
pub(super) fn behind(stamp: usize, tail: usize) -> bool {
    (stamp.wrapping_sub(tail) as isize) < 0
}

// The position after `position` in a ring of `length` slots whose laps are
// `one_lap` positions apart: the next index in the lap, or the next lap's
// first. A position whose index is below the length is followed by one whose
// index is too, also where the positions wrap, which `src/queue/kani.rs`
// proves: so from the first position, each position's index has a slot.
#[inline(always)]
#[cfg_attr(kani, kani::requires(
    one_lap.is_power_of_two() && length < one_lap && position & (one_lap - 1) < length
))]
#[cfg_attr(kani, kani::ensures(|&next: &usize| {
    let index = position & (one_lap - 1);
    next & (one_lap - 1) < length
        && if index + 1 < length {
            next == position.wrapping_add(1)
        } else {
            next & (one_lap - 1) == 0 && next.wrapping_sub(position) == one_lap - index
        }
}))]
pub(super) fn advance(position: usize, one_lap: usize, length: usize) -> usize {
    if (position & (one_lap - 1)) + 1 < length {
        position.wrapping_add(1)
    } else {
        (position & !(one_lap - 1)).wrapping_add(one_lap)
    }
}

impl<T> Shared<T> {
    pub(super) fn new(length_limit: usize) -> Arc<Self> {
        assert!(length_limit != 0, "a queue holds at least one value");
        assert!(
            length_limit <= super::QUEUE_LENGTH_LIMIT,
            "the queue's length limit is too large"
        );
        let one_lap = one_lap(length_limit);
        let slots = (0..length_limit)
            .map(|index| Slot {
                stamp: AtomicUsize::new(index),
                value: UnsafeCell::new(MaybeUninit::uninit()),
            })
            .collect();
        Arc::new(Self {
            ring: Padded(Ring { slots, one_lap }),
            control: Padded(Control {
                state: AtomicUsize::new(0),
                waker: UnsafeCell::new(None),
                senders: AtomicUsize::new(1),
                registry: Registry::new(),
            }),
            tail: Padded(AtomicUsize::new(0)),
        })
    }

    // Arrange a new queue's ring as it is between sends and receives with the
    // receiver's head at `head`, whose index must be below the length, and
    // `queued` values ready from there, `value(0)` first: each of the length's
    // positions from the head holds its value, or is free for its sender, and
    // the tail is the first free one, or the head a lap on when the ring is
    // full. So the Kani proofs take a step from every state that sends and
    // receives reach, at every position.
    #[cfg(kani)]
    pub(super) fn arrange(&self, head: usize, queued: usize, mut value: impl FnMut(usize) -> T) {
        let mut position = head;
        for order in 0..self.length() {
            if order == queued {
                self.tail.0.store(position, Ordering::Relaxed);
            }
            let (slot, next) = self.at(position);
            if order < queued {
                // SAFETY: The queue is new, so nothing else reaches the slot.
                slot.value
                    .with_mut(|cell| unsafe { (*cell).write(value(order)) });
                slot.stamp
                    .store(position.wrapping_add(1), Ordering::Relaxed);
            } else {
                slot.stamp.store(position, Ordering::Relaxed);
            }
            position = next;
        }
        if queued == self.length() {
            self.tail.0.store(position, Ordering::Relaxed);
        }
    }

    // Whether the ring is as `arrange` leaves it, from `head`, whose index
    // must be below the length, with `queued` values ready, each one for
    // which `is_value(order, value)` holds.
    #[cfg(kani)]
    pub(super) fn is_arranged(
        &self,
        head: usize,
        queued: usize,
        mut is_value: impl FnMut(usize, &T) -> bool,
    ) -> bool {
        let mut position = head;
        let mut tail = None;
        for order in 0..self.length() {
            if order == queued {
                tail = Some(position);
            }
            let (slot, next) = self.at(position);
            let stamp = slot.stamp.load(Ordering::Relaxed);
            let arranged = if order < queued {
                // SAFETY: The stamp says the slot holds the position's value,
                // and the proof alone reaches the ring.
                stamp == position.wrapping_add(1)
                    && slot
                        .value
                        .with(|cell| is_value(order, unsafe { (*cell).assume_init_ref() }))
            } else {
                stamp == position
            };
            if !arranged {
                return false;
            }
            position = next;
        }
        self.tail.0.load(Ordering::Relaxed) == tail.unwrap_or(position)
    }

    #[inline(always)]
    pub(super) fn control(&self) -> &Control {
        &self.control.0
    }

    #[inline(always)]
    pub(super) fn length(&self) -> usize {
        self.ring.0.slots.len()
    }

    // The slot and the position after `position`.
    #[inline(always)]
    fn at(&self, position: usize) -> (&Slot<T>, usize) {
        let ring = &self.ring.0;
        let index = position & (ring.one_lap - 1);
        // SAFETY: A position's index is below the length: positions start at
        // index zero, and `advance` keeps the next one's below it too. The
        // tail moves only by a sender's compare-and-swap from the position it
        // passed here to the one `advance` returned, so each position a sender
        // reads from the tail is one that `advance` returned, whichever sender
        // moved it, and the receiver's head moves only as `advance` says.
        let slot = unsafe { ring.slots.get_unchecked(index) };
        (slot, advance(position, ring.one_lap, ring.slots.len()))
    }

    // Claim a slot and publish `value` in it, without waking the receiver, or
    // return it if every slot holds a value or is claimed by a sender that has
    // not yet published. The first try is inline; a sender that finds its
    // position taken goes on in `push_contended`.
    #[inline]
    pub(super) fn push(&self, value: T) -> Result<(), T> {
        let tail = self.tail.0.load(Ordering::Relaxed);
        match self.claim(tail) {
            Claim::Won(slot) => {
                Self::publish(slot, tail, value);
                Ok(())
            }
            Claim::Full => Err(value),
            Claim::Taken => self.push_contended(value),
        }
    }

    // Go on claiming after another sender took the position first, backing
    // off before each try, longer each time, as crossbeam's `Backoff::spin`
    // does, so that senders contending for the tail take turns with its cache
    // line rather than all losing it at once: see `design/queue.md`. It takes
    // only the value, so that calling it keeps nothing else of `push`'s first
    // try live.
    //
    // The spin is short enough to run inside a task's poll. It is bounded, at
    // most `1 << SPIN_LIMIT` spin-loop hints a try, a few microseconds even
    // where a hint takes over a hundred cycles. And it runs only after a try
    // found its position taken by a sender that claimed it meanwhile, and so
    // made progress, or after a spurious failure of the weak compare-and-swap,
    // never while waiting for the receiver: a full queue returns at once.
    #[cold]
    #[inline(never)]
    fn push_contended(&self, value: T) -> Result<(), T> {
        let mut step = 0;
        loop {
            for _ in 0..1u32 << step {
                std::hint::spin_loop();
            }
            step = SPIN_LIMIT.min(step + 1);
            let tail = self.tail.0.load(Ordering::Relaxed);
            match self.claim(tail) {
                Claim::Won(slot) => {
                    Self::publish(slot, tail, value);
                    return Ok(());
                }
                Claim::Full => return Err(value),
                Claim::Taken => {}
            }
        }
    }

    // One try at claiming the position `tail`.
    #[inline(always)]
    fn claim(&self, tail: usize) -> Claim<'_, T> {
        let (slot, next) = self.at(tail);
        #[cfg(test)]
        race::at(race::Point::Stamp);
        // Acquire: the receiver's move out of the slot happened before.
        let stamp = slot.stamp.load(Ordering::Acquire);
        if stamp == tail {
            #[cfg(test)]
            race::at(race::Point::Claim);
            match self.tail.0.compare_exchange_weak(
                tail,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => Claim::Won(slot),
                Err(_) => Claim::Taken,
            }
        } else if behind(stamp, tail) {
            // The slot is a lap behind: it holds the value of the position
            // a length before, or that position's sender has claimed it and
            // not yet published, which the receiver must take first.
            Claim::Full
        } else {
            // Another sender claimed the position.
            Claim::Taken
        }
    }

    // Publish `value` in the slot claimed at position `tail`.
    #[inline(always)]
    fn publish(slot: &Slot<T>, tail: usize, value: T) {
        // SAFETY: The claimed slot is free and this sender's alone until it
        // publishes the stamp.
        slot.value.with_mut(|cell| unsafe { (*cell).write(value) });
        slot.stamp.store(tail.wrapping_add(1), Ordering::Release);
    }

    // After publishing: wake the receiver if it parked. The fence pairs with
    // the receiver's after it sets `PARKED`.
    #[inline(always)]
    pub(super) fn wake_receiver(&self) {
        fence(Ordering::SeqCst);
        let state = self.control().state.load(Ordering::Relaxed);
        if state & PARKED != 0 {
            self.wake_parked(state);
        }
    }

    // Wake the parked receiver, unless another sender does, or it has taken
    // its waker back. A sender that finds another waking it leaves the wake to
    // that sender, which wakes it again if it has parked again by then.
    #[cold]
    #[inline(never)]
    pub(super) fn wake_parked(&self, mut state: usize) {
        let control = self.control();
        while self.claim_wake(&mut state) {
            // SAFETY: `WAKING` gives this sender a read of the cell, which
            // holds the waker that the receiver stored before it parked, until
            // it is cleared; the receiver only reads it meanwhile.
            control.waker.with(|waker| {
                // Clears `WAKING` also if the wake unwinds.
                struct Clear<'a>(&'a AtomicUsize);
                impl Drop for Clear<'_> {
                    fn drop(&mut self) {
                        self.0.fetch_and(!(WAKING | WAKE_AGAIN), Ordering::Release);
                    }
                }
                let clear = Clear(&control.state);
                unsafe { &*waker }
                    .as_ref()
                    .expect("a parked receiver has stored its waker")
                    .wake_by_ref();
                std::mem::forget(clear);
            });
            // The receiver may have parked again while its waker was woken,
            // with the same waker, which this wake may have preceded: what
            // this sender published was ready for the receiver's second look,
            // but what a sender that left the wake to this one published may
            // not have been.
            let previous = control
                .state
                .fetch_and(!(WAKING | WAKE_AGAIN), Ordering::AcqRel);
            if previous & WAKE_AGAIN == 0 {
                return;
            }
            state = previous & !(WAKING | WAKE_AGAIN);
        }
    }

    // Exchange `PARKED` for `WAKING`, unless the receiver is not parked, or
    // another sender holds `WAKING`, which this one then asks to wake it again.
    #[inline(always)]
    fn claim_wake(&self, state: &mut usize) -> bool {
        // Acquire: the receiver's store of its waker happened before.
        // `fetch_update` is deprecated for `try_update`, which neither this
        // crate's minimum Rust version nor loom has.
        #[allow(deprecated)]
        let claimed =
            self.control()
                .state
                .fetch_update(Ordering::Acquire, Ordering::Relaxed, |state| {
                    match state & (PARKED | WAKING | WAKE_AGAIN) {
                        PARKED => Some((state & !PARKED) | WAKING),
                        // After the fence that followed this sender's value:
                        // the waking sender that reads this, and the receiver
                        // it wakes, see the value.
                        both if both == PARKED | WAKING => Some(state | WAKE_AGAIN),
                        _ => None,
                    }
                });
        let (Ok(previous) | Err(previous)) = claimed;
        *state = previous;
        claimed.is_ok_and(|previous| previous & WAKING == 0)
    }

    // Move what is ready from `head` on, up to `limit` values, into `into`, and
    // return how many. Only the receiver calls it.
    #[inline]
    pub(super) fn drain(&self, head: &mut usize, limit: usize, into: &mut impl FnMut(T)) -> usize {
        // Announces the room once per batch, also if `into` unwinds.
        struct Freed<'a, T> {
            shared: &'a Shared<T>,
            count: usize,
        }
        impl<T> Drop for Freed<'_, T> {
            #[inline(always)]
            fn drop(&mut self) {
                if self.count != 0 {
                    self.shared.announce_room(self.count);
                }
            }
        }
        let one_lap = self.ring.0.one_lap;
        let mut freed = Freed {
            shared: self,
            count: 0,
        };
        while freed.count < limit {
            let position = *head;
            let (slot, next) = self.at(position);
            // Acquire: the sender's write of the value happened before.
            if slot.stamp.load(Ordering::Acquire) != position.wrapping_add(1) {
                break;
            }
            // SAFETY: The stamp says the slot holds the position's value, which
            // only the receiver takes.
            let value = slot
                .value
                .with(|cell| unsafe { (*cell).assume_init_read() });
            slot.stamp
                .store(position.wrapping_add(one_lap), Ordering::Release);
            *head = next;
            freed.count += 1;
            into(value);
        }
        freed.count
    }

    // Drop the values ready from `head` on, as the receiver goes, leaving
    // their slots full to senders, so that a send racing the receiver's drop
    // finds no room it made, and empty to the ring's own drop.
    pub(super) fn discard(&self, head: &mut usize) {
        loop {
            let position = *head;
            let (slot, next) = self.at(position);
            if slot.stamp.load(Ordering::Acquire) != position.wrapping_add(1) {
                return;
            }
            // SAFETY: The slot holds the position's value; once its stamp is
            // the position again, a lap behind every sender, nothing reads it.
            let value = slot
                .value
                .with(|cell| unsafe { (*cell).assume_init_read() });
            slot.stamp.store(position, Ordering::Relaxed);
            *head = next;
            drop(value);
        }
    }

    // The values ready from `head` on, oldest first, without taking them.
    pub(super) fn ready(&self, head: usize) -> impl Iterator<Item = &T> + '_ {
        let mut position = head;
        std::iter::from_fn(move || {
            let (slot, next) = self.at(position);
            if slot.stamp.load(Ordering::Acquire) != position.wrapping_add(1) {
                return None;
            }
            position = next;
            // SAFETY: The slot holds a published value, which stays there until
            // the receiver takes it, and the receiver is borrowed while the
            // reference lives.
            Some(slot.value.with(|cell| unsafe { (*cell).assume_init_ref() }))
        })
    }

    // After freeing slots: wake as many senders waiting for room. The fence
    // pairs with a waiting sender's after it lists itself.
    #[inline(always)]
    fn announce_room(&self, count: usize) {
        fence(Ordering::SeqCst);
        let registry = &self.control().registry;
        if registry.is_room_awaited() {
            registry.notify_room(count);
        }
    }

    // The receiver's waker cell, while the receiver owns it.
    //
    // SAFETY: The caller must be the receiver, with neither `PARKED` nor
    // `WAKING` set since it last observed them clear with Acquire ordering.
    #[inline(always)]
    pub(super) unsafe fn store_waker(&self, context: &Context<'_>) {
        self.control().waker.with_mut(|cell| {
            // SAFETY: As the caller promises.
            let cell = unsafe { &mut *cell };
            match cell {
                Some(waker) if waker.will_wake(context.waker()) => {}
                _ => *cell = Some(context.waker().clone()),
            }
        });
    }

    // Whether the stored waker wakes `context`'s task, read while a sender may
    // be reading it to wake it.
    //
    // SAFETY: The caller must be the receiver, which alone writes the cell.
    #[inline(always)]
    pub(super) unsafe fn stored_waker_wakes(&self, context: &Context<'_>) -> bool {
        // SAFETY: Reads beside a waking sender's read; the receiver writes the
        // cell only while no sender reads it.
        self.control().waker.with(|cell| unsafe {
            (*cell)
                .as_ref()
                .is_some_and(|waker| waker.will_wake(context.waker()))
        })
    }

    // Take the receiver's waker, to drop it.
    //
    // SAFETY: As for `store_waker`.
    pub(super) unsafe fn take_waker(&self) -> Option<Waker> {
        // SAFETY: As the caller promises.
        self.control()
            .waker
            .with_mut(|cell| unsafe { (*cell).take() })
    }
}

impl<T> Drop for Shared<T> {
    // Drops the values that senders published after the receiver's last drain,
    // as it went away: a slot holds a value when its stamp's index is one past
    // its own.
    fn drop(&mut self) {
        let ring = &self.ring.0;
        let mask = ring.one_lap - 1;
        for (index, slot) in ring.slots.iter().enumerate() {
            if slot.stamp.load(Ordering::Relaxed) & mask == index + 1 {
                // SAFETY: The slot holds a published value, and nothing else
                // reaches the ring any more.
                slot.value
                    .with_mut(|cell| unsafe { (*cell).assume_init_drop() });
            }
        }
    }
}

// Deterministic races for the unit tests: a hook that runs at one point of the
// next send, wake or park on this thread, standing in for another thread that
// gets there first.
#[cfg(test)]
pub(super) mod race {
    use std::cell::RefCell;

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub(crate) enum Point {
        // A send has read the tail, and not yet the slot's stamp.
        Stamp,
        // A send has found its slot free, and not yet claimed it.
        Claim,
        // The receiver has parked, and not yet looked again.
        Parked,
    }

    type Hook = (Point, Box<dyn FnOnce()>);

    thread_local! {
        static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
    }

    // Run `hook` when this thread next reaches `point`.
    pub(crate) fn on(point: Point, hook: impl FnOnce() + 'static) {
        HOOK.with(|slot| *slot.borrow_mut() = Some((point, Box::new(hook))));
    }

    pub(crate) fn at(point: Point) {
        let hook = HOOK.with(|slot| {
            let mut slot = slot.borrow_mut();
            match &*slot {
                Some((at, _)) if *at == point => slot.take(),
                _ => None,
            }
        });
        if let Some((_, hook)) = hook {
            hook();
        }
    }
}
