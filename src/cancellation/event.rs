// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// The waits for one of a signal's conditions, such as its cancellation. A
// notification takes the waits off the list, with their wakers, under the
// list's lock, a batch at a time so that it allocates nothing, and wakes each
// batch after releasing the lock, as Tokio's `Notify` does; a wait's own clones
// and drops of wakers happen outside it too. So the lock is never held across
// executor code, and a waker may poll or drop any wait, on the signal that woke
// it or another, within `wake`. Each entry is a node in its pinned wait future,
// so waiting allocates nothing.
//
// An event is notified only once its waits' condition holds, which it then does
// for good, and a wait checks the condition under the lock before it joins the
// list, so nothing joins once a notification has begun, and it ends.
//
// A listed wait polled again through the waker it registered, and not yet
// notified, returns without the lock: a notification it does not see yet will
// wake that waker, which wakes the task polling it.

use crate::sync::{AtomicBool, Mutex, MutexGuard, Ordering};
use std::cell::UnsafeCell;
use std::future::Future;
use std::marker::PhantomPinned;
use std::mem::MaybeUninit;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::ptr::{self, NonNull};
use std::sync::PoisonError;
use std::task::{Context, Poll, RawWakerVTable, Waker};

pub(super) struct Event {
    waits: Mutex<List>,
}

impl Default for Event {
    // Locked once during setup, rather than by the first wait: on some
    // platforms, such as macOS, a mutex allocates its storage when first
    // locked, and a wait allocates nothing.
    fn default() -> Self {
        let event = Self {
            waits: Mutex::default(),
        };
        drop(event.lock());
        event
    }
}

// The listed waits, oldest first, woken in the order they joined.
#[derive(Default)]
struct List {
    head: Option<NonNull<Node>>,
    tail: Option<NonNull<Node>>,
}

// SAFETY: The list's pointers are followed only while holding its lock, and
// each reaches a pinned wait, which unlinks itself under the same lock before
// its memory can be reused.
unsafe impl Send for List {}

// Read and written only while holding the lock, once linked, but for `linked`
// and `registered`, which only the wait's owner reads or writes, and
// `notified`, which its owner may read without the lock.
struct Node {
    previous: Option<NonNull<Node>>,
    next: Option<NonNull<Node>>,
    // The waker to wake while the node is listed, and `None` otherwise, so that
    // the lock never drops a waker of the executor's.
    waker: Option<Waker>,
    // Set by the notification that took the node off the list, with Release,
    // once it has taken the node's waker, and read with Acquire before the
    // lock, so that an owner that reads `true` sees the waker taken even before
    // it takes the lock. The owner takes the lock before it touches the node
    // all the same, so the pair is kept as a guard for a later reader of the
    // node that does not, at no cost on x86 and little on ARM. `poll` says why
    // reading `false` is enough, whatever the orderings.
    notified: AtomicBool,
    // Whether the node is listed, or was taken off by a notification its owner
    // has not yet seen.
    linked: bool,
    // The identity of the waker the owner last installed, as `will_wake`
    // compares wakers, so that a poll compares it without the lock.
    registered: (*const (), *const RawWakerVTable),
}

// A waker's identity: the pair std's `will_wake` compares. It is compared
// through a field, never through a reference to the whole node, which a
// notification may be writing.
fn identity(waker: &Waker) -> (*const (), *const RawWakerVTable) {
    (waker.data(), waker.vtable())
}

impl Event {
    // Nothing panics while holding the lock, so it is never poisoned, but a
    // poisoned lock is still taken, as the signal's other locks are.
    fn lock(&self) -> MutexGuard<'_, List> {
        self.waits.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // Whether no wait is listed.
    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.lock().head.is_none()
    }

    // A wait for `ready`, the condition this event is notified for, which holds
    // for good once it holds.
    pub(super) fn wait<F: Fn() -> bool>(&self, ready: F) -> Wait<'_, F> {
        Wait {
            event: self,
            ready,
            node: UnsafeCell::new(Node {
                previous: None,
                next: None,
                waker: None,
                notified: AtomicBool::new(false),
                linked: false,
                registered: (ptr::null(), ptr::null()),
            }),
            _pinned: PhantomPinned,
        }
    }

    // Wake every listed wait, once its condition holds.
    pub(super) fn notify(&self) {
        let mut batch = Batch::new();
        let mut waits = self.lock();
        loop {
            let more = waits.take(&mut batch);
            drop(waits);
            batch.wake();
            if !more {
                return;
            }
            waits = self.lock();
        }
    }
}

impl List {
    // SAFETY: `node` must be alive and off the list, and the lock held.
    unsafe fn push(&mut self, node: NonNull<Node>) {
        unsafe {
            (*node.as_ptr()).previous = self.tail;
            (*node.as_ptr()).next = None;
            match self.tail {
                Some(tail) => (*tail.as_ptr()).next = Some(node),
                None => self.head = Some(node),
            }
        }
        self.tail = Some(node);
    }

    // SAFETY: `node` must be listed, and the lock held.
    unsafe fn unlink(&mut self, node: NonNull<Node>) {
        unsafe {
            let (previous, next) = ((*node.as_ptr()).previous, (*node.as_ptr()).next);
            match previous {
                Some(previous) => (*previous.as_ptr()).next = next,
                None => self.head = next,
            }
            match next {
                Some(next) => (*next.as_ptr()).previous = previous,
                None => self.tail = previous,
            }
        }
    }

    // Under the lock, take waits off the front of the list, and their wakers,
    // until the batch is full. Returns whether any wait is still listed.
    fn take(&mut self, batch: &mut Batch) -> bool {
        while batch.len < BATCH {
            let Some(node) = self.head else {
                return false;
            };
            // SAFETY: A listed node is alive, holds its waker, and is read and
            // written only under the lock, which the caller holds, but for
            // `notified`, which its owner may read without it. Once off the
            // list with `notified` set, it is its owner's alone again, so that
            // is the last this touches.
            unsafe {
                self.unlink(node);
                let waker = (*node.as_ptr()).waker.take().unwrap_unchecked();
                (*node.as_ptr()).notified.store(true, Ordering::Release);
                batch.push(waker);
            }
        }
        self.head.is_some()
    }
}

// How many wakers a notification takes under the lock at a time.
const BATCH: usize = 32;

// Wakers taken under the lock, to wake after releasing it, in the order they
// were taken, without allocating. The queue's waits use it too.
pub(crate) struct Batch {
    wakers: [MaybeUninit<Waker>; BATCH],
    // The wakers from `woken` to `len` are initialized and not yet woken.
    woken: usize,
    len: usize,
}

impl Batch {
    pub(crate) fn new() -> Self {
        Self {
            wakers: [const { MaybeUninit::uninit() }; BATCH],
            woken: 0,
            len: 0,
        }
    }

    pub(crate) fn push(&mut self, waker: Waker) {
        self.wakers[self.len].write(waker);
        self.len += 1;
    }

    pub(crate) fn is_full(&self) -> bool {
        self.len == BATCH
    }

    // The next waker not yet woken, no longer counted, so that it is read once.
    fn next(&mut self) -> Option<Waker> {
        (self.woken < self.len).then(|| {
            self.woken += 1;
            // SAFETY: The waker at the old `woken` was initialized, and is no
            // longer counted.
            unsafe { self.wakers[self.woken - 1].assume_init_read() }
        })
    }

    // Wake each waker, emptying the batch.
    pub(crate) fn wake(&mut self) {
        while let Some(waker) = self.next() {
            waker.wake();
        }
        self.woken = 0;
        self.len = 0;
    }
}

impl Drop for Batch {
    // Wakers are left only when one panicked in `wake`: the rest are woken
    // still, each caught, since their waits are already off the list and no
    // later notification would find them. A caught panic's payload is dropped
    // under `catch_unwind` too, as is the payload of any panic its drop makes,
    // since a panic escaping a drop during the unwind would abort.
    fn drop(&mut self) {
        while let Some(waker) = self.next() {
            let mut caught = catch_unwind(AssertUnwindSafe(|| waker.wake()));
            while let Err(payload) = caught {
                caught = catch_unwind(AssertUnwindSafe(|| drop(payload)));
            }
        }
    }
}

// One wait's place among an event's waits.
pub(super) struct Wait<'a, F> {
    event: &'a Event,
    ready: F,
    node: UnsafeCell<Node>,
    _pinned: PhantomPinned,
}

// SAFETY: The node is shared with other threads only through the list, under
// its lock, but for `notified`, an atomic its owner may read without the lock,
// and its `linked` and `registered` not at all; the rest is the event, shared
// by reference, and the condition.
unsafe impl<F: Send> Send for Wait<'_, F> {}

// SAFETY: A shared reference to a wait reaches the event and the condition, and
// not the node: only its owner, through its pin, and the list, under its lock,
// read or write it.
unsafe impl<F: Sync> Sync for Wait<'_, F> {}

impl<F: Fn() -> bool> Future for Wait<'_, F> {
    type Output = ();

    // Kept out of line, so that the wait it is part of, such as `cancelled`,
    // keeps a small poll for its other paths, such as a watched signal's.
    #[inline(never)]
    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        let this = self.into_ref().get_ref();
        let node = this.node.get();
        // SAFETY: Only the owner reaches `linked`, through the pin.
        if unsafe { (*node).linked } {
            // Not yet notified, and polled through the waker it registered:
            // return without the lock. Besides `linked`, this reads
            // `registered`, which only the owner writes, and `notified`, and
            // nothing else of the node. Reading `false` is enough, whatever the
            // orderings. The notification that takes this registration takes
            // the waker registered, since `registered` changes with the waker,
            // under the lock, only before a notification, and it stores `true`
            // before it wakes that waker. The owner's own `false`, stored when
            // it linked, comes before that store, and its next comes after this
            // poll. As `Waker::wake` documents, a wake is followed, while the
            // executor runs and the task has not finished, by a poll of its
            // task that it happens before, by whatever route; and since `poll`
            // takes the future by `Pin<&mut Self>`, that task's polls, and so
            // its polls of this wait, happen one after another. If that poll
            // were this one or an earlier one, the store would happen before
            // this read, which would then see `true`, so the poll comes later.
            // An equal identity wakes the same task, as `will_wake` guarantees;
            // for wakers that own their task, an identity can be reused only
            // once the registered waker is dropped, which, while it is
            // registered, only the notification's wake does, after its store,
            // so a poll through a reused identity reads `true`. This path also
            // assumes that a waker equal to the registered one wakes, for as
            // long as it has been registered, the task now polling, which
            // `will_wake` states only when it compares. An executor that gives
            // a later task an earlier task's identity, and drops the wakes the
            // earlier one gets after it finishes, keeps `will_wake`'s
            // guarantee; but a wait that outlived the earlier task, polled by
            // the later one, may then miss a notification whose wake went to
            // the earlier task, which the lock, ordering the notification
            // before the poll, saw as notified. Reading `true` takes the lock
            // below.
            // SAFETY: As for `linked`; the node is alive while pinned.
            unsafe {
                if (*node).registered == identity(context.waker())
                    && !(*node).notified.load(Ordering::Acquire)
                {
                    return Poll::Pending;
                }
            }
            let waits = this.event.lock();
            // SAFETY: The node is listed or was taken off by a notification, and
            // the lock is held.
            unsafe {
                if !(*node).notified.load(Ordering::Relaxed) {
                    drop(waits);
                    // Polled through a waker other than the one it registered,
                    // which returned above: keep the wait listed and swap in a
                    // clone of this waker, made outside the lock and installed
                    // under it, dropping the one it replaces outside it again. A
                    // panic in either leaves the node as it was, listed or
                    // notified, for `drop` to remove.
                    let waker = context.waker().clone();
                    let waits = this.event.lock();
                    if !(*node).notified.load(Ordering::Relaxed) {
                        (*node).registered = identity(&waker);
                        let previous = (*node).waker.replace(waker);
                        drop(waits);
                        drop(previous);
                        return Poll::Pending;
                    }
                    // Notified while the clone was made. Seen only after the
                    // unused clone is dropped, so that if its drop panics, `drop`
                    // still finds the node notified.
                    drop(waits);
                    drop(waker);
                }
                (*node).linked = false;
            }
            // A notification means the condition holds, checked below.
        }
        if (this.ready)() {
            return Poll::Ready(());
        }
        let waker = context.waker().clone();
        let mut waits = this.event.lock();
        // Checked under the lock, which a notification takes after the
        // condition comes to hold: either it finds this wait listed, or this
        // observes the condition.
        if (this.ready)() {
            drop(waits);
            drop(waker);
            return Poll::Ready(());
        }
        // SAFETY: The node is off the list, the owner's alone, and pinned, so it
        // stays where the list points until it unlinks itself on drop.
        unsafe {
            (*node).registered = identity(&waker);
            (*node).waker = Some(waker);
            (*node).notified.store(false, Ordering::Relaxed);
            (*node).linked = true;
            waits.push(NonNull::new_unchecked(node));
        }
        drop(waits);
        Poll::Pending
    }
}

impl<F> Drop for Wait<'_, F> {
    fn drop(&mut self) {
        let node = self.node.get();
        // SAFETY: Only the owner reaches `linked`.
        if unsafe { !(*node).linked } {
            return;
        }
        let mut waits = self.event.lock();
        // SAFETY: The node is listed or was taken off by a notification, which
        // took its waker, and the lock is held.
        unsafe {
            if (*node).notified.load(Ordering::Relaxed) {
                return;
            }
            waits.unlink(NonNull::new_unchecked(node));
            let waker = (*node).waker.take();
            drop(waits);
            drop(waker);
        }
    }
}

#[cfg(all(test, loom))]
mod loom;
#[cfg(test)]
mod tests;
