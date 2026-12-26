// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// The waits for one of a signal's conditions, such as its cancellation, and
// the registrations woken with them, under one lock. A notification takes the
// waits off the list, with their wakers, under the lock, a batch at a time so
// that it allocates nothing, and wakes each batch after releasing the lock, as
// Tokio's `Notify` does; a wait's own clones and drops of wakers happen outside
// it too. So the lock is never held across executor code, and a waker may poll
// or drop any wait, on the signal that woke it or another, within `wake`. Each
// entry is a node in its pinned wait future, so waiting allocates nothing.
//
// An event is notified only once its waits' condition holds, which it then does
// for good, and a wait checks the condition under the lock before it joins the
// list, so nothing joins once a notification has begun, and it ends.

use std::cell::UnsafeCell;
use std::future::Future;
use std::marker::PhantomPinned;
use std::mem::MaybeUninit;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::ptr::NonNull;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};

#[derive(Default)]
pub(super) struct Event<T> {
    inner: Mutex<Inner<T>>,
}

#[derive(Default)]
struct Inner<T> {
    waits: List,
    registrations: T,
}

// The listed waits, newest first. A notification wakes them in no promised order.
#[derive(Default)]
struct List {
    head: Option<NonNull<Node>>,
}

// SAFETY: The list's pointers are followed only while holding its lock, and
// each reaches a pinned wait, which unlinks itself under the same lock before
// its memory can be reused.
unsafe impl Send for List {}

// Read and written only while holding the lock, once linked, but for `linked`,
// which only the wait's owner reads or writes.
struct Node {
    previous: Option<NonNull<Node>>,
    next: Option<NonNull<Node>>,
    // The waker to wake while the node is listed, and `None` otherwise, so that
    // the lock never drops a waker of the executor's.
    waker: Option<Waker>,
    // Set by the notification that took the node off the list.
    notified: bool,
    // Whether the node is listed, or was taken off by a notification its owner
    // has not yet seen.
    linked: bool,
}

// The registrations sharing an event's lock, held through it.
pub(super) struct Registrations<'a, T>(MutexGuard<'a, Inner<T>>);

impl<T> Deref for Registrations<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0.registrations
    }
}

impl<T> DerefMut for Registrations<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0.registrations
    }
}

impl<T> Event<T> {
    // Nothing panics while holding the lock, so it is never poisoned, but a
    // poisoned lock is still taken, as the signal's other locks are.
    fn lock(&self) -> MutexGuard<'_, Inner<T>> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn registrations(&self) -> Registrations<'_, T> {
        Registrations(self.lock())
    }

    // Whether no wait is listed.
    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.lock().waits.head.is_none()
    }

    // A wait for `ready`, the condition this event is notified for, which holds
    // for good once it holds.
    pub(super) fn wait<F: Fn() -> bool>(&self, ready: F) -> Wait<'_, T, F> {
        Wait {
            event: self,
            ready,
            node: UnsafeCell::new(Node {
                previous: None,
                next: None,
                waker: None,
                notified: false,
                linked: false,
            }),
            _pinned: PhantomPinned,
        }
    }

    // Wake every listed wait, once its condition holds. Under the lock that
    // takes the first batch, `also` takes what the registrations should wake,
    // which the caller wakes after this returns.
    pub(super) fn notify<R>(&self, also: impl FnOnce(&mut T) -> R) -> R {
        let mut batch = Batch::new();
        let mut inner = self.lock();
        let taken = also(&mut inner.registrations);
        loop {
            let more = inner.waits.take(&mut batch);
            drop(inner);
            batch.wake();
            if !more {
                return taken;
            }
            inner = self.lock();
        }
    }
}

impl List {
    // SAFETY: `node` must be alive and off the list, and the lock held.
    unsafe fn push(&mut self, node: NonNull<Node>) {
        unsafe {
            (*node.as_ptr()).previous = None;
            (*node.as_ptr()).next = self.head;
            if let Some(head) = self.head {
                (*head.as_ptr()).previous = Some(node);
            }
        }
        self.head = Some(node);
    }

    // SAFETY: `node` must be listed, and the lock held.
    unsafe fn unlink(&mut self, node: NonNull<Node>) {
        unsafe {
            let (previous, next) = ((*node.as_ptr()).previous, (*node.as_ptr()).next);
            match previous {
                Some(previous) => (*previous.as_ptr()).next = next,
                None => self.head = next,
            }
            if let Some(next) = next {
                (*next.as_ptr()).previous = previous;
            }
        }
    }

    // Under the lock, take waits off the list, and their wakers, until the
    // batch is full. Returns whether any wait is still listed.
    fn take(&mut self, batch: &mut Batch) -> bool {
        while batch.len < BATCH {
            let Some(node) = self.head else {
                return false;
            };
            // SAFETY: A listed node is alive, and is read and written only under
            // the lock, which the caller holds. Once off the list with
            // `notified` set, it is its owner's alone again.
            unsafe {
                self.unlink(node);
                (*node.as_ptr()).notified = true;
                if let Some(waker) = (*node.as_ptr()).waker.take() {
                    batch.push(waker);
                }
            }
        }
        self.head.is_some()
    }
}

// How many wakers a notification takes under the lock at a time.
const BATCH: usize = 32;

// Wakers taken under the lock, to wake after releasing it, without allocating.
struct Batch {
    wakers: [MaybeUninit<Waker>; BATCH],
    // The first `len` wakers are initialized.
    len: usize,
}

impl Batch {
    fn new() -> Self {
        Self {
            wakers: [const { MaybeUninit::uninit() }; BATCH],
            len: 0,
        }
    }

    fn push(&mut self, waker: Waker) {
        self.wakers[self.len].write(waker);
        self.len += 1;
    }

    // Wake each waker, emptying the batch. If one panics, the batch drops the
    // ones it had not yet woken.
    fn wake(&mut self) {
        while self.len > 0 {
            self.len -= 1;
            // SAFETY: The waker at `len` was initialized, and is no longer
            // counted, so it is read once.
            unsafe { self.wakers[self.len].assume_init_read() }.wake();
        }
    }
}

impl Drop for Batch {
    fn drop(&mut self) {
        for waker in &mut self.wakers[..self.len] {
            // SAFETY: The first `len` wakers are initialized, and dropped once.
            unsafe { waker.assume_init_drop() };
        }
    }
}

// One wait's place among an event's waits.
pub(super) struct Wait<'a, T, F> {
    event: &'a Event<T>,
    ready: F,
    node: UnsafeCell<Node>,
    _pinned: PhantomPinned,
}

// SAFETY: The node is shared with other threads only through the list, under
// its lock, and its `linked` not at all; the rest is the event, shared by
// reference, and the condition.
unsafe impl<T, F: Send> Send for Wait<'_, T, F> where Event<T>: Sync {}

// SAFETY: A shared reference to a wait reaches the event and the condition, and
// not the node: only its owner, through its pin, and the list, under its lock,
// read or write it.
unsafe impl<T, F: Sync> Sync for Wait<'_, T, F> where Event<T>: Sync {}

impl<T, F: Fn() -> bool> Future for Wait<'_, T, F> {
    type Output = ();

    // Kept out of line, so that the wait it is part of, such as `cancelled`,
    // keeps a small poll for its other paths, such as a watched signal's.
    #[inline(never)]
    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        let this = self.into_ref().get_ref();
        let node = this.node.get();
        // SAFETY: Only the owner reaches `linked`, through the pin.
        if unsafe { (*node).linked } {
            let inner = this.event.lock();
            // SAFETY: The node is listed or was taken off by a notification, and
            // the lock is held.
            unsafe {
                if !(*node).notified {
                    if (*node)
                        .waker
                        .as_ref()
                        .is_some_and(|waker| waker.will_wake(context.waker()))
                    {
                        return Poll::Pending;
                    }
                    drop(inner);
                    // Polled through another waker: keep the wait listed and swap
                    // in a clone of that waker, made outside the lock and
                    // installed under it, dropping the one it replaces outside it
                    // again. A panic in either leaves the node as it was, listed
                    // or notified, for `drop` to remove.
                    let waker = context.waker().clone();
                    let inner = this.event.lock();
                    if !(*node).notified {
                        let previous = (*node).waker.replace(waker);
                        drop(inner);
                        drop(previous);
                        return Poll::Pending;
                    }
                    // Notified while the clone was made. Seen only after the
                    // unused clone is dropped, so that if its drop panics, `drop`
                    // still finds the node notified.
                    drop(inner);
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
        let mut inner = this.event.lock();
        // Checked under the lock, which a notification takes after the
        // condition comes to hold: either it finds this wait listed, or this
        // observes the condition.
        if (this.ready)() {
            drop(inner);
            drop(waker);
            return Poll::Ready(());
        }
        // SAFETY: The node is off the list, the owner's alone, and pinned, so it
        // stays where the list points until it unlinks itself on drop.
        unsafe {
            (*node).waker = Some(waker);
            (*node).notified = false;
            (*node).linked = true;
            inner.waits.push(NonNull::new_unchecked(node));
        }
        drop(inner);
        Poll::Pending
    }
}

impl<T, F> Drop for Wait<'_, T, F> {
    fn drop(&mut self) {
        let node = self.node.get();
        // SAFETY: Only the owner reaches `linked`.
        if unsafe { !(*node).linked } {
            return;
        }
        let mut inner = self.event.lock();
        // SAFETY: The node is listed or was taken off by a notification, which
        // took its waker, and the lock is held.
        unsafe {
            if (*node).notified {
                return;
            }
            inner.waits.unlink(NonNull::new_unchecked(node));
            let waker = (*node).waker.take();
            drop(inner);
            drop(waker);
        }
    }
}

#[cfg(test)]
mod tests;
