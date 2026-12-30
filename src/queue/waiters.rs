// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// The senders waiting on a queue: for room, when it is full, or for its
// receiver to go away. Each wait is a node in its pinned future, as a
// cancellation's waits are (`cancellation/event.rs`), so waiting allocates
// nothing. A notification takes waits off their list, with their wakers, under
// the lock, and wakes them after releasing it, so the lock is never held across
// executor code.
//
// The receiver reads `room_waiting` without the lock, after a fence, to learn
// whether any sender waits for room: so a drain that frees slots costs a fence
// and a load, and locks only when a sender waits. A sender lists itself, then
// fences and looks for room again, so either it finds the room or the drain
// that made it finds the sender listed.

use crate::cancellation::event::Batch;
use crate::sync::{AtomicUsize, Mutex, MutexGuard, Ordering, UnsafeCell};
use std::marker::PhantomPinned;
use std::pin::Pin;
use std::ptr::NonNull;
use std::sync::PoisonError;
use std::task::{Context, Poll, Waker};

pub(super) struct Registry {
    waits: Mutex<Waits>,
    // How many waits the room list holds, written under the lock.
    room_waiting: AtomicUsize,
}

// What a wait waits for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Kind {
    // A free slot.
    Room,
    // The receiver going away.
    Closed,
}

struct Waits {
    room: List,
    closed: List,
    // Set once the receiver is gone, after which no wait is listed.
    is_closed: bool,
}

impl Waits {
    fn list(&mut self, kind: Kind) -> &mut List {
        match kind {
            Kind::Room => &mut self.room,
            Kind::Closed => &mut self.closed,
        }
    }
}

// The listed waits, oldest first: in the order they were first listed.
#[derive(Default)]
struct List {
    head: Option<NonNull<UnsafeCell<Node>>>,
    tail: Option<NonNull<UnsafeCell<Node>>>,
    // The sequence of the next wait listed at the back.
    next: u64,
}

// SAFETY: The list's pointers are followed only while holding its lock, and
// each reaches a pinned wait, which unlinks itself under the same lock before
// its memory can be reused.
unsafe impl Send for List {}

// Read and written only under the lock once listed.
struct Node {
    previous: Option<NonNull<UnsafeCell<Node>>>,
    next: Option<NonNull<UnsafeCell<Node>>>,
    // The waker to wake while listed, `None` otherwise, so that the lock never
    // drops a waker of the executor's.
    waker: Option<Waker>,
    // Set by the notification that took the node off its list.
    notified: bool,
    // When the wait was first listed, which orders the list.
    sequence: u64,
}

impl List {
    // SAFETY: `node` must be alive and off every list, and the lock held.
    unsafe fn push(&mut self, node: NonNull<UnsafeCell<Node>>, place: Place) {
        // SAFETY: As the caller promises; listed nodes are alive.
        unsafe {
            let next = match place {
                Place::Back => {
                    node.as_ref().with_mut(|node| (*node).sequence = self.next);
                    self.next += 1;
                    None
                }
                // Ahead of the first wait listed after it. The walk passes only
                // the woken waits older than this one that listed again.
                Place::Turn => {
                    let sequence = node.as_ref().with(|node| (*node).sequence);
                    let mut next = self.head;
                    while let Some(after) = next {
                        let (after_sequence, after_next) = after
                            .as_ref()
                            .with(|after| ((*after).sequence, (*after).next));
                        if after_sequence > sequence {
                            break;
                        }
                        next = after_next;
                    }
                    next
                }
            };
            // Link the node in before `next`, or at the tail.
            let previous = match next {
                Some(next) => next.as_ref().with(|next| (*next).previous),
                None => self.tail,
            };
            node.as_ref().with_mut(|node| {
                (*node).previous = previous;
                (*node).next = next;
            });
            match previous {
                Some(previous) => previous
                    .as_ref()
                    .with_mut(|previous| (*previous).next = Some(node)),
                None => self.head = Some(node),
            }
            match next {
                Some(next) => next.as_ref().with_mut(|next| (*next).previous = Some(node)),
                None => self.tail = Some(node),
            }
        }
    }

    // SAFETY: `node` must be on this list, and the lock held.
    unsafe fn unlink(&mut self, node: NonNull<UnsafeCell<Node>>) {
        // SAFETY: As the caller promises; listed nodes are alive.
        unsafe {
            let (previous, next) = node.as_ref().with(|node| ((*node).previous, (*node).next));
            match previous {
                Some(previous) => previous
                    .as_ref()
                    .with_mut(|previous| (*previous).next = next),
                None => self.head = next,
            }
            match next {
                Some(next) => next.as_ref().with_mut(|next| (*next).previous = previous),
                None => self.tail = previous,
            }
        }
    }

    // Take up to `count` waits off the front, with their wakers, into the
    // batch, as far as it has room. Returns how many it took.
    fn take(&mut self, count: usize, batch: &mut Batch) -> usize {
        let mut taken = 0;
        while taken < count && !batch.is_full() {
            let Some(node) = self.head else {
                break;
            };
            // SAFETY: A listed node is alive, holds its waker, and is read and
            // written only under the lock, which the caller holds. Once off the
            // list with `notified` set, it is its owner's alone again.
            unsafe {
                self.unlink(node);
                let waker = node.as_ref().with_mut(|node| {
                    (*node).notified = true;
                    (*node).waker.take()
                });
                batch.push(waker.unwrap_unchecked());
            }
            taken += 1;
        }
        taken
    }
}

impl Registry {
    pub(super) fn new() -> Self {
        let registry = Self {
            waits: Mutex::new(Waits {
                room: List::default(),
                closed: List::default(),
                is_closed: false,
            }),
            room_waiting: AtomicUsize::new(0),
        };
        // Locked once during setup, rather than by the first wait: on some
        // platforms a mutex allocates its storage when first locked.
        drop(registry.lock());
        registry
    }

    // Nothing panics while holding the lock, so it is never poisoned, but a
    // poisoned lock is still taken.
    fn lock(&self) -> MutexGuard<'_, Waits> {
        self.waits.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // Whether a sender may be waiting for room. The caller fences first.
    #[inline(always)]
    pub(super) fn is_room_awaited(&self) -> bool {
        self.room_waiting.load(Ordering::Relaxed) != 0
    }

    // Wake up to `count` waits for room, oldest first.
    #[cold]
    #[inline(never)]
    pub(super) fn notify_room(&self, mut count: usize) {
        let mut batch = Batch::new();
        while count != 0 {
            let mut waits = self.lock();
            let taken = waits.room.take(count, &mut batch);
            self.room_waiting.store(
                self.room_waiting.load(Ordering::Relaxed) - taken,
                Ordering::Relaxed,
            );
            let more = waits.room.head.is_some();
            drop(waits);
            batch.wake();
            if !more {
                return;
            }
            count -= taken;
        }
    }

    // The receiver is gone: wake every wait, and list none from now on.
    pub(super) fn close(&self) {
        let mut batch = Batch::new();
        let mut waits = self.lock();
        waits.is_closed = true;
        loop {
            let taken = waits.room.take(usize::MAX, &mut batch);
            self.room_waiting.store(
                self.room_waiting.load(Ordering::Relaxed) - taken,
                Ordering::Relaxed,
            );
            waits.closed.take(usize::MAX, &mut batch);
            let more = waits.room.head.is_some() || waits.closed.head.is_some();
            drop(waits);
            batch.wake();
            if !more {
                return;
            }
            waits = self.lock();
        }
    }
}

// One sender's place among a queue's waits.
pub(super) struct Wait<'a> {
    registry: &'a Registry,
    kind: Kind,
    node: UnsafeCell<Node>,
    // Whether the node is listed, or was taken off by a notification its owner
    // has not yet seen. Only the owner reads or writes it.
    linked: bool,
    _pinned: PhantomPinned,
}

// SAFETY: The node is shared with other threads only through its list, under
// the lock; the rest is the registry, shared by reference, and the owner's own
// fields.
unsafe impl Send for Wait<'_> {}

// Where a wait goes on its list.
#[derive(Clone, Copy)]
pub(super) enum Place {
    // Behind every wait listed before it: a wait listed for the first time.
    Back,
    // In its turn, ahead of every wait first listed after it: a wait listed
    // again, as a woken wait for room whose slot a send that had not waited
    // took.
    Turn,
}

// What listing a wait found.
#[derive(Debug, Eq, PartialEq)]
pub(super) enum Listed {
    // Listed, to be woken by a notification.
    Waiting,
    // Not listed: the receiver is gone.
    Closed,
}

impl<'a> Wait<'a> {
    pub(super) fn new(registry: &'a Registry, kind: Kind) -> Self {
        Self {
            registry,
            kind,
            node: UnsafeCell::new(Node {
                previous: None,
                next: None,
                waker: None,
                notified: false,
                sequence: 0,
            }),
            linked: false,
            _pinned: PhantomPinned,
        }
    }

    // SAFETY: The pinned wait's fields other than `node` are not structurally
    // pinned, and `node` is reached only through pointers that the list holds
    // while it is listed, which it never moves.
    fn parts(self: Pin<&mut Self>) -> (&'a Registry, Kind, NonNull<UnsafeCell<Node>>, &mut bool) {
        // SAFETY: Nothing is moved out of the pinned wait.
        let this = unsafe { self.get_unchecked_mut() };
        (
            this.registry,
            this.kind,
            NonNull::from(&this.node),
            &mut this.linked,
        )
    }

    // While listed: whether a notification has taken the wait off its list,
    // which it then no longer is, or else ensure that one wakes `context`'s
    // waker and return `Pending`. Unlisted: `Ready`.
    pub(super) fn poll_notified(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        let (registry, _, node, linked) = self.parts();
        if !*linked {
            return Poll::Ready(());
        }
        let waits = registry.lock();
        // SAFETY: The node is listed or was taken off by a notification, and
        // the lock is held.
        let (notified, same) = unsafe {
            node.as_ref().with(|node| {
                (
                    (*node).notified,
                    (*node)
                        .waker
                        .as_ref()
                        .is_some_and(|waker| waker.will_wake(context.waker())),
                )
            })
        };
        if notified {
            drop(waits);
            *linked = false;
            return Poll::Ready(());
        }
        if same {
            return Poll::Pending;
        }
        drop(waits);
        // Polled through another waker: swap in a clone of it, made outside the
        // lock and installed under it, and drop the one it replaces outside it.
        let waker = context.waker().clone();
        let waits = registry.lock();
        // SAFETY: As above.
        let replaced = unsafe {
            node.as_ref().with_mut(|node| {
                if (*node).notified {
                    Err(())
                } else {
                    Ok((*node).waker.replace(waker))
                }
            })
        };
        drop(waits);
        match replaced {
            Ok(previous) => {
                drop(previous);
                Poll::Pending
            }
            // Notified while the clone was made; the clone was dropped unused.
            Err(()) => {
                *linked = false;
                Poll::Ready(())
            }
        }
    }

    // List the wait, unlisted, at `place`, to wake `context`'s waker.
    pub(super) fn list(self: Pin<&mut Self>, context: &mut Context<'_>, place: Place) -> Listed {
        let (registry, kind, node, linked) = self.parts();
        debug_assert!(!*linked);
        let waker = context.waker().clone();
        let mut waits = registry.lock();
        if waits.is_closed {
            drop(waits);
            drop(waker);
            return Listed::Closed;
        }
        // SAFETY: The node is off every list, the owner's alone, and pinned, so
        // it stays where the list points until it unlinks itself.
        unsafe {
            node.as_ref().with_mut(|node| {
                (*node).waker = Some(waker);
                (*node).notified = false;
            });
            waits.list(kind).push(node, place);
        }
        if kind == Kind::Room {
            registry.room_waiting.store(
                registry.room_waiting.load(Ordering::Relaxed) + 1,
                Ordering::Relaxed,
            );
        }
        *linked = true;
        drop(waits);
        Listed::Waiting
    }

    // Take the wait off its list, if listed. Returns whether a notification
    // had taken it off already, consuming that notification.
    pub(super) fn unlist(self: Pin<&mut Self>) -> bool {
        let (registry, kind, node, linked) = self.parts();
        if !*linked {
            return false;
        }
        *linked = false;
        let mut waits = registry.lock();
        // SAFETY: The node is listed or was taken off by a notification, which
        // took its waker, and the lock is held.
        unsafe {
            if node.as_ref().with(|node| (*node).notified) {
                return true;
            }
            waits.list(kind).unlink(node);
            if kind == Kind::Room {
                registry.room_waiting.store(
                    registry.room_waiting.load(Ordering::Relaxed) - 1,
                    Ordering::Relaxed,
                );
            }
            let waker = node.as_ref().with_mut(|node| (*node).waker.take());
            drop(waits);
            drop(waker);
        }
        false
    }
}

impl Drop for Wait<'_> {
    // A wait for room that a notification took off its list, and that its
    // owner drops without having tried for the room, passes the notification
    // on, so that the room it announced is not lost to the waits behind it.
    fn drop(&mut self) {
        // SAFETY: A dropped value is not moved again.
        let this = unsafe { Pin::new_unchecked(self) };
        let kind = this.kind;
        let registry = this.registry;
        if this.unlist() && kind == Kind::Room {
            registry.notify_room(1);
        }
    }
}
