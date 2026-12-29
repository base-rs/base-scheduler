// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// Compiled twice: by `notification.rs` against the standard library's
// primitives, and by its loom model against loom's, through `super::sync`.

use super::sync::{AtomicPtr, AtomicUsize, Mutex, Ordering, UnsafeCell};
use std::{
    io, ptr,
    task::{Context, Poll, RawWakerVTable, Waker},
};

// The slot's waiter is registered, and a notification wakes its waker.
pub(super) const ARMED: usize = 1;
// Held by the slot's waiter while it writes or empties the slot. A
// notification then wakes nothing: a polling waiter observes its generation,
// and an abandoning one needs no wake.
pub(super) const REPLACING: usize = 2;
// A notification is waking the slot's waker, which no waiter may replace.
pub(super) const WAKING: usize = 4;
// The list may hold waiters.
const LISTED: usize = 8;
const BUSY: usize = ARMED | REPLACING | WAKING;
// Notifications advance the generation, by which the slot's waiter tells
// that one has completed its wait. It wraps after 2^60 notifications, or 2^28
// with 32-bit words: a slot listener kept after its wait completed, through
// that many notifications, would then take a later generation for its own.
// So a waiter replacing, releasing or abandoning the slot also requires the
// slot to be armed, and free while it takes it, as it always is for its own
// unwrapped generation. A wrap can then at worst lose a wake, the stale
// listener's or the slot's current waiter's, or complete the current
// waiter's wait spuriously; it never shares the slot or leaks a waker.
const GENERATION: usize = 16;
pub(super) const GENERATION_MASK: usize = !(GENERATION - 1);

pub(super) struct Entry {
    id: usize,
    waker: Waker,
}
#[derive(Default)]
pub(super) struct List {
    // Highest issued ID, never reused even when a slot is recycled.
    pub(super) last_id: usize,
    pub(super) entries: Vec<Option<Entry>>,
}

/// A broadcast notification with registration and waker storage in one step.
///
/// A direction has one waiter almost always, so the first keeps its waker in
/// a slot which needs no lock; waiters which find it in use are listed under a
/// lock. The slot holds a waker only while its waiter waits: a notification
/// takes it out and wakes it by value, as tokio's `ScheduledIo` and futures'
/// `AtomicWaker` do, and a waiter which leaves takes its own, so that a socket
/// which outlives its waiter does not keep the waiter's task alive. All
/// arbitrary waker callbacks run outside the lock and outside any exclusive use
/// of the slot, including clone and drop.
pub(crate) struct Notification {
    pub(super) state: AtomicUsize,
    // Used only by the waiter holding `REPLACING`, or the notification
    // holding `WAKING`, each exclusively. Empty unless a waiter is armed in it
    // or holds `REPLACING`, or a notification holds `WAKING`.
    slot: UnsafeCell<Option<Waker>>,
    // The slot's waker's identity, which its waiter compares with its own
    // without reading the slot. A null vtable means the slot is empty.
    slot_data: AtomicPtr<()>,
    slot_vtable: AtomicPtr<RawWakerVTable>,
    pub(super) list: Mutex<List>,
    notified_through: AtomicUsize,
}
// SAFETY: The slot is shared only as the state's flags allow; see its field.
unsafe impl Sync for Notification {}

impl Notification {
    pub(crate) fn new() -> Self {
        Self {
            state: AtomicUsize::new(0),
            slot: UnsafeCell::new(None),
            slot_data: AtomicPtr::new(ptr::null_mut()),
            slot_vtable: AtomicPtr::new(ptr::null_mut()),
            list: Mutex::new(List::default()),
            notified_through: AtomicUsize::new(0),
        }
    }
    pub(crate) fn listen(&self) -> Listener<'_> {
        Listener {
            notification: self,
            key: None,
            #[cfg(test)]
            before_drop_lock: None,
            #[cfg(test)]
            before_repoll_lock: None,
            #[cfg(test)]
            before_replaced: None,
        }
    }
    // `try_update` is newer than the supported Rust 1.88 toolchain.
    #[allow(deprecated)]
    pub(crate) fn notify(&self) {
        // Always a read-modify-write, even with no waiter: a waiter's
        // registration either precedes it, and is woken, or follows it, and
        // observes everything published before it.
        let (Ok(previous) | Err(previous)) =
            self.state
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                    let woken = if state & (ARMED | REPLACING) == ARMED {
                        WAKING
                    } else {
                        0
                    };
                    Some((state.wrapping_add(GENERATION) & !(ARMED | LISTED)) | woken)
                });
        if previous & (ARMED | REPLACING) == ARMED {
            // `WAKING` keeps waiters from the slot until it is cleared, and the
            // waiter which armed it wrote it before.
            let waker = self.take().expect("an armed slot holds a waker");
            self.state.fetch_and(!WAKING, Ordering::Release);
            waker.wake();
        }
        if previous & LISTED != 0 {
            self.notify_listed();
        }
    }
    fn notify_listed(&self) {
        let mut first = None;
        let mut rest = Vec::new();
        {
            let mut list = self.list.lock().unwrap();
            for entry in &mut list.entries {
                if let Some(entry) = entry.take() {
                    if first.is_none() {
                        first = Some(entry.waker);
                    } else {
                        rest.push(entry.waker);
                    }
                }
            }
            list.entries.clear();
            // Detached listeners need no lock on completion/drop. New
            // registrations get higher IDs, including when reusing a slot.
            self.notified_through.store(list.last_id, Ordering::Release);
        }
        if let Some(waker) = first {
            waker.wake();
        }
        for waker in rest {
            waker.wake();
        }
    }
    // Empty the slot, holding `REPLACING` or `WAKING` exclusively.
    fn take(&self) -> Option<Waker> {
        self.slot_vtable.store(ptr::null_mut(), Ordering::Relaxed);
        self.slot_data.store(ptr::null_mut(), Ordering::Relaxed);
        // SAFETY: The caller's flag makes it the slot's only user.
        self.slot.with_mut(|slot| unsafe { &mut *slot }.take())
    }
    // Whether the slot holds a waker which wakes the same task as `waker`. Its
    // armed waiter alone fills it, so only that waiter's answer is stable.
    // Equal data and vtable are taken to wake the same task, as `will_wake`
    // and tokio take them. Another waiter's equal waker can be read here only
    // once that waiter has claimed the slot: if it is this one's task, that
    // claim came before this poll, which then observes the notification it
    // awaited.
    fn holds(&self, waker: &Waker) -> bool {
        self.slot_data.load(Ordering::Relaxed) == waker.data().cast_mut()
            && ptr::eq(self.slot_vtable.load(Ordering::Relaxed), waker.vtable())
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Key {
    // Armed in the slot in this generation.
    Slot(usize),
    // Listed with this ID at this index.
    Listed(usize, usize),
}

pub(crate) struct Listener<'a> {
    notification: &'a Notification,
    pub(super) key: Option<Key>,
    // Force the cancellation/notification interleaving without timing assumptions.
    #[cfg(test)]
    pub(super) before_drop_lock: Option<Box<dyn FnOnce() + Send + Sync + 'a>>,
    // Likewise, a notification after a registered listener's lock-free check.
    #[cfg(test)]
    pub(super) before_repoll_lock: Option<Box<dyn FnOnce() + Send + Sync + 'a>>,
    // Likewise, a notification while this listener writes the slot.
    #[cfg(test)]
    pub(super) before_replaced: Option<Box<dyn FnOnce() + Send + Sync + 'a>>,
}
impl Listener<'_> {
    fn notified(&self) -> bool {
        match self.key {
            None => false,
            Some(Key::Slot(generation)) => {
                self.notification.state.load(Ordering::Acquire) & GENERATION_MASK != generation
            }
            Some(Key::Listed(id, _)) => {
                id <= self.notification.notified_through.load(Ordering::Acquire)
            }
        }
    }
    pub(crate) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.notified() {
            return Poll::Ready(Ok(()));
        }
        match self.key {
            Some(Key::Slot(generation)) => self.repoll_slot(generation, cx),
            Some(Key::Listed(id, index)) => self.repoll(id, index, cx),
            None => match self.claim(cx) {
                Some(result) => result,
                None => self.list(cx),
            },
        }
    }

    // Arm the slot, unless another waiter uses it or a notification is
    // waking it.
    #[allow(deprecated)]
    fn claim(&mut self, cx: &mut Context<'_>) -> Option<Poll<io::Result<()>>> {
        // Clone before claiming the slot: even cloning a custom waker can
        // reenter the notifier. A notification then precedes this
        // registration, which it does not cover.
        let waker = cx.waker().clone();
        let claimed = self
            .notification
            .state
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                (state & BUSY == 0).then_some(state | ARMED | REPLACING)
            });
        match claimed {
            Ok(state) => {
                let generation = state & GENERATION_MASK;
                self.key = Some(Key::Slot(generation));
                Some(self.replace(generation, waker))
            }
            Err(_) => {
                drop(waker);
                None
            }
        }
    }

    // Write the slot's waker, holding `ARMED` and `REPLACING`.
    #[allow(deprecated)]
    fn replace(&mut self, generation: usize, waker: Waker) -> Poll<io::Result<()>> {
        let notification = self.notification;
        let (data, vtable) = (waker.data(), waker.vtable());
        // SAFETY: `ARMED` and `REPLACING` make this waiter the slot's only
        // user: no other waiter claims it, and a notification does not read it.
        let replaced = notification
            .slot
            .with_mut(|slot| unsafe { &mut *slot }.replace(waker));
        notification.slot_data.store(data.cast_mut(), Ordering::Relaxed);
        notification
            .slot_vtable
            .store(ptr::from_ref(vtable).cast_mut(), Ordering::Relaxed);
        #[cfg(test)]
        if let Some(callback) = self.before_replaced.take() {
            callback();
        }
        // Release the slot armed, unless a notification while replacing
        // cleared `ARMED` and woke nothing, for this poll to observe; the
        // waiter then still holds `REPLACING`, and empties the slot first.
        let released = notification
            .state
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                (state & (GENERATION_MASK | ARMED) == generation | ARMED)
                    .then_some(state & !REPLACING)
            });
        let (result, left) = match released {
            Ok(_) => (Poll::Pending, None),
            Err(_) => {
                let left = notification.take();
                notification.state.fetch_and(!REPLACING, Ordering::Release);
                (Poll::Ready(Ok(())), left)
            }
        };
        // Dropped after the slot's exclusive use: dropping a custom waker can
        // reenter the notifier.
        drop((replaced, left));
        result
    }

    // Armed in the slot, polled again: with the waker the slot holds, as a
    // task polls almost always, this costs nothing; with another, it replaces
    // the slot's waker, unless a notification has completed this wait since.
    #[allow(deprecated)]
    fn repoll_slot(&mut self, generation: usize, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.notification.holds(cx.waker()) {
            return Poll::Pending;
        }
        let replacement = cx.waker().clone();
        let replacing = self.notification.state.fetch_update(
            Ordering::AcqRel,
            Ordering::Acquire,
            |state| {
                (state & GENERATION_MASK == generation && state & BUSY == ARMED)
                    .then_some(state | REPLACING)
            },
        );
        if replacing.is_ok() {
            self.replace(generation, replacement)
        } else {
            drop(replacement);
            Poll::Ready(Ok(()))
        }
    }

    fn list(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        // Clone before taking the lock, as for the slot.
        let mut replacement = Some(cx.waker().clone());
        let result = {
            let mut list = self.notification.list.lock().unwrap();
            if let Some(id) = list.last_id.checked_add(1) {
                list.last_id = id;
                let entry = Some(Entry {
                    id,
                    waker: replacement.take().unwrap(),
                });
                let index = match list.entries.iter().position(Option::is_none) {
                    Some(index) => {
                        list.entries[index] = entry;
                        index
                    }
                    None => {
                        list.entries.push(entry);
                        list.entries.len() - 1
                    }
                };
                self.key = Some(Key::Listed(id, index));
                // A notification which clears this after it drains the list
                // either finds this entry or precedes this registration.
                self.notification
                    .state
                    .fetch_or(LISTED, Ordering::AcqRel);
                Poll::Pending
            } else {
                Poll::Ready(Err(io::Error::other("readiness listener IDs exhausted")))
            }
        };
        drop(replacement);
        result
    }

    // A listed listener, polled again. A task polls it with the waker it
    // registered on almost every poll, which needs no clone: `will_wake` only
    // compares, so it may run under the lock, where a clone may not. Another
    // waker is cloned after releasing the lock, as a registration's is, and
    // installed by a second pass, which rechecks the notification the clone
    // may have published.
    fn repoll(&mut self, id: usize, index: usize, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        #[cfg(test)]
        if let Some(callback) = self.before_repoll_lock.take() {
            callback();
        }
        let mut replacement = None;
        loop {
            let mut list = self.notification.list.lock().unwrap();
            if self.notified() {
                drop(list);
                drop(replacement);
                return Poll::Ready(Ok(()));
            }
            let entry = list.entries[index].as_mut().unwrap();
            debug_assert_eq!(entry.id, id);
            if entry.waker.will_wake(cx.waker()) {
                return Poll::Pending;
            }
            match replacement.take() {
                Some(replacement) => {
                    let replaced = std::mem::replace(&mut entry.waker, replacement);
                    drop(list);
                    drop(replaced);
                    return Poll::Pending;
                }
                None => {
                    drop(list);
                    replacement = Some(cx.waker().clone());
                }
            }
        }
    }
}

impl Drop for Listener<'_> {
    #[allow(deprecated)]
    fn drop(&mut self) {
        match self.key {
            None => {}
            // A wait abandoned before its notification disarms the slot and
            // takes its waker out, holding `REPLACING` meanwhile, which keeps
            // waiters and notifications from the slot.
            Some(Key::Slot(generation)) => {
                let disarmed = self.notification.state.fetch_update(
                    Ordering::AcqRel,
                    Ordering::Acquire,
                    |state| {
                        (state & GENERATION_MASK == generation && state & BUSY == ARMED)
                            .then_some((state & !ARMED) | REPLACING)
                    },
                );
                if disarmed.is_ok() {
                    let waker = self.notification.take();
                    self.notification
                        .state
                        .fetch_and(!REPLACING, Ordering::Release);
                    // Dropped after the slot's exclusive use.
                    drop(waker);
                }
            }
            Some(Key::Listed(id, index)) => {
                if self.notified() {
                    return;
                }
                #[cfg(test)]
                if let Some(callback) = self.before_drop_lock.take() {
                    callback();
                }
                let entry = {
                    let mut list = self.notification.list.lock().unwrap();
                    if self.notified() {
                        None
                    } else {
                        debug_assert_eq!(list.entries[index].as_ref().unwrap().id, id);
                        list.entries[index].take()
                    }
                };
                drop(entry);
            }
        }
    }
}
