// Released under the MIT License.
// Copyright, 2026-2027, by Samuel Williams.

use crate::{Cancelled, Clock};
use event::Event;
use std::cell::RefCell;
use std::future::{Future, pending, poll_fn};
use std::pin::pin;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::task::{Context, Poll, Waker};
use std::time::Instant;

// A signal's states. Transitions happen under the family lock and only move forward.
const ACTIVE: u8 = 0;
// A stop has been requested: ordinary work treats the signal as cancelled.
const STOPPING: u8 = 1;
// The stop was forced, or cancellation requested directly.
const CANCELLED: u8 = 2;

struct Node {
    state: AtomicU8,
    // Whether this node ignores its ancestors' stop requests, following only forcing.
    deferred: bool,
    // The waits for this node to stop or be forced, which a stop or forcing wakes.
    event: Event,
    // What only a stop needs, allocated when the node first stops or deferred
    // work first waits for one, so that signals never stopped stay small.
    stop: OnceLock<Box<Stop>>,
    // Serialize child registration and cancellation across this signal family.
    tree: Arc<Mutex<()>>,
    // Children retain ancestors, but ancestors only hold weak child references.
    parent: Option<Arc<Node>>,
    // This node's slot in its parent's children.
    index: usize,
    children: Mutex<Children>,
    // The watches made from this node's signals, which cancelling wakes.
    watches: Mutex<Slots<Arc<Watch>>>,
}

// Weak child registrations, addressed by a slot each child records.
#[derive(Default)]
struct Children {
    slots: Vec<Option<Weak<Node>>>,
    free: Vec<usize>,
}

impl Children {
    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.slots.iter().all(Option::is_none)
    }
    fn next(&self) -> usize {
        self.free.last().copied().unwrap_or(self.slots.len())
    }
    fn insert(&mut self, child: Weak<Node>) {
        match self.free.pop() {
            Some(index) => self.slots[index] = Some(child),
            None => self.slots.push(Some(child)),
        }
    }
    fn remove(&mut self, index: usize) {
        // A live child keeps its slot until it drops, and a cancelled parent
        // takes every slot and registers no further children.
        if let Some(slot) = self.slots.get_mut(index) {
            *slot = None;
            self.free.push(index);
        }
    }
}

#[derive(Default)]
struct Stop {
    // The deadline of the stop this node was asked for, changed under the family lock.
    deadline: Mutex<Option<Instant>>,
    // The `stop_requested` waits of a deferred node, woken when a stop reaches
    // it, its own or an ancestor's, and when it is forced.
    event: Event,
    // The wakers of `enforce_deadline` calls, woken outside every lock when the
    // node stops, its deadline moves earlier, or it is forced. They are not
    // listed waits, since a deadline moving earlier wakes them again.
    // Each call keeps a slot, which it removes when its future is dropped; a woken
    // slot is empty until the call registers again.
    enforcers: Mutex<Slots<Option<Waker>>>,
}

impl Stop {
    fn enforcers(&self) -> MutexGuard<'_, Slots<Option<Waker>>> {
        self.enforcers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

// An `enforce_deadline` call's registration, removed when the call's future is dropped.
struct Enforcer<'a> {
    stop: &'a Stop,
    slot: usize,
}

impl<'a> Enforcer<'a> {
    fn new(stop: &'a Stop) -> Self {
        let slot = stop.enforcers().insert(|_| None);
        Self { stop, slot }
    }

    fn register(&self, waker: &Waker) {
        let mut enforcers = self.stop.enforcers();
        let entry = enforcers.slots[self.slot]
            .as_mut()
            .expect("a registered enforcer keeps its slot");
        if !entry
            .as_ref()
            .is_some_and(|current| current.will_wake(waker))
        {
            *entry = Some(waker.clone());
        }
    }
}

impl Drop for Enforcer<'_> {
    fn drop(&mut self) {
        self.stop.enforcers().remove(self.slot);
    }
}

// What a call to `Node::stop` changed.
#[derive(Clone, Copy, PartialEq)]
enum Stopped {
    Unchanged,
    // The node went from active to stopping.
    Started,
    // An existing stop's deadline moved earlier.
    Earlier,
}

impl Node {
    fn new(
        tree: Arc<Mutex<()>>,
        parent: Option<Arc<Node>>,
        index: usize,
        deferred: bool,
        state: u8,
        deadline: Option<Instant>,
    ) -> Self {
        Self {
            state: AtomicU8::new(state),
            deferred,
            event: Event::default(),
            stop: deadline.map_or_else(OnceLock::new, |deadline| {
                OnceLock::from(Box::new(Stop {
                    deadline: Mutex::new(Some(deadline)),
                    ..Stop::default()
                }))
            }),
            tree,
            parent,
            index,
            children: Mutex::new(Children::default()),
            watches: Mutex::new(Slots::default()),
        }
    }

    #[inline]
    fn is_active(&self) -> bool {
        self.state.load(Ordering::Acquire) == ACTIVE
    }

    fn stop_state(&self) -> &Stop {
        self.stop.get_or_init(Box::default)
    }

    fn deadline(&self) -> Option<Instant> {
        self.stop
            .get()
            .and_then(|stop| *stop.deadline.lock().unwrap_or_else(PoisonError::into_inner))
    }

    fn live_children(&self) -> Vec<Arc<Node>> {
        self.children
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .slots
            .iter()
            .flatten()
            .filter_map(Weak::upgrade)
            .collect()
    }

    // Under the family lock: start stopping, or bring an existing stop's deadline
    // forward; deadlines only move earlier. A stop without a deadline allocates no
    // stop state, which reads as no deadline.
    fn stop(&self, deadline: Option<Instant>) -> Stopped {
        match (self.state.load(Ordering::Acquire), deadline) {
            (ACTIVE, None) => {
                if let Some(stop) = self.stop.get() {
                    *stop.deadline.lock().unwrap_or_else(PoisonError::into_inner) = None;
                }
                self.state.store(STOPPING, Ordering::Release);
                Stopped::Started
            }
            (ACTIVE, Some(deadline)) => {
                *self
                    .stop_state()
                    .deadline
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) = Some(deadline);
                self.state.store(STOPPING, Ordering::Release);
                Stopped::Started
            }
            (STOPPING, Some(deadline)) => {
                let mut current = self
                    .stop_state()
                    .deadline
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if current.is_some_and(|current| current <= deadline) {
                    return Stopped::Unchanged;
                }
                *current = Some(deadline);
                Stopped::Earlier
            }
            _ => Stopped::Unchanged,
        }
    }

    // Whether a stop has reached this node: its own, or for a deferred node, one
    // requested of an ancestor it is deferred from.
    fn is_stop_requested(&self) -> bool {
        if !self.is_active() {
            return true;
        }
        // Every deferred node has a parent: a deferred child of `never` is independent.
        let mut node = self;
        while let Some(parent) = node.parent.as_deref().filter(|_| node.deferred) {
            if !parent.is_active() {
                return true;
            }
            node = parent;
        }
        false
    }

    // Wake deferred work waiting for a stop to reach this node, if any waits.
    fn notify_stop(&self) {
        if let Some(stop) = self.stop.get() {
            stop.event.notify();
        }
    }

    // Wake the `enforce_deadline` calls waiting on this node, if any.
    fn wake_enforcers(&self) {
        if let Some(stop) = self.stop.get() {
            let wakers: Vec<Waker> = stop
                .enforcers()
                .slots
                .iter_mut()
                .flatten()
                .filter_map(Option::take)
                .collect();
            wakers.into_iter().for_each(Waker::wake);
        }
    }

    // Create the stop state under the family lock, so that a stop or forcing either
    // finds it to notify or happens before the caller's check, which then sees it.
    fn stop_state_for_waiting(&self) -> &Stop {
        if self.stop.get().is_none() {
            let _tree = self.tree.lock().unwrap_or_else(PoisonError::into_inner);
            self.stop_state();
        }
        self.stop_state()
    }

    // Wake every wait for this node's cancellation, and its watches.
    fn notify(&self) {
        self.event.notify();
        self.notify_stop();
        self.wake_enforcers();
        let wakers: Vec<Waker> = self
            .watches
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .slots
            .iter()
            .flatten()
            .flat_map(|watch| watch.take())
            .collect();
        wakers.into_iter().for_each(Waker::wake);
    }
}

// Which of a node's waits a notification wakes.
#[derive(Clone, Copy)]
enum Notification {
    // Every wait for the node's cancellation, its watches and its stop waits.
    All,
    // Only `enforce_deadline` calls, for a deadline moving earlier.
    Deadline,
    // Only stop waits, for a stop reaching a deferred node.
    Stop,
}

// Nodes to notify, and which of their waits.
type Notifications = Vec<(Arc<Node>, Notification)>;

thread_local! {
    // Notifications made while this thread is already delivering, as by a waker
    // that stops or forces a signal when woken.
    static PENDING: RefCell<Option<Notifications>> = const { RefCell::new(None) };
}

// Deliver notifications after the family lock is released. Each event wakes its
// waits after releasing its own lock, so a waker may make any signal call. One
// that notifies again, as by forcing the stop that woke it, has its notifications
// queued on this thread and delivered after the delivery in progress, so that
// delivery never nests however wakes chain, and a call made within a wake returns
// before its own waiters are woken. A waker that panics during delivery leaves the
// waits its event had not yet taken listed, for its next notification, and loses
// the notifications queued behind it, including those made by the wakes of the
// waits taken with it, which are still woken. Once
// this thread's queue has been destroyed, as when a thread-local destructor
// cancels a signal at thread exit, notifications are delivered directly, nested in
// the delivery that made them.
fn deliver(notifications: Notifications) {
    let mut notifications = Some(notifications);
    let queued = PENDING.try_with(|pending| {
        let mut pending = pending.borrow_mut();
        match pending.as_mut() {
            Some(queue) => {
                queue.extend(notifications.take().into_iter().flatten());
                true
            }
            None => {
                *pending = Some(Vec::new());
                false
            }
        }
    });
    let Some(mut batch) = notifications else {
        return;
    };
    if queued.is_err() {
        notify_each(batch);
        return;
    }
    // Leaves this thread free to deliver again however delivery ends, as by a waker's panic.
    struct Delivering;
    impl Drop for Delivering {
        fn drop(&mut self) {
            let _ = PENDING.try_with(|pending| pending.borrow_mut().take());
        }
    }
    let _delivering = Delivering;
    while !batch.is_empty() {
        notify_each(batch);
        batch = PENDING
            .try_with(|pending| pending.borrow_mut().as_mut().map(std::mem::take))
            .ok()
            .flatten()
            .unwrap_or_default();
    }
}

fn notify_each(notifications: Notifications) {
    for (node, notification) in notifications {
        match notification {
            Notification::All => node.notify(),
            Notification::Deadline => node.wake_enforcers(),
            Notification::Stop => node.notify_stop(),
        }
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let mut index = self.index;
        let mut parent = self.parent.take();
        // Release an exclusively owned ancestor chain without recursive drops.
        while let Some(node) = parent {
            // A slot is reused only after its child's destruction removes it, so the index cannot alias a later registration.
            node.children
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(index);
            index = node.index;
            match Arc::try_unwrap(node) {
                Ok(mut node) => {
                    parent = node.parent.take();
                }
                Err(_) => break,
            }
        }
    }
}

/// A runtime-independent, cooperative cancellation signal.
///
/// Clones share a persistent cancellation state. Child signals receive ancestor cancellation, but cancelling a child does not cancel its parent or siblings. Dropping a signal does not request cancellation. Signals neither own tasks nor abort futures; callers decide how to respond and separately await completion.
///
/// ```
/// use base_scheduler::{Cancellation, Cancelled};
///
/// let system = Cancellation::new();
/// let server = system.child();
/// assert!(server.cancel());
/// assert_eq!(server.check(), Err(Cancelled));
/// assert!(!system.is_cancelled());
/// assert!(system.cancel());
/// ```
///
/// A task that waits on one signal many times, such as a connection whose reads,
/// writes and handler waits all share its server's cancellation, can [`watch`](Self::watch)
/// it once, so that its waits share one registration rather than each registering.
///
/// A signal wakes its waiters after releasing every lock, so within `wake` a waker may poll or drop any wait, on the signal that woke it or another, as may a wake it causes in turn, such as a [`HeapBufferPool`](crate::HeapBufferPool)'s when the waker returns a slot. Notifications made within a wake, as by `cancel`, are delivered after it.
pub struct Cancellation {
    node: Option<Arc<Node>>,
    // The registration this value's waits share, for a value made by `watch`.
    watch: Option<Arc<Watch>>,
}

/// Clones share the signal, but not a watch: a clone of a watched signal is plain.
impl Clone for Cancellation {
    fn clone(&self) -> Self {
        Self {
            node: self.node.clone(),
            watch: None,
        }
    }
}

impl Drop for Cancellation {
    fn drop(&mut self) {
        if let (Some(node), Some(watch)) = (&self.node, &self.watch) {
            node.watches
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(watch.slot);
        }
    }
}

impl Cancellation {
    /// Create an independent, uncancelled signal.
    pub fn new() -> Self {
        Self {
            node: Some(Arc::new(Node::new(
                Arc::new(Mutex::new(())),
                None,
                0,
                false,
                ACTIVE,
                None,
            ))),
            watch: None,
        }
    }

    /// Create a signal which cannot be cancelled and requires no allocation. `cancel` always returns false and `cancelled` remains pending forever.
    pub const fn never() -> Self {
        Self {
            node: None,
            watch: None,
        }
    }

    /// Whether this signal can never be cancelled. This is true for [`Self::never`] and its clones; its children are independently cancellable. Backends can omit cancellation registration for these signals.
    pub const fn is_never(&self) -> bool {
        self.node.is_none()
    }

    /// Create a signal cancelled by this signal or any of its ancestors. A child of an already-cancelled signal starts cancelled. A child of a never-cancelled signal is an independent, cancellable signal.
    ///
    /// The child follows stop requests too: when this signal is asked to stop with [`cancel_by`](Self::cancel_by), the child stops with the same deadline, and a child of a stopping signal starts stopping.
    pub fn child(&self) -> Self {
        self.make_child(false)
    }

    /// Create a child that ignores its ancestors' stop requests, and is cancelled only when one of them is forced: by [`cancel`](Self::cancel), directly or at a stop's deadline. Give it to work that should finish what it started when its owner is asked to stop, such as a connection's exchange in progress. Work under it that never finishes by itself learns of the stop through [`stop_requested`](Self::stop_requested).
    ///
    /// A stop or cancellation requested of the deferred child itself applies as usual, and its own children follow it as any children do. A deferred child of [`never`](Self::never) is an independent, cancellable signal.
    ///
    /// ```
    /// use base_scheduler::Cancellation;
    ///
    /// let server = Cancellation::new();
    /// let stop = server.child();
    /// let io = stop.deferred_child();
    /// server.cancel_by(None);
    /// assert!(stop.is_cancelled());
    /// assert!(!io.is_cancelled());
    /// assert!(server.cancel());
    /// assert!(io.is_cancelled());
    /// ```
    pub fn deferred_child(&self) -> Self {
        self.make_child(true)
    }

    fn make_child(&self, deferred: bool) -> Self {
        let Some(parent) = &self.node else {
            return Self::new();
        };
        let _tree = parent.tree.lock().unwrap_or_else(PoisonError::into_inner);
        let mut children = parent
            .children
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let (state, deadline) = match parent.state.load(Ordering::Acquire) {
            CANCELLED => (CANCELLED, None),
            STOPPING if !deferred => (STOPPING, parent.deadline()),
            _ => (ACTIVE, None),
        };
        let child = Arc::new(Node::new(
            Arc::clone(&parent.tree),
            Some(Arc::clone(parent)),
            children.next(),
            deferred,
            state,
            deadline,
        ));
        // A cancelled parent has taken its children and registers no more.
        if state != CANCELLED {
            children.insert(Arc::downgrade(&child));
        }
        Self {
            node: Some(child),
            watch: None,
        }
    }

    /// Keep this signal for new work, as a new child of its parent would be, if nothing else holds it and it is neither cancelled nor stopping: returns true if it is kept, and false otherwise, when the caller makes a new child instead. A deferred child whose ancestor is asked to stop is not itself stopping, so it is kept, as a new one would be. Renewing takes no lock and allocates nothing, where making a child takes two locks and an allocation, and dropping it a third lock, so an owner that gives each of a run of jobs a child, such as a connection giving each of its streams one, can keep a job's child for the next once the job is done with it.
    ///
    /// A signal is kept only once no clone, watch or child of it is left, and it is not itself watched. It keeps its place among its parent's children, so its parent's cancellation and stop requests still reach it, and stays deferred if it is a [deferred child](Self::deferred_child); a signal made by [`new`](Self::new) is kept as a new one. [`never`](Self::never) is never kept, since a child of it is cancellable.
    ///
    /// A driver that hands out many children of one parent can keep its finished ones in a [`CancellationPool`](crate::CancellationPool), which renews the oldest for each new job.
    ///
    /// ```
    /// use base_scheduler::Cancellation;
    ///
    /// let connection = Cancellation::new();
    /// let mut stream = connection.child();
    /// let handler = stream.clone();
    /// // While the stream's handler holds it, it is not renewed.
    /// assert!(!stream.renew());
    /// drop(handler);
    /// assert!(stream.renew());
    /// stream.cancel();
    /// // A cancelled signal is not renewed: the next stream gets a new child.
    /// if !stream.renew() {
    ///     stream = connection.child();
    /// }
    /// assert!(!stream.is_cancelled());
    /// ```
    #[must_use = "a signal that is not kept may be cancelled or shared; make a new child instead"]
    #[inline]
    pub fn renew(&mut self) -> bool {
        let Some(node) = &self.node else {
            return false;
        };
        if self.watch.is_some() || Arc::strong_count(node) != 1 {
            return false;
        }
        // Each clone, watch and child holds the node, and each wait borrows a
        // value that does. This fence pairs with the release in the drop of the
        // last of them, as `Arc`'s own drop does, so that a cancellation or
        // stop requested through a clone before it was dropped is seen below.
        // A cancellation or stop of an ancestor that comes later reaches the
        // kept signal as it would a new child, through its parent's children.
        std::sync::atomic::fence(Ordering::Acquire);
        node.is_active()
    }

    // For the pool's tests: the node this signal holds, to tell signals apart, and
    // the number of children registered with it.
    #[cfg(test)]
    pub(crate) fn node_address(&self) -> *const () {
        self.node
            .as_ref()
            .map_or(std::ptr::null(), |node| Arc::as_ptr(node).cast())
    }
    #[cfg(test)]
    pub(crate) fn registered_child_count(&self) -> usize {
        self.node.as_ref().map_or(0, |node| {
            let children = node.children.lock().unwrap_or_else(PoisonError::into_inner);
            children.slots.iter().flatten().count()
        })
    }

    // What `CancellationPool::recycle` makes of a signal given back to a pool of
    // `parent`'s children: a spare to keep, a finished signal to drop, or one that
    // is not a plain, unwatched child of `parent`. A pool must keep none of those:
    // `renew` would hand out another parent's child or a deferred child as
    // `parent`'s, and could never renew a watched value or `never`.
    #[inline]
    pub(crate) fn recycled_for(&self, parent: &Self) -> Recycled {
        let Some(node) = &self.node else {
            return Recycled::Foreign;
        };
        // A child of `never` is an independent signal, with no parent.
        let address =
            |node: &Option<Arc<Node>>| node.as_ref().map_or(std::ptr::null(), Arc::as_ptr);
        let child_of_parent = address(&node.parent) == address(&parent.node);
        if !child_of_parent || node.deferred || self.watch.is_some() {
            Recycled::Foreign
        } else if node.is_active() {
            Recycled::Spare
        } else {
            Recycled::Finished
        }
    }

    /// The same signal, watched: every wait on the returned value shares one
    /// registration with the first task that waits on it, so that task's later
    /// waits take no lock, clone no waker and allocate nothing. Waits by other
    /// tasks are still woken, at the cost of a lock each.
    ///
    /// Call it once in the task that waits, and pass the value by reference to
    /// its operations. Its clones and children are plain, so a watch is never
    /// shared by accident. A watch of [`never`](Self::never) is `never`.
    ///
    /// ```
    /// use base_scheduler::Cancellation;
    ///
    /// let server = Cancellation::new();
    /// // In each connection's task:
    /// let connection = server.child().watch();
    /// assert!(connection.is_watched());
    /// assert!(!connection.clone().is_watched());
    /// ```
    pub fn watch(&self) -> Self {
        let Some(node) = &self.node else {
            return Self::never();
        };
        let mut watches = node.watches.lock().unwrap_or_else(PoisonError::into_inner);
        let mut watch = None;
        watches.insert(|slot| {
            let created = Arc::new(Watch {
                slot,
                owner: OnceLock::new(),
                wakers: Mutex::new(Wakers::default()),
            });
            // Lock once during setup, rather than on the first wait: on some
            // platforms a mutex allocates its storage when first locked.
            drop(created.wakers());
            watch = Some(Arc::clone(&created));
            created
        });
        drop(watches);
        Self {
            node: Some(Arc::clone(node)),
            watch,
        }
    }

    /// Whether this value was made by [`watch`](Self::watch), so its waits share a registration.
    pub fn is_watched(&self) -> bool {
        self.watch.is_some()
    }

    /// Poll for cancellation without a future, for operations that keep their
    /// own state across waits. For a watched signal, this is ready once it is
    /// cancelled, and otherwise ensures that cancelling it wakes `context`'s
    /// waker, through its watch. For [`never`](Self::never) it is pending.
    /// For a plain signal it returns `None`, registering nothing: wait on it
    /// through [`cancelled`](Self::cancelled), whose future keeps the registration.
    pub fn poll_watched(&self, context: &mut Context<'_>) -> Option<Poll<()>> {
        match (&self.node, &self.watch) {
            (None, _) => Some(Poll::Pending),
            (Some(node), Some(watch)) => Some(watch.poll(node, context)),
            (Some(_), None) => None,
        }
    }

    /// Request a graceful stop of this signal and its descendants, to be forced no later than `deadline`, or only when its owner calls [`cancel`](Self::cancel) if `deadline` is `None`.
    ///
    /// A stopping signal reports itself cancelled to [`is_cancelled`](Self::is_cancelled), [`check`](Self::check), [`cancelled`](Self::cancelled) and its watches, so ordinary work stops as it does on `cancel`. Its children follow the stop with the same deadline, except [deferred children](Self::deferred_child), which continue until the stop is forced. On a stopping signal, a call can only bring the deadline earlier; a later deadline, or `None`, changes nothing. On a cancelled signal it does nothing.
    ///
    /// The signal never forces itself: each owner forces the signals it owns at their deadline, with [`enforce_deadline`](Self::enforce_deadline) or by calling `cancel`. Returns true when the call starts the stop or moves its deadline earlier. Waiters are woken after the family lock is released; a call made by a waker that a signal's notification is waking returns before its own waiters are woken, which happens once that wake returns.
    pub fn cancel_by(&self, deadline: Option<Instant>) -> bool {
        let Some(root) = &self.node else {
            return false;
        };
        let tree = root.tree.lock().unwrap_or_else(PoisonError::into_inner);
        let change = root.stop(deadline);
        if change == Stopped::Unchanged {
            return false;
        }
        // A node's deadline is never later than its stopping parent's, so the walk
        // stops at children the stop does not change.
        let mut pending = vec![(Arc::clone(root), change)];
        let mut changed = Vec::new();
        let mut deferred = Vec::new();
        while let Some((node, change)) = pending.pop() {
            for child in node.live_children() {
                if child.deferred {
                    // A deferred child and its deferred descendants observe a new stop without following it.
                    if change == Stopped::Started {
                        deferred.push(child);
                    }
                } else {
                    match child.stop(deadline) {
                        Stopped::Unchanged => {}
                        change => pending.push((child, change)),
                    }
                }
            }
            changed.push((node, change));
        }
        let mut index = 0;
        while let Some(node) = deferred.get(index) {
            let descendants: Vec<_> = node
                .live_children()
                .into_iter()
                .filter(|child| child.deferred)
                .collect();
            deferred.extend(descendants);
            index += 1;
        }
        drop(tree);
        let mut notifications: Vec<_> = changed
            .into_iter()
            .map(|(node, change)| {
                // Only `enforce_deadline` follows a stopping node's deadline.
                let kind = match change {
                    Stopped::Started => Notification::All,
                    _ => Notification::Deadline,
                };
                (node, kind)
            })
            .collect();
        notifications.extend(deferred.into_iter().map(|node| (node, Notification::Stop)));
        deliver(notifications);
        true
    }

    /// The deadline of the stop this signal was asked for, by [`cancel_by`](Self::cancel_by) on it or an ancestor it follows, or `None` if it has not been asked to stop or was given no deadline. A deferred child reports only a stop requested of itself. A forced signal keeps reporting its stop's deadline, while signals created after the forcing report none.
    pub fn deadline(&self) -> Option<Instant> {
        self.node.as_ref().and_then(|node| node.deadline())
    }

    /// Force this signal and all its descendants to cancel, including [deferred children](Self::deferred_child). Returns true when it moves the signal from active or stopping to cancelled, so a stopping signal can still be forced, and false if it is already cancelled. Waiters are woken after the entire family lock is released; a call made by a waker that a signal's notification is waking returns before its own waiters are woken, which happens once that wake returns. Concurrent observers may see propagation in progress, but all descendants are cancelled when this call returns. This does not wait for their work.
    pub fn cancel(&self) -> bool {
        let Some(root) = &self.node else {
            return false;
        };
        let tree = root.tree.lock().unwrap_or_else(PoisonError::into_inner);
        if root.state.load(Ordering::Acquire) == CANCELLED {
            return false;
        }
        let mut pending = vec![Arc::clone(root)];
        let mut cancelled = Vec::new();
        while let Some(node) = pending.pop() {
            node.state.store(CANCELLED, Ordering::Release);
            pending.extend(
                std::mem::take(&mut *node.children.lock().unwrap_or_else(PoisonError::into_inner))
                    .slots
                    .into_iter()
                    .flatten()
                    .filter_map(|child| child.upgrade()),
            );
            cancelled.push(node);
        }
        drop(tree);
        deliver(
            cancelled
                .into_iter()
                .map(|node| (node, Notification::All))
                .collect(),
        );
        true
    }

    /// Whether cancellation has been requested, or a stop that this signal follows.
    #[inline]
    pub fn is_cancelled(&self) -> bool {
        self.node
            .as_ref()
            .is_some_and(|node| node.state.load(Ordering::Acquire) != ACTIVE)
    }

    /// Check for cancellation at an explicit cooperative cancellation point.
    #[inline]
    pub fn check(&self) -> Result<(), Cancelled> {
        if self.is_cancelled() {
            Err(Cancelled)
        } else {
            Ok(())
        }
    }

    /// Wait for cancellation using standard future polling and wakeups. This future is immediately ready if already cancelled, and becomes ready when a stop this signal follows is requested. Dropping the wait unregisters it without cancelling the signal or other waiters. Its registration is retained inline in the future, without a separate allocation. A watched signal's wait uses its watch instead, registering nothing of its own.
    pub async fn cancelled(&self) {
        let Some(node) = &self.node else {
            return pending().await;
        };
        if let Some(watch) = &self.watch {
            return poll_fn(|context| watch.poll(node, context)).await;
        }
        // Registers before its last check, preserving a racing cancellation.
        node.event.wait(|| !node.is_active()).await;
    }

    /// Wait until a stop is requested of this signal or, for a [deferred child](Self::deferred_child), of an ancestor it defers, or until it is cancelled. On any other signal this is [`cancelled`](Self::cancelled). On a deferred child it lets work that must finish, but never does by itself, wind down when asked, while the child stays uncancelled until the stop is forced. A deferred child's wait registers on the child's own list, even when watched, and its first wait allocates the child's stop state.
    ///
    /// ```
    /// use base_scheduler::Cancellation;
    /// # futures_lite::future::block_on(async {
    ///
    /// let server = Cancellation::new();
    /// let io = server.child().deferred_child();
    /// server.cancel_by(None);
    /// io.stop_requested().await;
    /// assert!(!io.is_cancelled());
    /// # });
    /// ```
    pub async fn stop_requested(&self) {
        let Some(node) = &self.node else {
            return pending().await;
        };
        // Each registers before its last check, preserving a racing stop.
        if node.deferred {
            if node.is_stop_requested() {
                return;
            }
            let stop = node.stop_state_for_waiting();
            stop.event.wait(|| node.is_stop_requested()).await;
        } else if let Some(watch) = &self.watch {
            poll_fn(|context| watch.poll(node, context)).await;
        } else {
            node.event.wait(|| !node.is_active()).await;
        }
    }

    /// Force this signal at the deadline of the stop it was asked for, waiting on `clock` until then, and return once it is cancelled, whether by this call or by anyone else. Run it beside the work an owner supervises, on the child signal the owner made for that work.
    ///
    /// While the signal has no stop, or a stop without a deadline, this waits for one. When the deadline moves earlier, it waits for the earlier one. Its waits on `clock` are not cancellable, since the signal it enforces already reads as cancelled; a wait that fails, as when the scheduler has closed, forces the signal at once. For [`never`](Self::never), this never completes.
    pub async fn enforce_deadline(&self, clock: &impl Clock) {
        let Some(node) = &self.node else {
            return pending().await;
        };
        if node.state.load(Ordering::Acquire) == CANCELLED {
            return;
        }
        let stop = node.stop_state_for_waiting();
        let enforcer = Enforcer::new(stop);
        let never = Self::never();
        let mut sleep = pin!(None);
        let mut sleeping_until = None;
        let reached = poll_fn(|context| {
            enforcer.register(context.waker());
            // Read after registering, so that a stop or a deadline change is not missed.
            let state = node.state.load(Ordering::Acquire);
            if state == CANCELLED {
                return Poll::Ready(false);
            }
            let Some(deadline) = node.deadline().filter(|_| state == STOPPING) else {
                return Poll::Pending;
            };
            if sleeping_until != Some(deadline) {
                sleep.set(Some(clock.sleep_until(deadline, &never)));
                sleeping_until = Some(deadline);
            }
            sleep
                .as_mut()
                .as_pin_mut()
                .expect("a sleep was started for the deadline")
                .poll(context)
                .map(|_| true)
        })
        .await;
        if reached {
            self.cancel();
        }
    }
}

// Values addressed by the slot each records, with released slots reused.
struct Slots<T> {
    slots: Vec<Option<T>>,
    free: Vec<usize>,
}

impl<T> Default for Slots<T> {
    fn default() -> Self {
        Self {
            slots: Vec::new(),
            free: Vec::new(),
        }
    }
}

impl<T> Slots<T> {
    fn insert(&mut self, value: impl FnOnce(usize) -> T) -> usize {
        match self.free.pop() {
            Some(index) => {
                self.slots[index] = Some(value(index));
                index
            }
            None => {
                let index = self.slots.len();
                self.slots.push(Some(value(index)));
                index
            }
        }
    }

    fn remove(&mut self, index: usize) {
        self.slots[index] = None;
        self.free.push(index);
    }
}

// One registration shared by every wait on a watched signal. The first waker to
// wait is its owner's: a wait whose waker will wake the owner's takes no lock.
// A wait with another waker, as from another task, is added to the others,
// under the lock, so that it is still woken.
struct Watch {
    slot: usize,
    // The owner's waker data and vtable addresses, compared as `Waker::will_wake` does.
    owner: OnceLock<(usize, usize)>,
    wakers: Mutex<Wakers>,
}

#[derive(Default)]
struct Wakers {
    owner: Option<Waker>,
    // Each with the identity of the waker it was cloned from, compared as the owner's is.
    others: Vec<((usize, usize), Waker)>,
}

fn identity(waker: &Waker) -> (usize, usize) {
    (
        waker.data() as usize,
        std::ptr::from_ref(waker.vtable()) as usize,
    )
}

impl Watch {
    fn wakers(&self) -> MutexGuard<'_, Wakers> {
        self.wakers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn poll(&self, node: &Node, context: &mut Context<'_>) -> Poll<()> {
        let waker = context.waker();
        let identity = identity(waker);
        // The owner's waits register nothing more.
        if self.owner.get() != Some(&identity) {
            let mut wakers = self.wakers();
            let owner = *self.owner.get_or_init(|| {
                wakers.owner = Some(waker.clone());
                identity
            });
            if owner != identity && !wakers.others.iter().any(|(other, _)| *other == identity) {
                wakers.others.push((identity, waker.clone()));
            }
        }
        // Checked after registering. Cancelling sets the flag before it takes
        // the registered wakers, under their lock, to wake them: either it finds
        // this waker, or this observes the flag. The owner is woken at most once,
        // and its next poll observes the flag.
        if !node.is_active() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }

    fn take(&self) -> impl Iterator<Item = Waker> {
        let mut wakers = self.wakers();
        let owner = wakers.owner.take();
        let others = std::mem::take(&mut wakers.others);
        owner
            .into_iter()
            .chain(others.into_iter().map(|(_, waker)| waker))
    }
}

// See `Cancellation::recycled_for`.
pub(crate) enum Recycled {
    // An active, plain, unwatched child of the pool's parent.
    Spare,
    // Such a child, cancelled or stopping, which can never be renewed.
    Finished,
    // Another parent's child or a deferred child, which `renew` would hand out as
    // the parent's, or a watched value or `never`, which it could never renew.
    Foreign,
}

impl Default for Cancellation {
    fn default() -> Self {
        Self::new()
    }
}

pub(crate) mod event;

#[cfg(test)]
mod tests;
