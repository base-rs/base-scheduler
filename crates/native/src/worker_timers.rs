// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{
    spin_lock::SpinGuard,
    task_service::Shared,
    worker::{self, WorkerState},
};
use base_scheduler::{Cancellation, Clock, OperationResult};
use base_scheduler_timers::local::{TimerKey, TimerQueue};
use std::{
    future::{Future, poll_fn},
    io,
    pin::pin,
    sync::{Arc, atomic::Ordering},
    task::{Poll, Waker},
    time::{Duration, Instant},
};

/// Published when a worker's queue holds no live deadline.
pub(crate) const NO_DEADLINE: u64 = u64::MAX;

/// Wakers collected under one queue lock by an expiry pass.
const BATCH: usize = 256;

pub(crate) fn closed() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "clock is closed")
}

pub(crate) fn now(_shared: &Shared) -> Instant {
    #[cfg(test)]
    if let Some(now) = *_shared.paused.lock().unwrap() {
        return now;
    }
    Instant::now()
}

/// A reusable output buffer for [`expire`]. It must keep spare capacity.
pub(crate) fn buffer() -> Vec<Waker> {
    Vec::with_capacity(BATCH)
}

// Clock nanoseconds since the scheduler's epoch. Earlier instants are already due; distant ones clamp below `NO_DEADLINE`.
fn nanos(worker: &WorkerState, instant: Instant) -> u64 {
    instant
        .saturating_duration_since(worker.timers.epoch)
        .as_nanos()
        .min(u128::from(NO_DEADLINE - 1)) as u64
}

// Nothing panics while a queue is locked: wakers are invoked and dropped only after unlocking.
fn lock(worker: &WorkerState) -> SpinGuard<'_, TimerQueue<Waker>> {
    worker.timers.queue.lock()
}

/// The registrations each worker's queue holds before refusing one. Every queue reserves the same capacity, and never grows, so the first worker's, which construction requires, stands for all; reading it takes that queue's lock, which keeps it out of `Shared`, whose layout the hot paths depend on.
pub(crate) fn capacity(shared: &Shared) -> usize {
    lock(&shared.workers[0]).capacity()
}

// The published deadline is a lower bound of the queue's earliest live deadline. Registration lowers it under the queue lock, and every pass that flushes the queue refreshes it exactly. Release leaves it early, which can only cause a redundant check. Every change is offered to the stall monitor, which wakes only for a deadline earlier than its plan. Both return whether the monitor needs waking; the caller unparks it after unlocking, keeping the syscall out of the critical section.
fn lower(shared: &Shared, worker: &WorkerState, deadline: Instant) -> (bool, bool) {
    let deadline = nanos(worker, deadline);
    if deadline < worker.timers.deadline.load(Ordering::Relaxed) {
        worker.timers.deadline.store(deadline, Ordering::Relaxed);
        (true, shared.monitor.needs_wake(deadline))
    } else {
        (false, false)
    }
}

fn refresh(
    shared: &Shared,
    worker: &WorkerState,
    queue: &mut TimerQueue<Waker>,
) -> (Option<Instant>, bool) {
    let next = queue.next_deadline();
    let closed = worker.timers.closed.load(Ordering::Relaxed);
    // A closed queue keeps publishing zero while timers remain, so a stuck owner's queue is drained without waiting for their real deadlines.
    let published = match next {
        Some(_) if closed => 0,
        Some(deadline) => nanos(worker, deadline),
        None => NO_DEADLINE,
    };
    let previous = worker.timers.deadline.load(Ordering::Relaxed);
    // Stall detection relies on the published deadline never being later than the earliest live deadline. Every insertion lowers it and removals only raise the true earliest, so the exact value can never fall below the bound it replaces. A failure here means a path inserted a timer without lowering the published deadline.
    debug_assert!(
        previous <= published,
        "published deadline {previous} was later than the queue's earliest {published}"
    );
    let mut wake = false;
    if published != previous {
        worker.timers.deadline.store(published, Ordering::Relaxed);
        wake = shared.monitor.needs_wake(published);
    }
    (next, wake)
}

/// The current clock in the nanoseconds used for published deadlines.
pub(crate) fn clock(shared: &Shared) -> u64 {
    nanos(&shared.workers[0], now(shared))
}

/// A worker's published deadline, read under its queue lock, or `None` if the lock is busy.
pub(crate) fn try_published(worker: &WorkerState) -> Option<u64> {
    let _queue = worker.timers.queue.try_lock()?;
    Some(worker.timers.deadline.load(Ordering::Relaxed))
}

// The current time if the published deadline has passed. Reading it needs no lock: a stale value delays collection only until the next pass, and an idle owner computes its wait under the lock. `expire` checks for no deadline before it calls the pass; within the pass, none is published here after a full batch empties the queue, or once the owner or a rescuer drains it between that check and this one, and the pass returns without reading the clock.
fn due(shared: &Shared, worker: &WorkerState) -> Option<Instant> {
    let deadline = worker.timers.deadline.load(Ordering::Relaxed);
    if deadline == NO_DEADLINE {
        return None;
    }
    let now = now(shared);
    (deadline <= nanos(worker, now)).then_some(now)
}

/// A key in one worker's queue. Keys never migrate; updates and release lock that queue from whichever thread holds the key.
#[derive(Clone, Copy)]
pub(crate) struct Key {
    owner: usize,
    key: TimerKey,
}

pub(crate) fn update(shared: &Shared, key: Key, waker: Waker) {
    let result = lock(&shared.workers[key.owner]).update(key.key, waker);
    match result {
        Ok(previous) => crate::panic::discard(previous),
        // Expiry or closure can overtake an update. Its new context must still be notified.
        Err(replacement) => crate::panic::contain(|| replacement.wake()),
    }
}

pub(crate) fn release(shared: &Shared, key: Key) {
    let waker = lock(&shared.workers[key.owner]).release(key.key);
    crate::panic::discard(waker);
}

/// A key released on drop. It borrows the scheduler rather than cloning its `Arc`: every worker would otherwise update one shared reference count on each registration and release. A sleep future already borrows its scheduler, so the borrow costs nothing.
pub(crate) struct Registration<'a> {
    shared: &'a Shared,
    key: Key,
}
impl Registration<'_> {
    pub(crate) fn update(&self, waker: Waker) {
        update(self.shared, self.key, waker);
    }

    /// Keep the key without releasing it, for a holder that owns the scheduler itself.
    pub(crate) fn into_key(self) -> Key {
        let key = self.key;
        std::mem::forget(self);
        key
    }
}
impl Drop for Registration<'_> {
    fn drop(&mut self) {
        release(self.shared, self.key);
    }
}

/// Register on the current worker's queue, or on a round-robin worker's queue from any other thread.
pub(crate) fn register<'a>(
    shared: &'a Arc<Shared>,
    deadline: Instant,
    waker: Waker,
) -> io::Result<Registration<'a>> {
    let current = worker::current(shared);
    let owner = current.unwrap_or_else(|| {
        shared.timer_next.fetch_add(1, Ordering::Relaxed) % shared.workers.len()
    });
    let worker = &shared.workers[owner];
    let mut queue = lock(worker);
    // A worker drains its queue under this lock after observing closure, so either that drain removes this registration or this check rejects it.
    if worker.timers.closed.load(Ordering::Relaxed) {
        drop(queue);
        crate::panic::discard(waker);
        return Err(closed());
    }
    let result = queue.try_schedule(deadline, waker);
    let (lowered, wake_monitor) = if result.is_ok() {
        lower(shared, worker, deadline)
    } else {
        (false, false)
    };
    drop(queue);
    if wake_monitor {
        shared.monitor.unpark();
    }
    let key = result.map_err(|waker| {
        crate::panic::discard(waker);
        io::Error::new(io::ErrorKind::WouldBlock, "worker timer queue is full")
    })?;
    // An idle owner advertises sleep before computing its wait under the queue lock, so either it observed this deadline or this wake observes it sleeping.
    if lowered && current != Some(owner) {
        worker.wake();
    }
    Ok(Registration {
        shared,
        key: Key { owner, key },
    })
}

async fn wait(shared: &Arc<Shared>, deadline: Instant) -> io::Result<()> {
    let mut cached = poll_fn(|context| Poll::Ready(context.waker().clone())).await;
    let registration = register(shared, deadline, cached.clone())?;
    poll_fn(|context| {
        if !cached.will_wake(context.waker()) {
            let replacement = context.waker().clone();
            let previous = std::mem::replace(&mut cached, replacement.clone());
            crate::panic::discard(previous);
            registration.update(replacement);
        }
        Poll::Pending
    })
    .await
}

/// Invoke the wakers of `owner`'s expired timers, or of every timer once the scheduler is closed, and return how many were invoked.
///
/// The owner waits for its queue lock. A rescuer (`rescue`) skips a queue that is locked, because its holder is already making progress. Wakers run after the lock is released.
///
/// The owner calls this at the top of every turn, and within a batch when `may_be_due` says a deadline may have passed. At the top of a turn it almost always finds no deadline published and its queue open, so that check is inlined into the caller and the pass itself is not. The check makes the same Relaxed loads as the pass's own first check: a timer registered from another thread lowers the deadline under the queue lock, so a busy owner sees it on a following turn, and an idle one computes its wait under that lock.
#[inline]
pub(crate) fn expire(
    shared: &Arc<Shared>,
    owner: usize,
    expired: &mut Vec<Waker>,
    rescue: bool,
) -> usize {
    if idle(&shared.workers[owner]) {
        return 0;
    }
    expire_queue(shared, owner, expired, rescue)
}

/// Whether worker `worker`'s published deadline may have passed, or its queue has closed, for its owner's checks within a batch. It compares instants: `cache` holds the instant of the deadline last compared, so a check while the deadline is unchanged costs a clock read and a comparison, without `nanos`'s arithmetic. `expire` decides precisely.
#[inline]
pub(crate) fn may_be_due(
    shared: &Shared,
    worker: &WorkerState,
    cache: &std::cell::Cell<(u64, Option<Instant>)>,
) -> bool {
    let deadline = worker.timers.deadline.load(Ordering::Relaxed);
    if deadline == NO_DEADLINE {
        return worker.timers.closed.load(Ordering::Relaxed);
    }
    let (cached, mut at) = cache.get();
    if cached != deadline {
        // A deadline beyond `Instant`'s range, `None`, never falls due; on the platforms std supports, 2^64 nanoseconds after the epoch are within it.
        at = worker
            .timers
            .epoch
            .checked_add(std::time::Duration::from_nanos(deadline));
        cache.set((deadline, at));
    }
    at.is_some_and(|at| now(shared) >= at)
}

/// Whether a pass of `expire` would find no deadline published and the queue open, and so return at once.
#[inline]
fn idle(worker: &WorkerState) -> bool {
    worker.timers.deadline.load(Ordering::Relaxed) == NO_DEADLINE
        && !worker.timers.closed.load(Ordering::Relaxed)
}

// The pass of `expire`, once a deadline is published or the queue is closed.
#[inline(never)]
fn expire_queue(
    shared: &Arc<Shared>,
    owner: usize,
    expired: &mut Vec<Waker>,
    rescue: bool,
) -> usize {
    let worker = &shared.workers[owner];
    let mut fired = 0;
    loop {
        // Once closure is observed, drain without trusting the published deadline.
        let now = if worker.timers.closed.load(Ordering::Relaxed) {
            None
        } else {
            let Some(now) = due(shared, worker) else {
                return fired;
            };
            Some(now)
        };
        let mut queue = if rescue {
            let Some(queue) = worker.timers.queue.try_lock() else {
                return fired;
            };
            queue
        } else {
            lock(worker)
        };
        if let Some(now) = now {
            queue.pop_expired_batch(now, expired);
        } else {
            for _ in expired.len()..expired.capacity() {
                let Some(waker) = queue.pop() else { break };
                expired.push(waker);
            }
        }
        let (_, wake_monitor) = refresh(shared, worker, &mut queue);
        drop(queue);
        if wake_monitor {
            shared.monitor.unpark();
        }
        let full = expired.len() == expired.capacity();
        fired += expired.len();
        for waker in expired.drain(..) {
            crate::panic::contain(|| waker.wake());
        }
        if !full {
            return fired;
        }
    }
}

/// Reject later registrations on `owner`'s queue. Closure calls this for every queue before it publishes scheduler closure.
pub(crate) fn close(shared: &Shared, owner: usize) {
    let worker = &shared.workers[owner];
    let queue = lock(worker);
    worker.timers.closed.store(true, Ordering::Relaxed);
    // Closure makes every remaining timer due, so the stall monitor watches a busy owner and drains its queue if it is stuck.
    let wake_monitor = !queue.is_empty() && {
        worker.timers.deadline.store(0, Ordering::Relaxed);
        shared.monitor.needs_wake(0)
    };
    drop(queue);
    if wake_monitor {
        shared.monitor.unpark();
    }
}

/// The owner's wait bound, computed under its queue lock after advertising sleep.
pub(crate) fn timeout(shared: &Arc<Shared>, owner: usize) -> Option<Duration> {
    let worker = &shared.workers[owner];
    let mut queue = lock(worker);
    let (next, wake_monitor) = refresh(shared, worker, &mut queue);
    // Closure may have followed this worker's last timer pass; its remaining timers are due now. Closure sets the flag under this lock before waking workers, so either this sees it or that wake sees this worker sleeping.
    let closed = worker.timers.closed.load(Ordering::Relaxed) && next.is_some();
    drop(queue);
    if wake_monitor {
        shared.monitor.unpark();
    }
    if closed {
        return Some(Duration::ZERO);
    }
    next.map(|deadline| deadline.saturating_duration_since(now(shared)))
}

/// Live registrations in `owner`'s queue.
#[cfg(all(test, not(loom)))]
pub(crate) fn len(shared: &Shared, owner: usize) -> usize {
    lock(&shared.workers[owner]).len()
}

impl<S: crate::Selector> Clock for crate::NativeScheduler<S> {
    fn now(&self) -> Instant {
        now(&self.tasks.shared)
    }

    async fn sleep_until(
        &self,
        deadline: Instant,
        cancellation: &Cancellation,
    ) -> OperationResult<()> {
        cancellation.check()?;
        let mut waiting = pin!(wait(&self.tasks.shared, deadline));
        let mut cancelled = pin!(cancellation.cancelled());
        let mut first = true;
        poll_fn(|context| {
            // After waiting starts, observing expiry wins concurrent cancellation or closure.
            if self.now() >= deadline {
                // A deadline that has passed by the first poll completes without waiting, so it spends the budget.
                // Refused, it gives way once and completes when polled again, so that it still fires beside an
                // operation that spends the budget on every poll.
                if std::mem::take(&mut first)
                    && base_scheduler::budget::poll_proceed(context)
                        .map(base_scheduler::budget::Progress::made_progress)
                        .is_pending()
                {
                    return Poll::Pending;
                }
                return Poll::Ready(Ok(()));
            }
            first = false;
            if cancelled.as_mut().poll(context).is_ready() {
                return Poll::Ready(Err(base_scheduler::Cancelled.into()));
            }
            if self.tasks.shared.is_closed() {
                return Poll::Ready(Err(closed().into()));
            }
            waiting.as_mut().poll(context).map_err(Into::into)
        })
        .await
    }
}

#[cfg(all(test, not(loom)))]
mod tests;

mod native_timer;
pub use native_timer::NativeTimer;
