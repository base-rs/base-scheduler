// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::shared::{PARKED, RECEIVER_GONE, SENDERS_GONE, Shared, WAKING};
use crate::sync::{Arc, Ordering, fence};
use crate::{Cancellation, Cancelled, budget};
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

/// The receiving side of a [`bounded_queue`](crate::bounded_queue()): one consumer, which takes values in batches.
///
/// It may move to another thread or task, but only its owner receives, which is what lets it keep its place in the
/// ring to itself and read every value it takes without contention.
pub struct QueueReceiver<T> {
    pub(super) shared: Arc<Shared<T>>,
    // The position of the next value to take.
    pub(super) head: usize,
    // `ready_values` lends values out, so the receiver is `Sync` only when they are.
    _values: PhantomData<T>,
}

impl<T> QueueReceiver<T> {
    pub(super) fn new(shared: Arc<Shared<T>>) -> Self {
        Self {
            shared,
            head: 0,
            _values: PhantomData,
        }
    }

    /// Move the values ready now, oldest first and at most `count_limit` of them, into `into`, without waiting, and
    /// return how many. It spends nothing of the [cooperative budget](crate::budget).
    ///
    /// ```
    /// use base_scheduler::bounded_queue;
    ///
    /// let (sender, mut receiver) = bounded_queue(4);
    /// for value in 0..3 {
    ///     sender.try_send(value).unwrap();
    /// }
    /// let mut received = Vec::new();
    /// assert_eq!(receiver.try_receive(2, |value| received.push(value)), 2);
    /// assert_eq!(receiver.try_receive(2, |value| received.push(value)), 1);
    /// assert_eq!(received, [0, 1, 2]);
    /// ```
    #[inline]
    pub fn try_receive(&mut self, count_limit: usize, mut into: impl FnMut(T)) -> usize {
        self.shared.drain(&mut self.head, count_limit, &mut into)
    }

    /// Receive a batch: move up to `count_limit` values into `into` once any is ready, and return how many, or wait.
    /// It returns 0 once every sender is gone and the queue is empty, and at once for a `count_limit` of 0.
    ///
    /// A batch spends one unit of the [cooperative budget](crate::budget), however many values it moves. Waiting
    /// stores the task's waker, cloning it only when it changed, and is woken once, by the first value or the last
    /// sender's drop; a receiver polled and waiting again while a sender is still waking it may be woken once more.
    /// Pre-cancellation returns [`Cancelled`] without receiving; values ready when it is polled
    /// win over a cancellation requested while it waited, unless that poll gives way to the budget.
    ///
    /// ```
    /// use base_scheduler::{Cancellation, bounded_queue};
    /// # futures_lite::future::block_on(async {
    ///
    /// let (sender, mut receiver) = bounded_queue(4);
    /// sender.try_send(1).unwrap();
    /// drop(sender);
    /// let mut sum = 0;
    /// assert_eq!(receiver.receive(4, |value| sum += value, &Cancellation::never()).await, Ok(1));
    /// assert_eq!(receiver.receive(4, |value| sum += value, &Cancellation::never()).await, Ok(0));
    /// assert_eq!(sum, 1);
    /// # });
    /// ```
    pub fn receive<'a, F: FnMut(T) + 'a>(
        &'a mut self,
        count_limit: usize,
        into: F,
        cancellation: &'a Cancellation,
    ) -> impl Future<Output = Result<usize, Cancelled>> + 'a {
        Receiving {
            receiver: self,
            count_limit,
            into,
            cancellation,
            started: false,
            cancelled: None,
            wait: Cancellation::cancelled,
        }
    }

    /// Poll for a batch, as [`receive`](Self::receive) waits for one, for a library's own future that waits on the
    /// queue among other things. `Ready(0)` means every sender is gone and the queue is empty, or a `count_limit` of 0.
    #[inline]
    pub fn poll_receive(
        &mut self,
        context: &mut Context<'_>,
        count_limit: usize,
        mut into: impl FnMut(T),
    ) -> Poll<usize> {
        if count_limit == 0 {
            return Poll::Ready(0);
        }
        let progress = ready!(budget::poll_proceed(context));
        let poll = self.poll_drain(context, count_limit, &mut into);
        if poll.is_ready() {
            progress.made_progress();
        }
        poll
    }

    // Drain, or park and look again.
    #[inline]
    fn poll_drain(
        &mut self,
        context: &mut Context<'_>,
        limit: usize,
        into: &mut impl FnMut(T),
    ) -> Poll<usize> {
        let shared = &*self.shared;
        let state = &shared.control().state;
        let mut current = state.load(Ordering::Acquire);
        if current & PARKED != 0 {
            // Polled again while parked, as after another wake: take the waker
            // back, unless a sender is waking it.
            current = state.fetch_and(!PARKED, Ordering::Acquire) & !PARKED;
        }
        let count = shared.drain(&mut self.head, limit, into);
        if count != 0 {
            return Poll::Ready(count);
        }
        // Once every sender is gone, the Acquire load saw all they sent.
        if current & SENDERS_GONE != 0 {
            return Poll::Ready(0);
        }
        self.park(context, current, limit, into)
    }

    #[cold]
    #[inline(never)]
    fn park(
        &mut self,
        context: &mut Context<'_>,
        current: usize,
        limit: usize,
        into: &mut impl FnMut(T),
    ) -> Poll<usize> {
        let shared = &*self.shared;
        let state = &shared.control().state;
        if current & WAKING != 0 {
            // A sender is waking the waker stored before, and one that finds
            // this parked meanwhile leaves the wake to it: park, if it is
            // this task's.
            // SAFETY: Only the receiver writes the cell.
            if !unsafe { shared.stored_waker_wakes(context) } {
                // Another task's, as after the receiver moved: wake this one,
                // and look again when polled, which spins until that sender is
                // done, so loom must let it run.
                #[cfg(all(test, loom))]
                loom::thread::yield_now();
                context.waker().wake_by_ref();
                return Poll::Pending;
            }
        } else {
            // SAFETY: The receiver observed neither `PARKED` nor `WAKING` with
            // Acquire ordering, and only it sets `PARKED`.
            unsafe { shared.store_waker(context) };
        }
        // Release: a sender that finds `PARKED` finds the waker.
        let previous = state.fetch_or(PARKED, Ordering::AcqRel);
        fence(Ordering::SeqCst);
        #[cfg(test)]
        super::shared::race::at(super::shared::race::Point::Parked);
        let count = shared.drain(&mut self.head, limit, into);
        if count != 0 || previous & SENDERS_GONE != 0 {
            // Ready after all: no wake is needed. A sender that took `PARKED`
            // meanwhile wakes the task once, needlessly.
            state.fetch_and(!PARKED, Ordering::Relaxed);
            return Poll::Ready(count);
        }
        Poll::Pending
    }

    /// The values ready to receive now, oldest first, without receiving them: such as to frame what a batch would
    /// take before taking it. What is ready stays ready until this receiver takes it.
    ///
    /// ```
    /// use base_scheduler::bounded_queue;
    ///
    /// let (sender, receiver) = bounded_queue(4);
    /// sender.try_send(3).unwrap();
    /// sender.try_send(4).unwrap();
    /// assert_eq!(receiver.ready_values().sum::<i32>(), 7);
    /// ```
    pub fn ready_values(&self) -> impl Iterator<Item = &T> + '_ {
        self.shared.ready(self.head)
    }

    /// Whether every sender is gone. Values sent before may still be queued.
    pub fn is_closed(&self) -> bool {
        self.shared.control().state.load(Ordering::Acquire) & SENDERS_GONE != 0
    }
}

impl<T> Drop for QueueReceiver<T> {
    // Refuses later sends, wakes every waiting sender, and drops what is
    // queued on this thread. A value that a racing sender publishes after this
    // is dropped with the ring, by whichever side goes last.
    fn drop(&mut self) {
        let shared = &*self.shared;
        let control = shared.control();
        // `fetch_update` is deprecated for `try_update`, which neither this
        // crate's minimum Rust version nor loom has.
        #[allow(deprecated)]
        let (Ok(state) | Err(state)) =
            control
                .state
                .fetch_update(Ordering::Acquire, Ordering::Relaxed, |state| {
                    Some((state | RECEIVER_GONE) & !PARKED)
                });
        if state & WAKING == 0 {
            // SAFETY: Neither bit is set any more, observed with Acquire
            // ordering; a waking sender's waker stays for the ring to drop.
            drop(unsafe { shared.take_waker() });
        }
        control.registry.close();
        shared.discard(&mut self.head);
    }
}

// The future of `receive`, written out so that a batch that is ready costs the
// batch and its checks: it waits on the cancellation only once it waits for
// values, through the signal's watch or `never` without a future, and makes
// the future of `wait`, which is `Cancellation::cancelled`, in place only for
// a plain signal.
struct Receiving<'a, T, F, M, W> {
    receiver: &'a mut QueueReceiver<T>,
    count_limit: usize,
    into: F,
    cancellation: &'a Cancellation,
    // Whether the first poll has checked the cancellation.
    started: bool,
    // The plain signal's wait, pinned once made.
    cancelled: Option<W>,
    wait: M,
}

impl<'a, T, F, M, W> Future for Receiving<'a, T, F, M, W>
where
    F: FnMut(T),
    M: Fn(&'a Cancellation) -> W,
    W: Future<Output = ()>,
{
    type Output = Result<usize, Cancelled>;

    #[inline]
    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: Only the cancellation's wait is pinned: it is made in place
        // and never moved.
        let this = unsafe { self.get_unchecked_mut() };
        if !this.started {
            this.started = true;
            this.cancellation.check()?;
        }
        if let Poll::Ready(count) =
            this.receiver
                .poll_receive(context, this.count_limit, &mut this.into)
        {
            return Poll::Ready(Ok(count));
        }
        let cancelled = match this.cancellation.poll_watched(context) {
            Some(poll) => poll,
            None => {
                let wait = this
                    .cancelled
                    .get_or_insert_with(|| (this.wait)(this.cancellation));
                // SAFETY: As above.
                unsafe { Pin::new_unchecked(wait) }.poll(context)
            }
        };
        cancelled.map(|()| Err(Cancelled))
    }
}

impl<T> fmt::Debug for QueueReceiver<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("QueueReceiver")
            .field("length_limit", &self.shared.length())
            .field("is_closed", &self.is_closed())
            .finish()
    }
}
