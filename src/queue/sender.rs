// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::shared::{PARKED, RECEIVER_GONE, SENDERS_GONE, Shared};
use super::waiters::{Kind, Listed, Place, Wait};
use crate::sync::{Arc, Ordering, fence};
use crate::{Cancellation, QueueSendError, QueueTrySendError, budget};
use std::fmt;
use std::future::{Future, poll_fn};
use std::mem::ManuallyDrop;
use std::pin::{Pin, pin};
use std::task::{Context, Poll};

/// The sending side of a [`bounded_queue`](crate::bounded_queue()): cloned for each producer, and usable from any
/// thread or task.
///
/// A send moves its value into a slot of the queue's ring, allocating nothing, and wakes the receiver only if it waits.
pub struct QueueSender<T> {
    pub(super) shared: Arc<Shared<T>>,
}

impl<T> QueueSender<T> {
    /// Queue `value` without waiting, or return it: [`Full`](QueueTrySendError::Full) when the queue holds its length
    /// limit, and [`Closed`](QueueTrySendError::Closed) once the receiver is gone.
    ///
    /// ```
    /// use base_scheduler::{QueueTrySendError, bounded_queue};
    ///
    /// let (sender, receiver) = bounded_queue(1);
    /// assert!(sender.try_send(1).is_ok());
    /// assert!(matches!(sender.try_send(2), Err(QueueTrySendError::Full(2))));
    /// drop(receiver);
    /// assert!(matches!(sender.try_send(2), Err(QueueTrySendError::Closed(2))));
    /// ```
    #[inline]
    pub fn try_send(&self, value: T) -> Result<(), QueueTrySendError<T>> {
        let shared = &*self.shared;
        if shared.control().state.load(Ordering::Relaxed) & RECEIVER_GONE != 0 {
            return Err(QueueTrySendError::Closed(value));
        }
        match shared.push(value) {
            Ok(()) => {
                shared.wake_receiver();
                Ok(())
            }
            Err(value) => Err(QueueTrySendError::Full(value)),
        }
    }

    /// Queue `value`, waiting while the queue is full, or return it: [`Closed`](QueueSendError::Closed) once the
    /// receiver is gone, and [`Cancelled`](QueueSendError::Cancelled) if `cancellation` is requested first.
    ///
    /// A send that finds room at once spends a unit of the [cooperative budget](crate::budget), so a producer whose
    /// queue never fills still gives way; a send that waits gives the unit back, and spends none once woken and queued.
    ///
    /// Sends waiting for room wait without allocating, and are woken oldest first as the receiver frees slots. A send
    /// that has not waited may take a slot freed for a woken one, which then keeps its place, ahead of every send that
    /// began waiting after it: the order holds among waiting sends, not between them and new ones. Pre-cancellation
    /// returns the value without queuing it; dropping the future before it completes drops the value unqueued.
    ///
    /// ```
    /// use base_scheduler::{Cancellation, bounded_queue};
    /// # futures_lite::future::block_on(async {
    ///
    /// let (sender, mut receiver) = bounded_queue(8);
    /// sender.send("hello", &Cancellation::never()).await.unwrap();
    /// let mut received = Vec::new();
    /// receiver.receive(8, |value| received.push(value), &Cancellation::never()).await.unwrap();
    /// assert_eq!(received, ["hello"]);
    /// # });
    /// ```
    pub fn send<'a>(
        &'a self,
        value: T,
        cancellation: &'a Cancellation,
    ) -> impl Future<Output = Result<(), QueueSendError<T>>> + 'a {
        Sending {
            sender: self,
            cancellation,
            value: Some(value),
            waiting: ManuallyDrop::new(None),
            wait_for_room: Self::wait_for_room,
        }
    }

    // Wait for room, then queue the value.
    async fn wait_for_room(
        &self,
        value: T,
        cancellation: &Cancellation,
    ) -> Result<(), QueueSendError<T>> {
        let mut value = Some(value);
        let mut wait = pin!(Wait::new(&self.shared.control().registry, Kind::Room));
        let mut cancelled = pin!(cancellation.cancelled());
        // Where the wait goes on the list: at the back the first time, and in
        // its turn once a drain has woken it, so that a wait whose room a send
        // that had not waited took keeps its place.
        let mut place = Place::Back;
        poll_fn(|context| {
            if cancelled.as_mut().poll(context).is_ready() {
                return Poll::Ready(Err(QueueSendError::Cancelled(take(&mut value))));
            }
            if wait.as_mut().poll_notified(context).is_pending() {
                return Poll::Pending;
            }
            // Not listed yet, or taken off by a drain: look for room.
            match self.try_send(take(&mut value)) {
                Ok(()) => return Poll::Ready(Ok(())),
                Err(QueueTrySendError::Closed(back)) => {
                    return Poll::Ready(Err(QueueSendError::Closed(back)));
                }
                Err(QueueTrySendError::Full(back)) => value = Some(back),
            }
            if wait.as_mut().list(context, place) == Listed::Closed {
                return Poll::Ready(Err(QueueSendError::Closed(take(&mut value))));
            }
            place = Place::Turn;
            // Listed: look again, so that either this finds the room or the
            // drain that makes it finds the wait listed. A receiver that went
            // meanwhile wakes the wait, which then finds it gone.
            fence(Ordering::SeqCst);
            match self.try_send(take(&mut value)) {
                Ok(()) => {
                    // A notification that took the wait off meanwhile may
                    // have announced another slot than the one this value
                    // took, as a drain before the listing freed this one:
                    // pass it on, so that the wait behind is not left waiting
                    // beside free room.
                    if wait.as_mut().unlist() {
                        self.shared.control().registry.notify_room(1);
                    }
                    Poll::Ready(Ok(()))
                }
                Err(back) => {
                    value = Some(back.into_inner());
                    Poll::Pending
                }
            }
        })
        .await
    }

    /// Whether the receiver is gone, so that every later send fails.
    pub fn is_closed(&self) -> bool {
        self.shared.control().state.load(Ordering::Acquire) & RECEIVER_GONE != 0
    }

    /// Wait until the receiver is gone, as a producer does to stop when nobody listens. The wait allocates nothing.
    ///
    /// ```
    /// use base_scheduler::bounded_queue;
    /// # futures_lite::future::block_on(async {
    ///
    /// let (sender, receiver) = bounded_queue::<u32>(1);
    /// drop(receiver);
    /// sender.closed().await;
    /// assert!(sender.is_closed());
    /// # });
    /// ```
    pub async fn closed(&self) {
        let mut listed = false;
        let mut wait = pin!(Wait::new(&self.shared.control().registry, Kind::Closed));
        poll_fn(|context| {
            if listed {
                // Only the receiver going away takes the wait off.
                return wait.as_mut().poll_notified(context);
            }
            if wait.as_mut().list(context, Place::Back) == Listed::Closed {
                return Poll::Ready(());
            }
            listed = true;
            Poll::Pending
        })
        .await;
    }
}

// The future of `send`, written out so that a send that finds room costs its
// checks and the ring's work and little else: its first poll checks the
// cancellation, spends a unit of the budget and tries the ring, and only a
// send that finds the queue full makes the future that waits for room, in
// place, from `wait_for_room`, which `M` is.
struct Sending<'a, T, M, W> {
    sender: &'a QueueSender<T>,
    cancellation: &'a Cancellation,
    // Until the first try, or until the send waits.
    value: Option<T>,
    // The wait for room, pinned once made. Kept apart from the value, so that
    // a send that finds room never moves this much larger future, and
    // dropped by `Drop` below only once made, so that dropping a send that
    // never waited is a test rather than a call.
    waiting: ManuallyDrop<Option<W>>,
    wait_for_room: M,
}

impl<'a, T, M, W> Future for Sending<'a, T, M, W>
where
    M: Fn(&'a QueueSender<T>, T, &'a Cancellation) -> W,
    W: Future<Output = Result<(), QueueSendError<T>>>,
{
    type Output = Result<(), QueueSendError<T>>;

    #[inline]
    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: Only the wait for room is pinned: it is made in place and
        // never moved.
        let this = unsafe { self.get_unchecked_mut() };
        if let Some(waiting) = &mut *this.waiting {
            // SAFETY: As above.
            return unsafe { Pin::new_unchecked(waiting) }.poll(context);
        }
        let value = take(&mut this.value);
        if this.cancellation.is_cancelled() {
            return Poll::Ready(Err(QueueSendError::Cancelled(value)));
        }
        let Poll::Ready(progress) = budget::poll_proceed(context) else {
            this.value = Some(value);
            return Poll::Pending;
        };
        match this.sender.try_send(value) {
            Ok(()) => {
                progress.made_progress();
                Poll::Ready(Ok(()))
            }
            Err(QueueTrySendError::Closed(value)) => {
                progress.made_progress();
                Poll::Ready(Err(QueueSendError::Closed(value)))
            }
            // It waits: the unit goes back.
            Err(QueueTrySendError::Full(value)) => {
                drop(progress);
                let waiting = this.waiting.insert((this.wait_for_room)(
                    this.sender,
                    value,
                    this.cancellation,
                ));
                // SAFETY: As above.
                unsafe { Pin::new_unchecked(waiting) }.poll(context)
            }
        }
    }
}

impl<T, M, W> Drop for Sending<'_, T, M, W> {
    #[inline]
    fn drop(&mut self) {
        if self.waiting.is_some() {
            // SAFETY: Dropped in place, once, as pinning requires; nothing
            // reads it after.
            unsafe { ManuallyDrop::drop(&mut self.waiting) };
        }
    }
}

// The value that a send holds until it completes.
#[inline(always)]
fn take<T>(value: &mut Option<T>) -> T {
    value
        .take()
        .expect("a send holds its value until it completes")
}

impl<T> Clone for QueueSender<T> {
    fn clone(&self) -> Self {
        self.shared
            .control()
            .senders
            .fetch_add(1, Ordering::Relaxed);
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<T> Drop for QueueSender<T> {
    // The last sender to go tells the receiver, which then finds the queue
    // ends once empty. AcqRel: each sender's values happened before its drop,
    // and the receiver's Acquire observation of `SENDERS_GONE`.
    fn drop(&mut self) {
        let control = self.shared.control();
        if control.senders.fetch_sub(1, Ordering::AcqRel) != 1 {
            return;
        }
        let state = control.state.fetch_or(SENDERS_GONE, Ordering::AcqRel) | SENDERS_GONE;
        if state & PARKED != 0 {
            self.shared.wake_parked(state);
        }
    }
}

impl<T> fmt::Debug for QueueSender<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("QueueSender")
            .field("length_limit", &self.shared.length())
            .field("is_closed", &self.is_closed())
            .finish()
    }
}
