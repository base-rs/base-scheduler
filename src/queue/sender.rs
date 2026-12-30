// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::shared::{PARKED, RECEIVER_GONE, SENDERS_GONE, Shared};
use super::sync::{Arc, Ordering, fence};
use super::waiters::{Kind, Listed, Wait};
use crate::{Cancellation, QueueSendError, QueueTrySendError, budget};
use std::fmt;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;

/// The sending side of a [`queue`](crate::queue()): cloned for each producer, and usable from any thread or task.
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
    /// use base_scheduler::{QueueTrySendError, queue};
    ///
    /// let (sender, receiver) = queue(1);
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
    /// A send that finds room spends a unit of the [cooperative budget](crate::budget), so a producer whose queue never
    /// fills still gives way. Senders waiting for room are woken oldest first, as the receiver frees slots, and wait
    /// without allocating. Pre-cancellation returns the value without queuing it; dropping the future before it
    /// completes drops the value unqueued.
    ///
    /// ```
    /// use base_scheduler::{Cancellation, queue};
    /// # futures_lite::future::block_on(async {
    ///
    /// let (sender, mut receiver) = queue(8);
    /// sender.send("hello", &Cancellation::never()).await.unwrap();
    /// let mut received = Vec::new();
    /// receiver.receive(8, |value| received.push(value), &Cancellation::never()).await.unwrap();
    /// assert_eq!(received, ["hello"]);
    /// # });
    /// ```
    pub async fn send(
        &self,
        value: T,
        cancellation: &Cancellation,
    ) -> Result<(), QueueSendError<T>> {
        if cancellation.is_cancelled() {
            return Err(QueueSendError::Cancelled(value));
        }
        let progress = poll_fn(budget::poll_proceed).await;
        let value = match self.try_send(value) {
            Ok(()) => {
                progress.made_progress();
                return Ok(());
            }
            Err(QueueTrySendError::Closed(value)) => {
                progress.made_progress();
                return Err(QueueSendError::Closed(value));
            }
            Err(QueueTrySendError::Full(value)) => {
                // It waits: the unit goes back.
                drop(progress);
                value
            }
        };
        self.wait_for_room(value, cancellation).await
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
        poll_fn(|context| {
            if cancelled.as_mut().poll(context).is_ready() {
                return Poll::Ready(Err(QueueSendError::Cancelled(take(&mut value))));
            }
            if wait.as_mut().poll_notified(context).is_pending() {
                return Poll::Pending;
            }
            // Not listed, or taken off by a drain: look for room.
            match self.try_send(take(&mut value)) {
                Ok(()) => return Poll::Ready(Ok(())),
                Err(QueueTrySendError::Closed(back)) => {
                    return Poll::Ready(Err(QueueSendError::Closed(back)));
                }
                Err(QueueTrySendError::Full(back)) => value = Some(back),
            }
            if wait.as_mut().list(context) == Listed::Closed {
                return Poll::Ready(Err(QueueSendError::Closed(take(&mut value))));
            }
            // Listed: look again, so that either this finds the room or the
            // drain that makes it finds the wait listed. A receiver that went
            // meanwhile wakes the wait, which then finds it gone.
            fence(Ordering::SeqCst);
            match self.try_send(take(&mut value)) {
                Ok(()) => {
                    // A notification that took the wait off meanwhile is
                    // spent on this value.
                    wait.as_mut().unlist();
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

    /// Whether the receiver is gone, so that every send fails.
    pub fn is_closed(&self) -> bool {
        self.shared.control().state.load(Ordering::Acquire) & RECEIVER_GONE != 0
    }

    /// Wait until the receiver is gone, as a producer does to stop when nobody listens. The wait allocates nothing.
    ///
    /// ```
    /// use base_scheduler::queue;
    /// # futures_lite::future::block_on(async {
    ///
    /// let (sender, receiver) = queue::<u32>(1);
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
            if wait.as_mut().list(context) == Listed::Closed {
                return Poll::Ready(());
            }
            listed = true;
            Poll::Pending
        })
        .await;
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
