// Released under the MIT License.
// Copyright, 2026-2027, by Samuel Williams.

// A bounded queue from many senders to one receiver, for passing values
// between tasks on any threads: see `design/queue.md`.

mod error;
mod receiver;
mod sender;
mod shared;
mod waiters;

#[cfg(kani)]
mod kani;
#[cfg(all(test, loom))]
mod loom;
#[cfg(test)]
mod tests;

pub use error::{QueueSendError, QueueTrySendError};
pub use receiver::QueueReceiver;
pub use sender::QueueSender;

/// The largest length limit [`bounded_queue`] accepts: the longest ring whose positions a sender can number and tell
/// a lap ahead from a lap behind.
///
/// This bounds how the ring numbers its positions, not its memory: a ring this long cannot be allocated, and a shorter
/// one can still fail to allocate when the queue is made. The constant lets a caller that takes a length limit of its
/// own reject one that no queue accepts, where it is given.
pub const QUEUE_LENGTH_LIMIT: usize = usize::MAX >> 2;

/// Make a bounded queue that carries values from any number of senders to one receiver, on any threads, holding at
/// most `length_limit` values.
///
/// The queue's ring is allocated here, once, and a value moves into a slot of it and out again, so sending and
/// receiving allocate nothing and copy only the value itself: a [`SharedBuffer`](crate::SharedBuffer) or an
/// [`OwnedBuffer`](crate::OwnedBuffer) carries its payload across without copying it. The receiver takes values in
/// batches, and a sender wakes it only when it waits, once each time it does, or twice if it waits again while being
/// woken.
///
/// A full queue makes [`QueueSender::send`] wait, which is the producer's backpressure, and
/// [`QueueSender::try_send`] return its value. Once the receiver is gone, sends fail with their value, except that a
/// send racing the receiver's drop may queue it, to be dropped with the queue when the last sender goes; once every
/// sender is gone, the receiver takes what is left and then finds the queue ended.
///
/// # Panics
///
/// When `length_limit` is 0 or above [`QUEUE_LENGTH_LIMIT`]. A ring too large to allocate fails as a `Vec` of that
/// many slots would.
///
/// ```
/// use base_scheduler::{Cancellation, bounded_queue};
/// # futures_lite::future::block_on(async {
///
/// let (sender, mut receiver) = bounded_queue(32);
/// let producer = sender.clone();
/// std::thread::spawn(move || {
///     futures_lite::future::block_on(async {
///         for value in 0..100 {
///             producer.send(value, &Cancellation::never()).await.unwrap();
///         }
///     })
/// });
/// drop(sender);
/// let mut sum = 0;
/// while receiver.receive(32, |value| sum += value, &Cancellation::never()).await? != 0 {}
/// assert_eq!(sum, 4950);
/// # Ok::<(), base_scheduler::Cancelled>(())
/// # }).unwrap();
/// ```
pub fn bounded_queue<T>(length_limit: usize) -> (QueueSender<T>, QueueReceiver<T>) {
    let shared = shared::Shared::new(length_limit);
    (
        QueueSender {
            shared: crate::sync::Arc::clone(&shared),
        },
        QueueReceiver::new(shared),
    )
}
