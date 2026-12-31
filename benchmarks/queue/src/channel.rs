// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Each queue through one interface, used as its own documentation suggests: a sending future that waits for room, and
//! a receiving future that waits for values and takes up to a batch of them.

use base_scheduler::Cancellation;

/// The receiver is gone.
#[derive(Debug)]
pub struct Closed;

/// A bounded queue of `u64` from any number of senders to one receiver.
pub trait Channel {
    type Sender: Clone + Send + 'static;
    type Receiver: Send + 'static;

    fn new(length: usize) -> (Self::Sender, Self::Receiver);

    /// Send `value`, waiting for room.
    async fn send(sender: &Self::Sender, value: u64) -> Result<(), Closed>;

    /// Take from one to `batch` values, waiting for the first; zero once every sender is gone and nothing remains.
    async fn receive(receiver: &mut Self::Receiver, batch: usize, each: impl FnMut(u64)) -> usize;
}

pub struct Base;

/// A half of a base queue, with the cancellation its operations take, made once as a task's would be.
pub struct WithCancellation<H> {
    half: H,
    cancellation: Cancellation,
}

impl<H> WithCancellation<H> {
    fn new(half: H) -> Self {
        Self {
            half,
            cancellation: Cancellation::never(),
        }
    }
}

impl<H: Clone> Clone for WithCancellation<H> {
    fn clone(&self) -> Self {
        Self::new(self.half.clone())
    }
}

impl Channel for Base {
    type Sender = WithCancellation<base_scheduler::QueueSender<u64>>;
    type Receiver = WithCancellation<base_scheduler::QueueReceiver<u64>>;

    fn new(length: usize) -> (Self::Sender, Self::Receiver) {
        let (sender, receiver) = base_scheduler::bounded_queue(length);
        (
            WithCancellation::new(sender),
            WithCancellation::new(receiver),
        )
    }

    async fn send(sender: &Self::Sender, value: u64) -> Result<(), Closed> {
        sender
            .half
            .send(value, &sender.cancellation)
            .await
            .map_err(|_| Closed)
    }

    async fn receive(receiver: &mut Self::Receiver, batch: usize, each: impl FnMut(u64)) -> usize {
        receiver
            .half
            .receive(batch, each, &receiver.cancellation)
            .await
            .unwrap()
    }
}

pub struct Tokio;

/// Tokio's receiver, with the buffer that `recv_many` takes a batch into.
pub struct TokioReceiver {
    receiver: tokio::sync::mpsc::Receiver<u64>,
    buffer: Vec<u64>,
}

impl Channel for Tokio {
    type Sender = tokio::sync::mpsc::Sender<u64>;
    type Receiver = TokioReceiver;

    fn new(length: usize) -> (Self::Sender, Self::Receiver) {
        let (sender, receiver) = tokio::sync::mpsc::channel(length);
        (
            sender,
            TokioReceiver {
                receiver,
                buffer: Vec::with_capacity(length),
            },
        )
    }

    async fn send(sender: &Self::Sender, value: u64) -> Result<(), Closed> {
        sender.send(value).await.map_err(|_| Closed)
    }

    async fn receive(receiver: &mut Self::Receiver, batch: usize, each: impl FnMut(u64)) -> usize {
        let count = receiver
            .receiver
            .recv_many(&mut receiver.buffer, batch)
            .await;
        receiver.buffer.drain(..).for_each(each);
        count
    }
}

pub struct Kanal;

/// Kanal's receiver, with the values its last drain took beyond a batch.
pub struct KanalReceiver {
    receiver: kanal::AsyncReceiver<u64>,
    drained: Vec<u64>,
    // The first of `drained` not yet received.
    next: usize,
}

impl Channel for Kanal {
    type Sender = kanal::AsyncSender<u64>;
    type Receiver = KanalReceiver;

    fn new(length: usize) -> (Self::Sender, Self::Receiver) {
        let (sender, receiver) = kanal::bounded_async(length);
        (
            sender,
            KanalReceiver {
                receiver,
                // A drain takes the queue and the values of waiting senders, so that it reserves more only beyond
                // `length` waiting senders.
                drained: Vec::with_capacity(2 * length),
                next: 0,
            },
        )
    }

    async fn send(sender: &Self::Sender, value: u64) -> Result<(), Closed> {
        sender.send(value).await.map_err(|_| Closed)
    }

    // Kanal's batch is `drain_into`, which takes everything ready under one lock: take that, waiting for one value
    // when nothing is, and receive it a batch at a time.
    async fn receive(receiver: &mut Self::Receiver, batch: usize, each: impl FnMut(u64)) -> usize {
        if receiver.next == receiver.drained.len() {
            receiver.drained.clear();
            receiver.next = 0;
            // Fails only once the receiver is gone, which it is not while borrowed.
            let _ = receiver.receiver.drain_into(&mut receiver.drained);
            if receiver.drained.is_empty() {
                let Ok(first) = receiver.receiver.recv().await else {
                    return 0;
                };
                receiver.drained.push(first);
            }
        }
        let end = receiver.drained.len().min(receiver.next + batch);
        receiver.drained[receiver.next..end]
            .iter()
            .copied()
            .for_each(each);
        let count = end - receiver.next;
        receiver.next = end;
        count
    }
}

pub struct Crossbeam;

// Crossbeam blocks the thread rather than returning `Pending`, so its futures never wait as futures.
impl Channel for Crossbeam {
    type Sender = crossbeam_channel::Sender<u64>;
    type Receiver = crossbeam_channel::Receiver<u64>;

    fn new(length: usize) -> (Self::Sender, Self::Receiver) {
        crossbeam_channel::bounded(length)
    }

    async fn send(sender: &Self::Sender, value: u64) -> Result<(), Closed> {
        sender.send(value).map_err(|_| Closed)
    }

    async fn receive(
        receiver: &mut Self::Receiver,
        batch: usize,
        mut each: impl FnMut(u64),
    ) -> usize {
        let Ok(first) = receiver.recv() else {
            return 0;
        };
        each(first);
        let mut count = 1;
        for value in receiver.try_iter().take(batch - 1) {
            each(value);
            count += 1;
        }
        count
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::block_on;

    // Each queue takes what is ready up to the batch, waits for nothing more, ends once its senders are gone, and
    // refuses values once its receiver is.
    fn exercise<C: Channel>() {
        let (sender, mut receiver) = C::new(4);
        let mut received = Vec::new();
        let mut push = |value| received.push(value);
        block_on(async {
            for value in [1, 2] {
                C::send(&sender, value).await.unwrap();
            }
            assert_eq!(C::receive(&mut receiver, 4, &mut push).await, 2);
            for value in 3..7 {
                C::send(&sender, value).await.unwrap();
            }
            assert_eq!(C::receive(&mut receiver, 3, &mut push).await, 3);
            drop(sender);
            assert_eq!(C::receive(&mut receiver, 4, &mut push).await, 1);
            assert_eq!(C::receive(&mut receiver, 4, &mut push).await, 0);
        });
        assert_eq!(received, [1, 2, 3, 4, 5, 6]);
        let (sender, receiver) = C::new(1);
        drop(receiver);
        assert!(block_on(C::send(&sender, 0)).0.is_err());
    }

    #[test]
    fn base() {
        exercise::<Base>();
    }

    #[test]
    fn tokio() {
        exercise::<Tokio>();
    }

    #[test]
    fn kanal() {
        exercise::<Kanal>();
    }

    #[test]
    fn crossbeam() {
        exercise::<Crossbeam>();
    }
}
