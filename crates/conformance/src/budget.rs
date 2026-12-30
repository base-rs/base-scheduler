// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Cooperative budget assertions: an operation that can complete without waiting still gives way, within one poll of
//! its task, after the backend's budget is spent, so that a task whose operations are always ready cannot hold its
//! worker. Each case completes always-ready operations inside a single poll and counts them until one returns
//! `Pending`. The runner must poll the test inside the backend's budget: Native's `block_on` or a worker task, or a
//! Tokio runtime.

use crate::SocketTestScheduler;
use base_scheduler::*;
use futures_lite::future::{poll_once, yield_now};
use std::{
    future::{Future, poll_fn},
    pin::pin,
    task::Poll,
    time::Duration,
};

/// The operations a case makes ready: a backend without a budget completes this many in one poll.
const READY_COUNT: usize = 4096;

/// Every backend's budget gives way within this many charged operations in one poll.
const GIVE_WAY_LIMIT: usize = 1024;

const PEEK: SocketReceiveFlags = SocketReceiveFlags { peek: true };

// A count of 0 passes: a backend whose operation always waits once, as a ring-submitted read does, completes none in
// the poll.
fn gave_way(count: usize, operation: &str) {
    assert!(
        count <= GIVE_WAY_LIMIT,
        "{operation}: {count} completed in one poll; expected the budget to give way within {GIVE_WAY_LIMIT}"
    );
}

// Polls a fresh `operation` again and again within one poll of the calling task, until one returns `Pending` or
// READY_COUNT have completed, checking each output; returns how many completed. A macro, since each future borrows
// the writer or reader that the next one borrows again.
macro_rules! completions_in_one_poll {
    ($context:ident, $operation:expr, |$output:ident| $check:expr) => {{
        let mut count = 0;
        while count < READY_COUNT {
            match pin!($operation).poll($context) {
                Poll::Ready($output) => $check,
                Poll::Pending => break,
            }
            count += 1;
        }
        count
    }};
}

/// 1-byte stream writes into a send buffer with room for every one of them.
pub async fn stream_writes<S: SocketTestScheduler>(scheduler: &S, sender: &S::Socket) {
    let never = Cancellation::never();
    let mut writer = scheduler.socket_stream_writer(sender).unwrap();
    yield_now().await;
    let count = poll_fn(|context| {
        Poll::Ready(completions_in_one_poll!(
            context,
            writer.write(&[1], &never),
            |result| { assert_eq!(result.unwrap(), 1) }
        ))
    })
    .await;
    gave_way(count, "stream writes");
    // Giving way is not waiting: the next poll writes again.
    assert_eq!(writer.write(&[1], &never).await.unwrap(), 1);
    writer.close().await.unwrap();
}

/// An owned submission with no output before it, which every backend accepts at once, after 1-byte writes the other
/// way have spent the budget. Only the first submission of a poll can be accepted at once, since a later one waits for
/// its predecessor's output, so the writes spend the budget instead.
pub async fn stream_submissions<S: SocketTestScheduler>(
    scheduler: &S,
    sender: &S::Socket,
    receiver: &S::Socket,
) {
    let never = Cancellation::never();
    let mut submitting = scheduler
        .socket_stream_writer_with_buffer::<Vec<u8>>(sender)
        .unwrap();
    let mut writer = scheduler.socket_stream_writer(receiver).unwrap();
    yield_now().await;
    let count = poll_fn(|context| {
        let count = completions_in_one_poll!(context, writer.write(&[1], &never), |result| {
            assert_eq!(result.unwrap(), 1)
        });
        assert!(
            pin!(submitting.submit(vec![1], &never))
                .poll(context)
                .is_pending(),
            "a submission was accepted after the budget was spent"
        );
        Poll::Ready(count)
    })
    .await;
    gave_way(count, "stream writes before a submission");
    // Giving way is not waiting: the next poll submits.
    submitting
        .submit(vec![1], &never)
        .await
        .map_err(|(error, _)| error)
        .unwrap();
    submitting.flush(&never).await.unwrap();
    submitting.close().await.unwrap();
    writer.close().await.unwrap();
}

// Writes `length` bytes and flushes them, then waits until the receiver can peek all of them, so that reads of them
// never wait.
async fn queue<S: SocketTestScheduler>(
    scheduler: &S,
    sender: &S::Socket,
    receiver: &S::Socket,
    length: usize,
) {
    let never = Cancellation::never();
    let mut writer = scheduler.socket_stream_writer(sender).unwrap();
    let data = vec![7u8; length];
    let mut written = 0;
    while written < length {
        written += writer.write(&data[written..], &never).await.unwrap();
    }
    writer.flush(&never).await.unwrap();
    writer.close().await.unwrap();
    let mut reader = scheduler.socket_stream_reader(receiver).unwrap();
    let mut buffer = vec![0u8; length];
    // Loopback has usually delivered every byte by now; yield between peeks until it has.
    let mut peeked = 0;
    while peeked < length {
        yield_now().await;
        peeked = reader
            .read_into_with_flags(&mut buffer, PEEK, &never)
            .await
            .unwrap();
    }
    reader.close().await.unwrap();
}

/// 1-byte stream reads, and 1-byte peeks, of bytes already received: first by a reader that has waited, and so
/// registered where the backend registers, then by a fresh reader.
pub async fn stream_reads<S: SocketTestScheduler>(
    scheduler: &S,
    sender: &S::Socket,
    receiver: &S::Socket,
) {
    let never = Cancellation::never();
    for waited in [true, false] {
        let mut reader = scheduler.socket_stream_reader(receiver).unwrap();
        let mut byte = [0u8; 1];
        if waited {
            assert!(
                poll_once(reader.read_into(&mut byte, &never))
                    .await
                    .is_none(),
                "a read of a quiet stream completed"
            );
        }
        queue(scheduler, sender, receiver, READY_COUNT + 2).await;
        for (flags, operation) in [
            (SocketReceiveFlags::default(), "stream reads"),
            (PEEK, "stream peeks"),
        ] {
            yield_now().await;
            let count = poll_fn(|context| {
                Poll::Ready(completions_in_one_poll!(
                    context,
                    reader.read_into_with_flags(&mut byte, flags, &never),
                    |result| assert_eq!(result.unwrap(), 1)
                ))
            })
            .await;
            gave_way(count, operation);
            assert_eq!(
                reader
                    .read_into_with_flags(&mut byte, flags, &never)
                    .await
                    .unwrap(),
                1
            );
        }
        reader.close().await.unwrap();
    }
}

/// A pooled stream read started after the budget is spent gives way, rather than taking its own `Pending` for a
/// socket that would block and waiting for readiness it already has, and completes in the next poll.
pub async fn pooled_stream_read<S: SocketTestScheduler>(
    scheduler: &S,
    sender: &S::Socket,
    receiver: &S::Socket,
) {
    let never = Cancellation::never();
    queue(scheduler, sender, receiver, 64).await;
    let mut writer = scheduler.socket_stream_writer(sender).unwrap();
    let mut reader = scheduler.socket_stream_reader(receiver).unwrap();
    {
        let mut reading = pin!(reader.read(&never));
        yield_now().await;
        let count = poll_fn(|context| {
            let count = completions_in_one_poll!(context, writer.write(&[1], &never), |result| {
                assert_eq!(result.unwrap(), 1)
            });
            assert!(
                reading.as_mut().poll(context).is_pending(),
                "a pooled stream read proceeded after the budget was spent"
            );
            Poll::Ready(count)
        })
        .await;
        gave_way(count, "stream writes before a pooled read");
        assert!(!reading.await.unwrap().unwrap().is_empty());
    }
    reader.close().await.unwrap();
    writer.close().await.unwrap();
}

/// Fresh reads in each poll: more than the 128 units of Native's and Tokio's budgets.
const FRESH_READ_COUNT: usize = 200;

/// A parked task is polled once, then again when its timer fires; one that wakes itself is polled thousands of times
/// in the same 100 ms.
const PARKED_POLL_LIMIT: usize = 8;

/// 1-byte reads of a quiet stream, each fresh and dropped after its first poll, more of them in each poll of the task
/// than its budget has units, as an adapter that builds a new read on every poll makes. Each would block, so none may
/// keep a unit: the task parks until its timer fires, rather than being refused and waking itself.
pub async fn fresh_reads_that_would_block<S: SocketTestScheduler + Clock>(
    scheduler: &S,
    receiver: &S::Socket,
) {
    let never = Cancellation::never();
    let mut reader = scheduler.socket_stream_reader(receiver).unwrap();
    let mut timer = pin!(scheduler.sleep(Duration::from_millis(100), &never));
    let mut polls = 0;
    poll_fn(|context| {
        polls += 1;
        for _ in 0..FRESH_READ_COUNT {
            let mut byte = [0u8; 1];
            assert!(
                pin!(reader.read_into(&mut byte, &never))
                    .poll(context)
                    .is_pending(),
                "a read of a quiet stream completed"
            );
        }
        timer.as_mut().poll(context)
    })
    .await
    .unwrap();
    assert!(
        polls <= PARKED_POLL_LIMIT,
        "{polls} polls in 100 ms of {FRESH_READ_COUNT} fresh reads each that would block; expected the task to park"
    );
    reader.close().await.unwrap();
}

/// Already-due sleeps.
pub async fn due_sleeps<S: Clock>(scheduler: &S) {
    let never = Cancellation::never();
    let due = scheduler.now();
    yield_now().await;
    let count = poll_fn(|context| {
        Poll::Ready(completions_in_one_poll!(
            context,
            scheduler.sleep_until(due, &never),
            |result| result.unwrap()
        ))
    })
    .await;
    gave_way(count, "already-due sleeps");
    scheduler.sleep(Duration::ZERO, &never).await.unwrap();
}

/// Already-due waits of one reusable timer.
pub async fn due_timer_waits<S: Timers>(scheduler: &S) {
    let never = Cancellation::never();
    let mut timer = scheduler.timer();
    let due = scheduler.now();
    yield_now().await;
    let count = poll_fn(|context| {
        Poll::Ready(completions_in_one_poll!(
            context,
            scheduler.timer_wait_until(&mut timer, due, &never),
            |result| result.unwrap()
        ))
    })
    .await;
    gave_way(count, "already-due timer waits");
    scheduler
        .timer_wait_until(&mut timer, due, &never)
        .await
        .unwrap();
}

/// A sleep, and a reusable timer's wait, each polled by hand after an operation that never waits, in every poll, as a
/// hand-written race polls them: each fires, though the operation spends the budget before it on every poll.
pub async fn timer_races<S: Timers>(scheduler: &S) {
    let never = Cancellation::never();
    let mut timer = scheduler.timer();
    // A deadline that is waited for, and one that has passed by the first poll.
    for duration in [Duration::from_millis(2), Duration::ZERO] {
        race(
            scheduler,
            scheduler.sleep_until(scheduler.now() + duration, &never),
        )
        .await;
        race(
            scheduler,
            scheduler.timer_wait_until(&mut timer, scheduler.now() + duration, &never),
        )
        .await;
    }
}

// Polls `timer` after an operation that never waits, in every poll, until the timer fires.
async fn race<S: Clock>(scheduler: &S, timer: impl Future<Output = OperationResult<()>>) {
    let never = Cancellation::never();
    let due = scheduler.now();
    let mut operation = pin!(async {
        loop {
            scheduler.sleep_until(due, &never).await.unwrap();
        }
    });
    let mut timer = pin!(timer);
    poll_fn(|context| {
        assert!(operation.as_mut().poll(context).is_pending());
        timer.as_mut().poll(context).map(Result::unwrap)
    })
    .await;
}

/// A timeout fires around an operation that never waits, whose every poll spends the budget: the timeout polls its
/// timer without a budget once the operation has given way.
pub async fn timeouts<S: Clock>(scheduler: &S) {
    let never = Cancellation::never();
    let due = scheduler.now();
    // A timer that waits, and one already due when the operation first gives way.
    for duration in [Duration::from_millis(2), Duration::ZERO] {
        let result = scheduler
            .timeout(duration, async {
                loop {
                    scheduler.sleep_until(due, &never).await.unwrap();
                }
            })
            .await;
        assert!(
            matches!(result, Err(TimeoutError::Elapsed)),
            "a timeout of {duration:?} around always-ready sleeps did not fire"
        );
    }
}

/// 1-byte datagram sends, which never wait for room.
pub async fn datagram_sends<S: SocketTestScheduler + SocketLocalAddress>(
    scheduler: &S,
    sender: &S::Socket,
    receiver: &S::Socket,
) {
    let never = Cancellation::never();
    let address = scheduler.socket_local_address(receiver).unwrap();
    let mut writer = scheduler.socket_packet_writer(sender).unwrap();
    yield_now().await;
    let count = poll_fn(|context| {
        Poll::Ready(completions_in_one_poll!(
            context,
            writer.write(&[1], Some(address), &never),
            |result| assert_eq!(result.unwrap(), 1)
        ))
    })
    .await;
    gave_way(count, "datagram sends");
    assert_eq!(writer.write(&[1], Some(address), &never).await.unwrap(), 1);
    writer.close().await.unwrap();
}

/// A pooled packet read started after the budget is spent gives way, and completes in the next poll.
pub async fn pooled_packet_read<S: SocketTestScheduler + SocketLocalAddress>(
    scheduler: &S,
    sender: &S::Socket,
    receiver: &S::Socket,
) {
    let never = Cancellation::never();
    let address = scheduler.socket_local_address(receiver).unwrap();
    let mut writer = scheduler.socket_packet_writer(sender).unwrap();
    let mut reader = scheduler.socket_packet_reader(receiver).unwrap();
    // A datagram is queued, and seen, before the pooled read's first poll.
    assert_eq!(writer.write(&[2], Some(address), &never).await.unwrap(), 1);
    let mut peeked = [0u8; 1];
    reader
        .read_into_with_flags(&mut peeked, PEEK, &never)
        .await
        .unwrap();
    {
        let mut reading = pin!(reader.read(&never));
        yield_now().await;
        let count = poll_fn(|context| {
            let count = completions_in_one_poll!(
                context,
                writer.write(&[1], Some(address), &never),
                |result| { assert_eq!(result.unwrap(), 1) }
            );
            assert!(
                reading.as_mut().poll(context).is_pending(),
                "a pooled packet read proceeded after the budget was spent"
            );
            Poll::Ready(count)
        })
        .await;
        gave_way(count, "datagram sends before a pooled read");
        assert!(reading.await.unwrap().is_some());
    }
    reader.close().await.unwrap();
    writer.close().await.unwrap();
}

/// Batch reads of a datagram socket whose reads are shut down, which complete at once with no slots filled. Its
/// first read registers it where the backend registers; later ones may complete through the retries that look for the
/// shutdown, rather than through their first attempt.
pub async fn closed_batch_reads<
    S: SocketTestScheduler
        + SocketLocalAddress
        + SocketConnect
        + SocketShutdown
        + SocketPacketBatchReading,
>(
    scheduler: &S,
    sender: &S::Socket,
    receiver: &S::Socket,
) {
    let never = Cancellation::never();
    let address = scheduler.socket_local_address(sender).unwrap();
    // Systems shut down only a connected datagram socket.
    scheduler
        .socket_connect(receiver, address, &never)
        .await
        .unwrap();
    scheduler
        .socket_shutdown(receiver, std::net::Shutdown::Read)
        .await
        .unwrap();
    let mut reader = scheduler.socket_packet_batch_reader(receiver, 1).unwrap();
    let mut storage = [0u8; 64];
    let mut results = [ReceivedPacketBatch::default()];
    let mut slots = [std::io::IoSliceMut::new(&mut storage)];
    assert_eq!(
        reader
            .read_batches(&mut slots, &mut results, &never)
            .await
            .unwrap(),
        0
    );
    yield_now().await;
    let count = poll_fn(|context| {
        Poll::Ready(completions_in_one_poll!(
            context,
            reader.read_batches(
                &mut [std::io::IoSliceMut::new(&mut storage)],
                &mut results,
                &never
            ),
            |result| assert_eq!(result.unwrap(), 0)
        ))
    })
    .await;
    gave_way(
        count,
        "batch reads of a datagram socket whose reads are shut down",
    );
    reader.close().await.unwrap();
}

/// Fresh 1-byte peeks of a quiet stream, by a reader that has not waited and then by
/// one whose read waited, more in each poll than the budget has units: each would block, so the task parks.
pub async fn fresh_peeks_that_would_block<S: SocketTestScheduler + Clock>(
    scheduler: &S,
    sender: &S::Socket,
    receiver: &S::Socket,
) {
    let never = Cancellation::never();
    let mut writer = scheduler.socket_stream_writer(sender).unwrap();
    let mut reader = scheduler.socket_stream_reader(receiver).unwrap();
    for waited in [false, true] {
        if waited {
            let mut byte = [0u8; 1];
            {
                let mut reading = pin!(reader.read_into(&mut byte, &never));
                assert!(poll_once(reading.as_mut()).await.is_none());
                writer.write(&[1], &never).await.unwrap();
                assert_eq!(reading.await.unwrap(), 1);
            }
        }
        let mut timer = pin!(scheduler.sleep(Duration::from_millis(100), &never));
        let mut polls = 0;
        poll_fn(|context| {
            polls += 1;
            for _ in 0..FRESH_READ_COUNT {
                let mut byte = [0u8; 1];
                assert!(
                    pin!(reader.read_into_with_flags(&mut byte, PEEK, &never))
                        .poll(context)
                        .is_pending(),
                    "a peek of a quiet stream completed"
                );
            }
            timer.as_mut().poll(context)
        })
        .await
        .unwrap();
        assert!(
            polls <= PARKED_POLL_LIMIT,
            "{polls} polls in 100 ms of {FRESH_READ_COUNT} fresh peeks each that would block (waited before: {waited})"
        );
    }
    reader.close().await.unwrap();
    writer.close().await.unwrap();
}

/// Fresh 1-byte reads of a quiet datagram socket, more in each poll than the budget has
/// units: each would block, so the task parks.
pub async fn fresh_packet_reads_that_would_block<S: SocketTestScheduler + Clock>(
    scheduler: &S,
    receiver: &S::Socket,
) {
    let never = Cancellation::never();
    let mut reader = scheduler.socket_packet_reader(receiver).unwrap();
    let mut timer = pin!(scheduler.sleep(Duration::from_millis(100), &never));
    let mut polls = 0;
    poll_fn(|context| {
        polls += 1;
        for _ in 0..FRESH_READ_COUNT {
            let mut byte = [0u8; 1];
            assert!(
                pin!(reader.read_into(&mut byte, &never))
                    .poll(context)
                    .is_pending(),
                "a read of a quiet datagram socket completed"
            );
        }
        timer.as_mut().poll(context)
    })
    .await
    .unwrap();
    assert!(
        polls <= PARKED_POLL_LIMIT,
        "{polls} polls in 100 ms of {FRESH_READ_COUNT} fresh packet reads each that would block"
    );
    reader.close().await.unwrap();
}
