// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Packet batching: batched sends in order and split within the writer's limits and capacity, batched receives within their bounds, and receive coalescing through every reader.

use crate::{CoalescingOptionFixture, PacketBatchFixture};
use base_scheduler::*;
use futures_lite::future::poll_once;
use std::{
    io::{self, IoSliceMut},
    net::Shutdown,
    pin::pin,
};

fn never() -> Cancellation {
    Cancellation::never()
}

/// Datagram `index`, of `length` bytes, which differs from its neighbours.
fn datagram(index: usize, length: usize) -> Vec<u8> {
    (0..length)
        .map(|offset| (index * 31 + offset) as u8)
        .collect()
}

/// `count` consecutive datagrams of `segment_size` bytes, the last of `last` bytes, numbered from `first`, and their concatenation.
fn run(first: usize, count: usize, segment_size: usize, last: usize) -> (Vec<Vec<u8>>, Vec<u8>) {
    let datagrams: Vec<_> = (0..count)
        .map(|index| {
            let length = if index + 1 == count {
                last
            } else {
                segment_size
            };
            datagram(first + index, length)
        })
        .collect();
    let payload = datagrams.concat();
    (datagrams, payload)
}

/// The batches after their first `sent` datagrams.
fn remaining<'a>(batches: &[PacketBatch<'a>], mut sent: usize) -> Vec<PacketBatch<'a>> {
    let mut rest = Vec::new();
    for batch in batches {
        let datagrams = batch.datagrams();
        if sent >= datagrams {
            sent -= datagrams;
        } else if sent > 0 {
            let payload = &batch.payload[sent * batch.segment_size..];
            rest.push(PacketBatch::new(payload, batch.segment_size, batch.address));
            sent = 0;
        } else {
            rest.push(*batch);
        }
    }
    rest
}

/// Send every datagram of the batches, resending from each call's prefix, and return each call's count.
async fn send_all(
    writer: &mut impl SocketPacketBatchWriter,
    batches: &[PacketBatch<'_>],
) -> Vec<usize> {
    let total: usize = batches.iter().map(PacketBatch::datagrams).sum();
    let mut counts = Vec::new();
    let mut sent = 0;
    while sent < total {
        let count = writer
            .write_batches(&remaining(batches, sent), &never())
            .await
            .unwrap();
        assert!(
            (1..=total - sent).contains(&count),
            "a write reported {count} of {} datagrams",
            total - sent
        );
        counts.push(count);
        sent += count;
    }
    counts
}

/// A receive's datagrams: a coalesced run split at its segment size, or one datagram. Only Linux and Android coalesce.
fn datagrams_of(bytes: &[u8], segment_size: Option<usize>) -> Vec<Vec<u8>> {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    if let Some(size) = segment_size
        && !bytes.is_empty()
    {
        return bytes.chunks(size).map(<[u8]>::to_vec).collect();
    }
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    let _ = segment_size;
    vec![bytes.to_vec()]
}

/// A batch reader with its slots and results.
struct Receiver<R> {
    reader: R,
    storage: Vec<Vec<u8>>,
    results: Vec<ReceivedPacketBatch>,
}

impl<R: SocketPacketBatchReader> Receiver<R> {
    fn new(reader: R, slots: usize, slot_size: usize) -> Self {
        Self {
            reader,
            storage: vec![vec![0; slot_size]; slots],
            results: vec![ReceivedPacketBatch::default(); slots],
        }
    }

    /// Receive until `count` datagrams have arrived, and return each with the result of the receive that held it.
    async fn datagrams(&mut self, count: usize) -> Vec<(Vec<u8>, ReceivedPacketBatch)> {
        let mut datagrams = Vec::new();
        while datagrams.len() < count {
            let mut slots: Vec<_> = self
                .storage
                .iter_mut()
                .map(|slot| IoSliceMut::new(slot))
                .collect();
            let filled = self
                .reader
                .read_batches(&mut slots, &mut self.results, &never())
                .await
                .unwrap();
            assert!(
                (1..=slots.len()).contains(&filled),
                "a read filled {filled} slots"
            );
            drop(slots);
            for (slot, result) in self.storage.iter().zip(&self.results).take(filled) {
                for datagram in datagrams_of(&slot[..result.bytes], result.segment_size) {
                    datagrams.push((datagram, *result));
                }
            }
        }
        assert_eq!(
            datagrams.len(),
            count,
            "more datagrams arrived than were sent"
        );
        datagrams
    }

    async fn close(mut self) {
        self.reader.close().await.unwrap();
    }
}

fn rejected<T>(result: OperationResult<T>, kind: io::ErrorKind) {
    assert_eq!(result.err().map(|error| error.kind()), Some(kind));
}

/// Batches of one datagram and of many, including a short last segment and an empty datagram, to two destinations, arrive intact and in order, and the writer reports every datagram. Without coalescing, no receive reports a segment size.
pub async fn in_order<F: PacketBatchFixture>(fixture: &F)
where
    <F::Scheduler as SocketOperation>::Socket: 'static,
{
    let scheduler = fixture.scheduler();
    let destination = Some(fixture.destination());
    let (first, first_payload) = run(0, 6, 100, 37);
    let (last, last_payload) = run(10, 3, 200, 200);
    let own = datagram(20, 1200);
    let batches = [
        PacketBatch::new(&first_payload, 100, destination),
        PacketBatch::datagram(&[], destination),
        PacketBatch::datagram(&own, Some(fixture.sender_address())),
        PacketBatch::new(&last_payload, 200, destination),
    ];
    assert_eq!(batches.map(|batch| batch.datagrams()), [6, 1, 1, 3]);
    let mut writer = scheduler
        .socket_packet_batch_writer(fixture.sender(), 64)
        .unwrap();
    assert_eq!(
        send_all(&mut writer, &batches).await.iter().sum::<usize>(),
        11
    );
    let expected: Vec<Vec<u8>> = first.into_iter().chain([Vec::new()]).chain(last).collect();
    let mut receiver = Receiver::new(
        scheduler
            .socket_packet_batch_reader(fixture.receiver(), 8)
            .unwrap(),
        8,
        2048,
    );
    let received = receiver.datagrams(expected.len()).await;
    for ((datagram, result), expected) in received.iter().zip(&expected) {
        assert_eq!(datagram, expected);
        assert_eq!(
            result.segment_size, None,
            "a receive without coalescing reported a run"
        );
        assert_eq!(result.address, Some(fixture.sender_address()));
        assert!(!result.truncated && !result.control_truncated);
        assert_eq!(result.ecn, None);
    }
    let mut own_receiver = Receiver::new(
        scheduler
            .socket_packet_batch_reader(fixture.sender(), 1)
            .unwrap(),
        1,
        2048,
    );
    assert_eq!(own_receiver.datagrams(1).await[0].0, own);
    writer.close().await.unwrap();
    receiver.close().await;
    own_receiver.close().await;
}

/// A batch beyond the writer's limits, of segments or of bytes, is sent in messages within them: with a capacity of one message, each call sends at most one message's datagrams, and they arrive in order.
pub async fn split<F: PacketBatchFixture>(fixture: &F)
where
    <F::Scheduler as SocketOperation>::Socket: 'static,
{
    let scheduler = fixture.scheduler();
    let mut writer = scheduler
        .socket_packet_batch_writer(fixture.sender(), 1)
        .unwrap();
    let limits = writer.limits();
    assert!(limits.segments >= 1 && limits.bytes >= 1200, "{limits:?}");
    let mut receiver = Receiver::new(
        scheduler
            .socket_packet_batch_reader(fixture.receiver(), 64)
            .unwrap(),
        64,
        2048,
    );
    for (count, segment_size) in [(150, 100), (56, 1200)] {
        let (datagrams, payload) = run(0, count, segment_size, segment_size);
        let per_message = limits.segments.min(limits.bytes / segment_size).max(1);
        let mut sent = 0;
        while sent < count {
            let batch = PacketBatch::new(
                &payload[sent * segment_size..],
                segment_size,
                Some(fixture.destination()),
            );
            let written = writer.write_batches(&[batch], &never()).await.unwrap();
            assert!(
                (1..=per_message).contains(&written),
                "one message carried {written} datagrams of {segment_size} bytes, beyond {limits:?}"
            );
            for (index, (datagram, _)) in receiver.datagrams(written).await.iter().enumerate() {
                assert_eq!(datagram, &datagrams[sent + index]);
            }
            sent += written;
        }
    }
    writer.close().await.unwrap();
    receiver.close().await;
}

/// A call sends at most the handle's capacity of messages, returning that prefix, and the next call sends the rest.
pub async fn capacity<F: PacketBatchFixture>(fixture: &F)
where
    <F::Scheduler as SocketOperation>::Socket: 'static,
{
    let scheduler = fixture.scheduler();
    let destination = Some(fixture.destination());
    let datagrams: Vec<_> = (0..3).map(|index| datagram(index, 64)).collect();
    let batches: Vec<_> = datagrams
        .iter()
        .map(|datagram| PacketBatch::datagram(datagram, destination))
        .collect();
    let mut writer = scheduler
        .socket_packet_batch_writer(fixture.sender(), 2)
        .unwrap();
    assert_eq!(send_all(&mut writer, &batches).await, [2, 1]);
    let mut receiver = Receiver::new(
        scheduler
            .socket_packet_batch_reader(fixture.receiver(), 4)
            .unwrap(),
        4,
        2048,
    );
    let received: Vec<_> = receiver
        .datagrams(3)
        .await
        .into_iter()
        .map(|(datagram, _)| datagram)
        .collect();
    assert_eq!(received, datagrams);
    // A batch of one datagram more than a message carries is split across calls of a one-message writer.
    let mut single = scheduler
        .socket_packet_batch_writer(fixture.sender(), 1)
        .unwrap();
    let segments = single.limits().segments;
    let (datagrams, payload) = run(0, segments + 1, 64, 64);
    let batch = [PacketBatch::new(&payload, 64, destination)];
    assert_eq!(send_all(&mut single, &batch).await, [segments, 1]);
    let received: Vec<_> = receiver
        .datagrams(segments + 1)
        .await
        .into_iter()
        .map(|(datagram, _)| datagram)
        .collect();
    assert_eq!(received, datagrams);
    single.close().await.unwrap();
    writer.close().await.unwrap();
    receiver.close().await;
}

/// A zero segment size fails the whole call with `InvalidInput` before anything is sent; no batches send nothing; a zero capacity and a stream socket are rejected by both factories, and a capacity above the limit is accepted.
pub async fn rejections<F: PacketBatchFixture>(fixture: &F)
where
    <F::Scheduler as SocketOperation>::Socket: 'static,
{
    let scheduler = fixture.scheduler();
    let destination = Some(fixture.destination());
    let mut writer = scheduler
        .socket_packet_batch_writer(fixture.sender(), 4)
        .unwrap();
    rejected(
        writer
            .write_batches(
                &[
                    PacketBatch::datagram(b"first", destination),
                    PacketBatch::new(b"zero", 0, destination),
                ],
                &never(),
            )
            .await,
        io::ErrorKind::InvalidInput,
    );
    assert_eq!(writer.write_batches(&[], &never()).await.unwrap(), 0);
    assert_eq!(
        writer
            .write_batches(&[PacketBatch::datagram(b"after", destination)], &never())
            .await
            .unwrap(),
        1
    );
    let mut receiver = Receiver::new(
        scheduler
            .socket_packet_batch_reader(fixture.receiver(), 4)
            .unwrap(),
        4,
        64,
    );
    assert_eq!(
        receiver.datagrams(1).await[0].0,
        b"after",
        "a rejected call sent a datagram"
    );
    let kind = |result: io::Result<()>| result.unwrap_err().kind();
    for socket in [fixture.sender(), fixture.stream()] {
        let capacity = if std::ptr::eq(socket, fixture.sender()) {
            0
        } else {
            4
        };
        assert_eq!(
            kind(
                scheduler
                    .socket_packet_batch_writer(socket, capacity)
                    .map(drop)
            ),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            kind(
                scheduler
                    .socket_packet_batch_reader(socket, capacity)
                    .map(drop)
            ),
            io::ErrorKind::InvalidInput
        );
    }
    let mut large = scheduler
        .socket_packet_batch_writer(fixture.sender(), 1 << 20)
        .unwrap();
    large.close().await.unwrap();
    let mut large = scheduler
        .socket_packet_batch_reader(fixture.receiver(), 1 << 20)
        .unwrap();
    large.close().await.unwrap();
    writer.close().await.unwrap();
    receiver.close().await;
}

/// A read fills at most the shortest of its slots, its results and the reader's capacity, returns zero for no slots or no results, and reports a datagram truncated by a short slot.
pub async fn reader_bounds<F: PacketBatchFixture>(fixture: &F)
where
    <F::Scheduler as SocketOperation>::Socket: 'static,
{
    let scheduler = fixture.scheduler();
    let destination = Some(fixture.destination());
    let datagrams: Vec<_> = (0..4).map(|index| datagram(index, 100)).collect();
    let batches: Vec<_> = datagrams
        .iter()
        .map(|datagram| PacketBatch::datagram(datagram, destination))
        .collect();
    let mut writer = scheduler
        .socket_packet_batch_writer(fixture.sender(), 4)
        .unwrap();
    send_all(&mut writer, &batches).await;
    let mut reader = scheduler
        .socket_packet_batch_reader(fixture.receiver(), 2)
        .unwrap();
    let mut storage = vec![vec![0; 128]; 3];
    let mut results = [ReceivedPacketBatch::default(); 3];
    let mut received = Vec::new();
    // Bounded by the capacity, by the results and by the slots in turn, then one at a time until every datagram has arrived; each read takes at least one, so none waits for a datagram that never comes.
    for (slots, result_count, bound) in [(3, 3, 2), (3, 1, 1), (1, 3, 1)]
        .into_iter()
        .chain(std::iter::repeat((1, 1, 1)))
    {
        if received.len() == datagrams.len() {
            break;
        }
        let mut vectors: Vec<_> = storage[..slots]
            .iter_mut()
            .map(|slot| IoSliceMut::new(slot))
            .collect();
        let filled = reader
            .read_batches(&mut vectors, &mut results[..result_count], &never())
            .await
            .unwrap();
        assert!(
            (1..=bound).contains(&filled),
            "a read filled {filled} slots, beyond {bound}"
        );
        drop(vectors);
        for (slot, result) in storage.iter().zip(&results).take(filled) {
            received.push(slot[..result.bytes].to_vec());
        }
    }
    assert_eq!(received, datagrams);
    let mut vectors = [IoSliceMut::new(&mut storage[0])];
    assert_eq!(
        reader
            .read_batches(&mut [], &mut results, &never())
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        reader
            .read_batches(&mut vectors, &mut [], &never())
            .await
            .unwrap(),
        0
    );
    let long = datagram(9, 100);
    writer
        .write_batches(&[PacketBatch::datagram(&long, destination)], &never())
        .await
        .unwrap();
    let mut short = [0; 10];
    let filled = reader
        .read_batches(&mut [IoSliceMut::new(&mut short)], &mut results, &never())
        .await
        .unwrap();
    assert_eq!(filled, 1);
    assert!(
        results[0].truncated,
        "a short slot did not report truncation"
    );
    assert_eq!(results[0].bytes, 10);
    assert_eq!(short[..], long[..10]);
    writer.close().await.unwrap();
    reader.close().await.unwrap();
}

/// A read on a quiet socket waits until a cancellation, plain or watched, ends it with `Cancelled`, and the reader then receives what arrives next.
pub async fn pending_reads_cancel<F: PacketBatchFixture>(fixture: &F)
where
    <F::Scheduler as SocketOperation>::Socket: 'static,
{
    let scheduler = fixture.scheduler();
    let mut writer = scheduler
        .socket_packet_batch_writer(fixture.sender(), 1)
        .unwrap();
    let mut reader = scheduler
        .socket_packet_batch_reader(fixture.receiver(), 1)
        .unwrap();
    let mut slot = [0; 8];
    let mut results = [ReceivedPacketBatch::default()];
    for watched in [false, true] {
        let token = Cancellation::new();
        let waiting_on = if watched {
            token.watch()
        } else {
            token.clone()
        };
        let mut slots = [IoSliceMut::new(&mut slot)];
        let mut reading = pin!(reader.read_batches(&mut slots, &mut results, &waiting_on));
        assert!(
            poll_once(&mut reading).await.is_none(),
            "a read on a quiet socket completed"
        );
        token.cancel();
        let error = reading.await.unwrap_err();
        assert!(matches!(error, OperationError::Cancelled(_)), "{error}");
    }
    writer
        .write_batches(
            &[PacketBatch::datagram(b"next", Some(fixture.destination()))],
            &never(),
        )
        .await
        .unwrap();
    let filled = reader
        .read_batches(&mut [IoSliceMut::new(&mut slot)], &mut results, &never())
        .await
        .unwrap();
    assert_eq!((filled, &slot[..results[0].bytes]), (1, &b"next"[..]));
    writer.close().await.unwrap();
    reader.close().await.unwrap();
}

/// A read that is waiting on a quiet socket completes with the datagram that arrives next.
pub async fn pending_read_completes<F: PacketBatchFixture>(fixture: &F)
where
    <F::Scheduler as SocketOperation>::Socket: 'static,
{
    let scheduler = fixture.scheduler();
    let mut writer = scheduler
        .socket_packet_batch_writer(fixture.sender(), 1)
        .unwrap();
    let mut reader = scheduler
        .socket_packet_batch_reader(fixture.receiver(), 1)
        .unwrap();
    let mut slot = [0; 8];
    let mut results = [ReceivedPacketBatch::default()];
    let never = never();
    let filled = {
        let mut slots = [IoSliceMut::new(&mut slot)];
        let mut reading = pin!(reader.read_batches(&mut slots, &mut results, &never));
        assert!(
            poll_once(&mut reading).await.is_none(),
            "a read on a quiet socket completed"
        );
        writer
            .write_batches(
                &[PacketBatch::datagram(b"next", Some(fixture.destination()))],
                &never,
            )
            .await
            .unwrap();
        reading.await.unwrap()
    };
    assert_eq!((filled, &slot[..results[0].bytes]), (1, &b"next"[..]));
    writer.close().await.unwrap();
    reader.close().await.unwrap();
}

/// Connect the fixture's receiver to its sender, as systems require before a shutdown, and shut down its reads.
async fn shut_down_reads<F: PacketBatchFixture>(fixture: &F)
where
    F::Scheduler: SocketConnect + SocketShutdown,
{
    connect_receiver(fixture).await;
    fixture
        .scheduler()
        .socket_shutdown(fixture.receiver(), Shutdown::Read)
        .await
        .unwrap();
}

async fn connect_receiver<F: PacketBatchFixture>(fixture: &F)
where
    F::Scheduler: SocketConnect,
{
    fixture
        .scheduler()
        .socket_connect(fixture.receiver(), fixture.sender_address(), &never())
        .await
        .unwrap();
}

/// After a read shutdown, a batch read completes at once with no slots filled, as do later ones.
pub async fn reads_return_zero_after_a_read_shutdown<F: PacketBatchFixture>(fixture: &F)
where
    F::Scheduler: SocketConnect + SocketShutdown,
    <F::Scheduler as SocketOperation>::Socket: 'static,
{
    shut_down_reads(fixture).await;
    let mut reader = fixture
        .scheduler()
        .socket_packet_batch_reader(fixture.receiver(), 2)
        .unwrap();
    let (mut first, mut second) = ([0; 8], [0; 8]);
    let mut results = [ReceivedPacketBatch::default(); 2];
    for _ in 0..2 {
        let filled = reader
            .read_batches(
                &mut [IoSliceMut::new(&mut first), IoSliceMut::new(&mut second)],
                &mut results,
                &never(),
            )
            .await
            .unwrap();
        assert_eq!(filled, 0);
    }
    reader.close().await.unwrap();
}

/// A batch read pending when the socket's reads shut down completes with no slots filled.
pub async fn a_pending_read_returns_zero_at_a_read_shutdown<F: PacketBatchFixture>(fixture: &F)
where
    F::Scheduler: SocketConnect + SocketShutdown,
    <F::Scheduler as SocketOperation>::Socket: 'static,
{
    connect_receiver(fixture).await;
    let scheduler = fixture.scheduler();
    let mut reader = scheduler
        .socket_packet_batch_reader(fixture.receiver(), 1)
        .unwrap();
    let mut slot = [0; 8];
    let mut results = [ReceivedPacketBatch::default()];
    let never = never();
    {
        let mut slots = [IoSliceMut::new(&mut slot)];
        let mut reading = pin!(reader.read_batches(&mut slots, &mut results, &never));
        assert!(
            poll_once(&mut reading).await.is_none(),
            "a read on a quiet socket completed"
        );
        scheduler
            .socket_shutdown(fixture.receiver(), Shutdown::Read)
            .await
            .unwrap();
        assert_eq!(reading.await.unwrap(), 0);
    }
    reader.close().await.unwrap();
}

/// A batch read, pending on a socket connected to a port held by a socket connected to itself, or on Windows to a closed port, fails with the refusal the system reports for a datagram sent there: `ConnectionRefused`, or `ConnectionReset` on Windows.
pub async fn a_pending_read_fails_with_a_closed_peer_port_s_refusal<F: PacketBatchFixture>(
    fixture: &F,
) where
    F::Scheduler: SocketOpen + SocketBind + SocketLocalAddress + SocketClose + SocketConnect,
    <F::Scheduler as SocketOperation>::Socket: 'static,
{
    use crate::socket_packet_io::{assert_refused, connect_to_a_refusing_port, refusal_deadline};
    let scheduler = fixture.scheduler();
    let holder = connect_to_a_refusing_port(scheduler, fixture.receiver()).await;
    let mut reader = scheduler
        .socket_packet_batch_reader(fixture.receiver(), 4)
        .unwrap();
    let mut writer = scheduler.socket_packet_writer(fixture.receiver()).unwrap();
    let mut slot = [0; 8];
    let mut results = [ReceivedPacketBatch::default()];
    {
        let (deadline, _done) = refusal_deadline();
        let mut slots = [IoSliceMut::new(&mut slot)];
        let mut reading = pin!(reader.read_batches(&mut slots, &mut results, &deadline));
        assert!(
            poll_once(&mut reading).await.is_none(),
            "a read on a quiet socket completed"
        );
        writer.write(b"refused", None, &never()).await.unwrap();
        assert_refused(reading.await.unwrap_err());
    }
    writer.close().await.unwrap();
    reader.close().await.unwrap();
    if let Some(holder) = holder {
        scheduler.socket_close(holder).await.unwrap();
    }
}

/// After a write shutdown, a batch write fails with `BrokenPipe` at once, sending nothing.
pub async fn writes_after_a_write_shutdown_fail_with_broken_pipe<F: PacketBatchFixture>(fixture: &F)
where
    F::Scheduler: SocketConnect + SocketShutdown,
    <F::Scheduler as SocketOperation>::Socket: 'static,
{
    let scheduler = fixture.scheduler();
    scheduler
        .socket_connect(fixture.sender(), fixture.destination(), &never())
        .await
        .unwrap();
    scheduler
        .socket_shutdown(fixture.sender(), Shutdown::Write)
        .await
        .unwrap();
    let mut writer = scheduler
        .socket_packet_batch_writer(fixture.sender(), 4)
        .unwrap();
    let payload = [0; 32];
    for batch in [
        PacketBatch::datagram(b"after", None),
        PacketBatch::new(&payload, 8, None),
    ] {
        rejected(
            writer.write_batches(&[batch], &never()).await,
            io::ErrorKind::BrokenPipe,
        );
    }
    writer.close().await.unwrap();
}

/// Transfers with a cancelled cancellation return `Cancelled` before sending or receiving anything; closed handles refuse transfers with `BrokenPipe`, and close may be repeated.
pub async fn closed<F: PacketBatchFixture>(fixture: &F)
where
    <F::Scheduler as SocketOperation>::Socket: 'static,
{
    let scheduler = fixture.scheduler();
    let mut writer = scheduler
        .socket_packet_batch_writer(fixture.sender(), 1)
        .unwrap();
    let mut reader = scheduler
        .socket_packet_batch_reader(fixture.receiver(), 1)
        .unwrap();
    let cancelled = Cancellation::new();
    cancelled.cancel();
    let destination = Some(fixture.destination());
    let mut slot = [0; 8];
    let mut results = [ReceivedPacketBatch::default()];
    let error = writer
        .write_batches(
            &[PacketBatch::datagram(b"cancelled", destination)],
            &cancelled,
        )
        .await
        .unwrap_err();
    assert!(matches!(error, OperationError::Cancelled(_)), "{error}");
    let error = reader
        .read_batches(&mut [IoSliceMut::new(&mut slot)], &mut results, &cancelled)
        .await
        .unwrap_err();
    assert!(matches!(error, OperationError::Cancelled(_)), "{error}");
    writer
        .write_batches(&[PacketBatch::datagram(b"after", destination)], &never())
        .await
        .unwrap();
    let filled = reader
        .read_batches(&mut [IoSliceMut::new(&mut slot)], &mut results, &never())
        .await
        .unwrap();
    assert_eq!(
        &slot[..results[0].bytes],
        b"after",
        "a cancelled write sent its datagram"
    );
    assert_eq!(filled, 1);
    for _ in 0..2 {
        writer.close().await.unwrap();
        reader.close().await.unwrap();
    }
    rejected(
        writer
            .write_batches(
                &[PacketBatch::datagram(
                    b"closed",
                    Some(fixture.destination()),
                )],
                &never(),
            )
            .await,
        io::ErrorKind::BrokenPipe,
    );
    rejected(
        reader
            .read_batches(&mut [IoSliceMut::new(&mut slot)], &mut results, &never())
            .await,
        io::ErrorKind::BrokenPipe,
    );
}

#[cfg(any(target_os = "linux", target_os = "android"))]
/// The datagrams `receive` returns until `count` have arrived, and each receive's segment size, for single-datagram readers.
async fn single_datagrams(
    count: usize,
    mut receive: impl AsyncFnMut() -> (Vec<u8>, Option<usize>),
) -> (Vec<Vec<u8>>, Vec<Option<usize>>) {
    let mut datagrams = Vec::new();
    let mut sizes = Vec::new();
    while datagrams.len() < count {
        let (bytes, segment_size) = receive().await;
        datagrams.extend(datagrams_of(&bytes, segment_size));
        sizes.push(segment_size);
    }
    assert_eq!(
        datagrams.len(),
        count,
        "more datagrams arrived than were sent"
    );
    (datagrams, sizes)
}

#[cfg(any(target_os = "linux", target_os = "android"))]
/// With `ReceiveCoalescing` enabled, a segmented batch arrives as a run that every reader reports with its segment size: the batch reader, a borrowed receive and an owned one. Disabled again, the same batch arrives as separate datagrams.
pub async fn coalescing<F: PacketBatchFixture>(fixture: &F)
where
    <F::Scheduler as SocketOperation>::Socket: 'static,
{
    let scheduler = fixture.scheduler();
    let receiver = fixture.receiver();
    scheduler
        .socket_set_option(receiver, ReceiveCoalescing, true, &never())
        .await
        .unwrap();
    let mut writer = scheduler
        .socket_packet_batch_writer(fixture.sender(), 8)
        .unwrap();
    // A run arrives only from a segmented send, which every platform with coalescing has.
    assert!(
        writer.limits().segments > 1,
        "a coalescing backend did not segment"
    );
    let (datagrams, payload) = run(0, 10, 1000, 500);
    let batch = [PacketBatch::new(
        &payload,
        1000,
        Some(fixture.destination()),
    )];

    send_all(&mut writer, &batch).await;
    let mut batch_reader = Receiver::new(
        scheduler.socket_packet_batch_reader(receiver, 4).unwrap(),
        4,
        65_535,
    );
    let received = batch_reader.datagrams(10).await;
    assert_eq!(
        received
            .iter()
            .map(|(datagram, _)| datagram.clone())
            .collect::<Vec<_>>(),
        datagrams
    );
    assert!(
        received
            .iter()
            .all(|(_, result)| result.segment_size == Some(1000)),
        "the batch reader did not report a run"
    );

    let mut reader = scheduler.socket_packet_reader(receiver).unwrap();
    send_all(&mut writer, &batch).await;
    let mut buffer = vec![0; 65_535];
    let (borrowed, sizes) = single_datagrams(10, async || {
        let result = reader.read_into(&mut buffer, &never()).await.unwrap();
        (buffer[..result.bytes].to_vec(), result.segment_size)
    })
    .await;
    assert_eq!(borrowed, datagrams);
    assert_eq!(
        sizes[0],
        Some(1000),
        "a borrowed receive did not report the run"
    );

    send_all(&mut writer, &batch).await;
    let (owned, sizes) = single_datagrams(10, async || {
        let message = reader.read(&never()).await.unwrap().unwrap();
        (message.payload().to_vec(), message.segment_size())
    })
    .await;
    assert_eq!(owned, datagrams);
    assert_eq!(
        sizes[0],
        Some(1000),
        "an owned receive did not report the run"
    );

    scheduler
        .socket_set_option(receiver, ReceiveCoalescing, false, &never())
        .await
        .unwrap();
    send_all(&mut writer, &batch).await;
    let received = batch_reader.datagrams(10).await;
    assert!(
        received
            .iter()
            .all(|(_, result)| result.segment_size.is_none()),
        "a receive without coalescing reported a run"
    );
    writer.close().await.unwrap();
    reader.close().await.unwrap();
    batch_reader.close().await;
}

#[cfg(any(target_os = "linux", target_os = "android"))]
/// A slot shorter than a coalesced run truncates it, reporting the copied prefix and the segment size.
pub async fn truncated_run<F: PacketBatchFixture>(fixture: &F)
where
    <F::Scheduler as SocketOperation>::Socket: 'static,
{
    let scheduler = fixture.scheduler();
    let receiver = fixture.receiver();
    scheduler
        .socket_set_option(receiver, ReceiveCoalescing, true, &never())
        .await
        .unwrap();
    let mut writer = scheduler
        .socket_packet_batch_writer(fixture.sender(), 1)
        .unwrap();
    assert!(
        writer.limits().segments > 1,
        "a coalescing backend did not segment"
    );
    let (_, payload) = run(0, 10, 1000, 1000);
    send_all(
        &mut writer,
        &[PacketBatch::new(
            &payload,
            1000,
            Some(fixture.destination()),
        )],
    )
    .await;
    let mut reader = scheduler.socket_packet_batch_reader(receiver, 1).unwrap();
    let mut slot = [0; 1500];
    let mut results = [ReceivedPacketBatch::default()];
    let filled = reader
        .read_batches(&mut [IoSliceMut::new(&mut slot)], &mut results, &never())
        .await
        .unwrap();
    assert_eq!(filled, 1);
    assert_eq!(slot[..results[0].bytes], payload[..results[0].bytes]);
    assert!(
        results[0].truncated,
        "a short slot did not truncate the run"
    );
    assert_eq!(results[0].bytes, 1500);
    assert_eq!(results[0].segment_size, Some(1000));
    writer.close().await.unwrap();
    reader.close().await.unwrap();
}

#[cfg(any(target_os = "linux", target_os = "android"))]
/// Gets of `ReceiveCoalescing` return the kernel's value, initially disabled.
pub async fn coalescing_option<F: CoalescingOptionFixture>(fixture: &F) {
    let scheduler = fixture.scheduler();
    let receiver = fixture.packet();
    let get = async || {
        scheduler
            .socket_get_option(receiver, ReceiveCoalescing, &never())
            .await
            .unwrap()
    };
    assert!(!get().await);
    for enabled in [true, false] {
        scheduler
            .socket_set_option(receiver, ReceiveCoalescing, enabled, &never())
            .await
            .unwrap();
        assert_eq!(get().await, enabled);
    }
}

/// Stream sockets reject `ReceiveCoalescing` with `InvalidInput`, whether or not the backend supports it.
pub async fn coalescing_streams<F: CoalescingOptionFixture>(fixture: &F) {
    let scheduler = fixture.scheduler();
    let stream = fixture.stream();
    let kind = io::ErrorKind::InvalidInput;
    rejected(
        scheduler
            .socket_set_option(stream, ReceiveCoalescing, true, &never())
            .await,
        kind,
    );
    rejected(
        scheduler
            .socket_get_option(stream, ReceiveCoalescing, &never())
            .await,
        kind,
    );
}

/// A backend or platform without receive coalescing returns `Unsupported` from setting and getting it on a packet socket.
pub async fn coalescing_unsupported<F: CoalescingOptionFixture>(fixture: &F) {
    let scheduler = fixture.scheduler();
    let receiver = fixture.packet();
    let kind = io::ErrorKind::Unsupported;
    rejected(
        scheduler
            .socket_set_option(receiver, ReceiveCoalescing, true, &never())
            .await,
        kind,
    );
    rejected(
        scheduler
            .socket_get_option(receiver, ReceiveCoalescing, &never())
            .await,
        kind,
    );
}

#[cfg(any(target_os = "linux", target_os = "android"))]
/// Receive one run through `form`, checking its payload, and return the segment size reported; a peek reports what the receive that consumes it does.
async fn receive_run(
    reader: &mut impl SocketPacketReader,
    pooled: &mut impl SocketPacketReader,
    form: crate::packet_ecn::Form,
    payload: &[u8],
) -> Option<usize> {
    use crate::packet_ecn::Form;
    let never = never();
    let mut buffer = vec![0; 65_535];
    let result = match form {
        Form::Read => {
            let message = reader.read(&never).await.unwrap().unwrap();
            assert_eq!(message.payload(), payload, "{form:?} lost the run");
            return message.segment_size();
        }
        Form::PooledReader => {
            let message = pooled.read(&never).await.unwrap().unwrap();
            assert_eq!(message.payload(), payload, "{form:?} lost the run");
            return message.segment_size();
        }
        Form::ReadInto => reader.read_into(&mut buffer, &never).await,
        Form::ReadVectored => {
            let (head, tail) = buffer.split_at_mut(2000);
            reader
                .read_vectored(&mut [IoSliceMut::new(head), IoSliceMut::new(tail)], &never)
                .await
        }
        Form::Peek => {
            let peeked = reader
                .read_into_with_flags(&mut buffer, SocketReceiveFlags { peek: true }, &never)
                .await
                .unwrap();
            let consumed = reader.read_into(&mut buffer, &never).await.unwrap();
            assert_eq!(
                peeked.segment_size, consumed.segment_size,
                "a peek reported another segment size"
            );
            Ok(peeked)
        }
        Form::ReadVectoredWithFlags => {
            let (head, tail) = buffer.split_at_mut(2000);
            reader
                .read_vectored_with_flags(
                    &mut [IoSliceMut::new(head), IoSliceMut::new(tail)],
                    SocketReceiveFlags::default(),
                    &never,
                )
                .await
        }
        Form::ReadOwned => {
            let (result, owned) = reader.read_owned(vec![0; 65_535], &never).await;
            buffer = owned;
            result
        }
        Form::ReadOwnedVectored => {
            let (result, owned) = reader
                .read_owned_vectored(
                    IoBuffersMut::new(vec![vec![0; 2000], vec![0; 63_535]]),
                    SocketReceiveFlags::default(),
                    &never,
                )
                .await;
            buffer = owned.into_inner().concat();
            result
        }
    };
    let result = result.unwrap();
    assert_eq!(&buffer[..result.bytes], payload, "{form:?} lost the run");
    result.segment_size
}

#[cfg(any(target_os = "linux", target_os = "android"))]
/// With `UDP_GRO` enabled natively, a run sent natively reaches every receive form of a single-datagram reader, its pooled reader included, with its segment size; disabled, it arrives as separate datagrams without one. Every backend that reports the segment size passes this, whether or not it implements `ReceiveCoalescing`.
pub async fn coalesced_single_receives<F: crate::NativeCoalescingFixture>(fixture: &F)
where
    <F::Scheduler as SocketOperation>::Socket: 'static,
{
    use crate::EcnRole;
    let scheduler = fixture.scheduler();
    let receiver = fixture.socket(EcnRole::Receiver);
    let mut reader = scheduler.socket_packet_reader(receiver).unwrap();
    let pool = scheduler
        .buffer_pool(BufferPoolOptions::new(2, 65_535))
        .unwrap();
    let mut pooled = scheduler
        .socket_packet_reader_with_pool(receiver, pool)
        .unwrap();
    let (datagrams, payload) = run(0, 4, 1000, 500);
    fixture.set_native_coalescing(true);
    for form in crate::packet_ecn::FORMS {
        fixture.send_native_segmented(&payload, 1000);
        assert_eq!(
            receive_run(&mut reader, &mut pooled, form, &payload).await,
            Some(1000),
            "{form:?} did not report the run"
        );
    }
    fixture.set_native_coalescing(false);
    fixture.send_native_segmented(&payload, 1000);
    let mut buffer = vec![0; 65_535];
    for datagram in &datagrams {
        let result = reader.read_into(&mut buffer, &never()).await.unwrap();
        assert_eq!(&buffer[..result.bytes], &datagram[..]);
        assert_eq!(
            result.segment_size, None,
            "an uncoalesced receive reported a run"
        );
    }
    pooled.close().await.unwrap();
    reader.close().await.unwrap();
}
