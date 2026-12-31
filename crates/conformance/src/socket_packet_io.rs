// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Scheduler-bound packet handles over fresh, bound, unconnected datagram pairs.

use crate::socket::cancelled;
use base_scheduler::*;
use futures_lite::future::{poll_once, zip};
use std::{
    io::{self, IoSlice, IoSliceMut},
    net::Shutdown,
    pin::pin,
};

/// Receive sender metadata, preserve packet boundaries, report truncation, and send empty datagrams through reusable borrowed handles.
pub async fn borrowed<S>(scheduler: &S, sender: &S::Socket, receiver: &S::Socket)
where
    S: SocketPacketReading + SocketPacketWriting + SocketLocalAddress,
    S::Socket: 'static,
{
    let never = Cancellation::never();
    let address = scheduler.socket_local_address(receiver).unwrap();
    let peer = scheduler.socket_local_address(sender).unwrap();
    let mut writer = scheduler.socket_packet_writer(sender).unwrap();
    let mut reader = scheduler.socket_packet_reader(receiver).unwrap();
    let mut prefix = [0; 2];
    let mut suffix = [0; 2];
    let mut vectors = [IoSliceMut::new(&mut prefix), IoSliceMut::new(&mut suffix)];
    let sending = [IoSlice::new(b"abc"), IoSlice::new(b"def")];
    let (read, sent) = zip(
        reader.read_vectored(&mut vectors, &never),
        writer.write_vectored(&sending, Some(address), &never),
    )
    .await;
    let read = read.unwrap();
    assert_eq!(sent.unwrap(), 6);
    assert_eq!(read.bytes, 4);
    assert_eq!(read.address, Some(peer));
    assert!(read.truncated);
    assert!(!read.control_truncated);
    assert_eq!((&prefix, &suffix), (b"ab", b"cd"));
    let mut bytes = [0; 8];
    let (read, sent) = zip(
        reader.read_into(&mut bytes, &never),
        writer.write(b"next", Some(address), &never),
    )
    .await;
    let read = read.unwrap();
    assert_eq!(sent.unwrap(), 4);
    assert_eq!(read.bytes, 4);
    assert_eq!(&bytes[..read.bytes], b"next");
    assert!(!read.truncated);
    let (read, sent) = zip(
        reader.read_into(&mut bytes, &never),
        writer.write(b"", Some(address), &never),
    )
    .await;
    assert_eq!(sent.unwrap(), 0);
    let read = read.unwrap();
    assert_eq!(read.bytes, 0);
    assert_eq!(read.address, Some(peer));
    assert!(!read.truncated);
    let source = b"owned".to_vec();
    let pointer = source.as_ptr() as usize;
    let (read, (sent, source)) = zip(
        reader.read_into(&mut bytes, &never),
        writer.write_owned(source, Some(address), &never),
    )
    .await;
    assert_eq!(sent.unwrap(), 5);
    assert_eq!(source.as_ptr() as usize, pointer);
    assert_eq!(read.unwrap().bytes, 5);
    assert_eq!(&bytes[..5], b"owned");
    reader.close().await.unwrap();
    writer.close().await.unwrap();
}

/// Owned packets retain their sender, empty payload, truncated prefix, and independent pool ownership after reader retirement.
pub async fn owned<S>(scheduler: &S, sender: &S::Socket, receiver: &S::Socket)
where
    S: SocketPacketReading + SocketPacketWriting + SocketLocalAddress,
    S::Socket: 'static,
{
    let never = Cancellation::never();
    let address = scheduler.socket_local_address(receiver).unwrap();
    let peer = scheduler.socket_local_address(sender).unwrap();
    let pool = scheduler.buffer_pool(BufferPoolOptions::new(2, 4)).unwrap();
    let mut reader = scheduler
        .socket_packet_reader_with_pool(receiver, pool.clone())
        .unwrap();
    let mut writer = scheduler.socket_packet_writer(sender).unwrap();
    let (first, sent) = zip(
        reader.read(&never),
        writer.write(b"abcdef", Some(address), &never),
    )
    .await;
    assert_eq!(sent.unwrap(), 6);
    let mut first = first.unwrap().unwrap();
    assert_eq!(first.payload(), b"abcd");
    assert!(first.truncated());
    assert_eq!(first.address().unwrap().to_socket_address(), peer);
    first.payload_mut()[0] = b'A';
    let first = first.into_payload().share();
    let (empty, sent) = zip(
        reader.read(&never),
        writer.write(b"", Some(address), &never),
    )
    .await;
    assert_eq!(sent.unwrap(), 0);
    let empty = empty.unwrap().unwrap();
    assert!(empty.payload().is_empty());
    assert!(!empty.truncated());
    assert_eq!(empty.address().unwrap().to_socket_address(), peer);
    assert!(pool.try_acquire().is_none());
    let cancellation = Cancellation::new();
    {
        let mut read = pin!(reader.read(&cancellation));
        assert!(poll_once(read.as_mut()).await.is_none());
        cancellation.cancel();
        cancelled(read.await);
    }
    reader.close().await.unwrap();
    writer.close().await.unwrap();
    assert_eq!(first.as_ref(), b"Abcd");
    assert!(empty.payload().is_empty());
    drop((first, empty));
    assert!(pool.try_acquire().is_some());
    assert!(reader.read(&never).await.unwrap().is_none());
}

/// Cancel and abandon pending reads, then reuse the handles; pre-cancelled writes preserve their owner and emit no datagram.
pub async fn cancellation<S>(scheduler: &S, sender: &S::Socket, receiver: &S::Socket)
where
    S: SocketPacketReading + SocketPacketWriting + SocketLocalAddress,
    S::Socket: 'static,
{
    let never = Cancellation::never();
    let address = scheduler.socket_local_address(receiver).unwrap();
    let pool = scheduler
        .buffer_pool(BufferPoolOptions::new(1, 16))
        .unwrap();
    let mut reader = scheduler
        .socket_packet_reader_with_pool(receiver, pool.clone())
        .unwrap();
    let mut writer = scheduler.socket_packet_writer(sender).unwrap();
    let cancellation = Cancellation::new();
    {
        let mut read = pin!(reader.read(&cancellation));
        assert!(poll_once(read.as_mut()).await.is_none());
        assert!(
            pool.try_acquire().is_some(),
            "idle packet readers must return unused buffers"
        );
        cancellation.cancel();
        cancelled(read.await);
    }
    let mut bytes = [0; 16];
    cancelled(reader.read_into(&mut bytes, &cancellation).await);
    cancelled(reader.read(&cancellation).await);
    cancelled(
        writer
            .write(b"cancelled", Some(address), &cancellation)
            .await,
    );
    cancelled(
        writer
            .write_vectored(&[IoSlice::new(b"cancelled")], Some(address), &cancellation)
            .await,
    );
    let source = b"cancelled".to_vec();
    let pointer = source.as_ptr() as usize;
    let (result, source) = writer
        .write_owned(source, Some(address), &cancellation)
        .await;
    cancelled(result);
    assert_eq!(source.as_ptr() as usize, pointer);
    {
        let mut read = pin!(reader.read_into(&mut bytes, &never));
        assert!(poll_once(read.as_mut()).await.is_none());
    }
    {
        let mut read = pin!(reader.read(&never));
        assert!(poll_once(read.as_mut()).await.is_none());
    }
    assert!(pool.try_acquire().is_some());
    let (read, sent) = zip(
        reader.read(&never),
        writer.write(b"sentinel", Some(address), &never),
    )
    .await;
    assert_eq!(sent.unwrap(), 8);
    assert_eq!(read.unwrap().unwrap().payload(), b"sentinel");
    reader.close().await.unwrap();
    writer.close().await.unwrap();
}

/// Connect `receiver` to `sender`, as systems require before a shutdown, and shut down its reads.
async fn shut_down_reads<S>(scheduler: &S, sender: &S::Socket, receiver: &S::Socket)
where
    S: SocketLocalAddress + SocketConnect + SocketShutdown,
{
    let never = Cancellation::never();
    let peer = scheduler.socket_local_address(sender).unwrap();
    scheduler
        .socket_connect(receiver, peer, &never)
        .await
        .unwrap();
    scheduler
        .socket_shutdown(receiver, Shutdown::Read)
        .await
        .unwrap();
}

/// A closed receive: zero bytes, `closed` set, and nothing else.
fn assert_closed(result: OperationResult<SocketReceiveResult>) {
    assert_eq!(
        result.unwrap(),
        SocketReceiveResult {
            closed: true,
            ..SocketReceiveResult::default()
        }
    );
}

/// After a read shutdown, each read into caller buffers, borrowed or owned, completes at once with `closed` set.
pub async fn reads_into_buffers_report_closed_after_a_read_shutdown<S>(
    scheduler: &S,
    sender: &S::Socket,
    receiver: &S::Socket,
) where
    S: SocketPacketReading + SocketLocalAddress + SocketConnect + SocketShutdown,
    S::Socket: 'static,
{
    let never = Cancellation::never();
    shut_down_reads(scheduler, sender, receiver).await;
    let mut reader = scheduler.socket_packet_reader(receiver).unwrap();
    let mut bytes = [0; 8];
    assert_closed(reader.read_into(&mut bytes, &never).await);
    assert_closed(
        reader
            .read_vectored(&mut [IoSliceMut::new(&mut bytes)], &never)
            .await,
    );
    assert_closed(
        reader
            .read_into_with_flags(&mut bytes, SocketReceiveFlags::default(), &never)
            .await,
    );
    assert_closed(
        reader
            .read_vectored_with_flags(
                &mut [IoSliceMut::new(&mut bytes)],
                SocketReceiveFlags::default(),
                &never,
            )
            .await,
    );
    let (result, buffer) = reader.read_owned(vec![0x5a; 8], &never).await;
    assert_closed(result);
    assert_eq!(buffer, [0x5a; 8]);
    let (result, buffers) = reader
        .read_owned_vectored(vec![vec![0x5a; 8]], SocketReceiveFlags::default(), &never)
        .await;
    assert_closed(result);
    assert_eq!(buffers, [vec![0x5a; 8]]);
    reader.close().await.unwrap();
}

/// After a read shutdown, a message read completes at once with `None`, as do later ones.
pub async fn message_reads_return_none_after_a_read_shutdown<S>(
    scheduler: &S,
    sender: &S::Socket,
    receiver: &S::Socket,
) where
    S: SocketPacketReading + SocketLocalAddress + SocketConnect + SocketShutdown,
    S::Socket: 'static,
{
    let never = Cancellation::never();
    shut_down_reads(scheduler, sender, receiver).await;
    let mut reader = scheduler.socket_packet_reader(receiver).unwrap();
    assert!(reader.read(&never).await.unwrap().is_none());
    assert!(reader.read(&never).await.unwrap().is_none());
    reader.close().await.unwrap();
}

/// A `read_into` pending when the socket's reads shut down completes with `closed` set.
pub async fn a_pending_read_into_reports_closed_at_a_read_shutdown<S>(
    scheduler: &S,
    sender: &S::Socket,
    receiver: &S::Socket,
) where
    S: SocketPacketReading + SocketLocalAddress + SocketConnect + SocketShutdown,
    S::Socket: 'static,
{
    let never = Cancellation::never();
    let peer = scheduler.socket_local_address(sender).unwrap();
    scheduler
        .socket_connect(receiver, peer, &never)
        .await
        .unwrap();
    let mut reader = scheduler.socket_packet_reader(receiver).unwrap();
    let mut bytes = [0; 8];
    {
        let mut read = pin!(reader.read_into(&mut bytes, &never));
        assert!(poll_once(read.as_mut()).await.is_none());
        scheduler
            .socket_shutdown(receiver, Shutdown::Read)
            .await
            .unwrap();
        assert_closed(read.await);
    }
    reader.close().await.unwrap();
}

/// A `read_owned_vectored` pending when the socket's reads shut down completes with `closed` set and returns its buffers unchanged.
pub async fn a_pending_owned_read_reports_closed_at_a_read_shutdown<S>(
    scheduler: &S,
    sender: &S::Socket,
    receiver: &S::Socket,
) where
    S: SocketPacketReading + SocketLocalAddress + SocketConnect + SocketShutdown,
    S::Socket: 'static,
{
    let never = Cancellation::never();
    let peer = scheduler.socket_local_address(sender).unwrap();
    scheduler
        .socket_connect(receiver, peer, &never)
        .await
        .unwrap();
    let mut reader = scheduler.socket_packet_reader(receiver).unwrap();
    {
        let mut read = pin!(reader.read_owned_vectored(
            vec![vec![0x5a; 8]],
            SocketReceiveFlags::default(),
            &never
        ));
        assert!(poll_once(read.as_mut()).await.is_none());
        scheduler
            .socket_shutdown(receiver, Shutdown::Read)
            .await
            .unwrap();
        let (result, buffers) = read.await;
        assert_closed(result);
        assert_eq!(buffers, [vec![0x5a; 8]]);
    }
    reader.close().await.unwrap();
}

/// A message read pending when the socket's reads shut down completes with `None`.
pub async fn a_pending_message_read_returns_none_at_a_read_shutdown<S>(
    scheduler: &S,
    sender: &S::Socket,
    receiver: &S::Socket,
) where
    S: SocketPacketReading + SocketLocalAddress + SocketConnect + SocketShutdown,
    S::Socket: 'static,
{
    let never = Cancellation::never();
    let peer = scheduler.socket_local_address(sender).unwrap();
    scheduler
        .socket_connect(receiver, peer, &never)
        .await
        .unwrap();
    let mut reader = scheduler.socket_packet_reader(receiver).unwrap();
    {
        let mut read = pin!(reader.read(&never));
        assert!(poll_once(read.as_mut()).await.is_none());
        scheduler
            .socket_shutdown(receiver, Shutdown::Read)
            .await
            .unwrap();
        assert!(read.await.unwrap().is_none());
    }
    reader.close().await.unwrap();
}

/// An empty datagram is a zero-byte receive from its sender with `closed` clear, and a message read returns it.
pub async fn empty_datagrams_are_not_closed<S>(
    scheduler: &S,
    sender: &S::Socket,
    receiver: &S::Socket,
) where
    S: SocketPacketReading + SocketPacketWriting + SocketLocalAddress,
    S::Socket: 'static,
{
    let never = Cancellation::never();
    let address = scheduler.socket_local_address(receiver).unwrap();
    let peer = scheduler.socket_local_address(sender).unwrap();
    let mut writer = scheduler.socket_packet_writer(sender).unwrap();
    let mut reader = scheduler.socket_packet_reader(receiver).unwrap();
    let mut bytes = [0; 8];
    let (read, sent) = zip(
        reader.read_into(&mut bytes, &never),
        writer.write(b"", Some(address), &never),
    )
    .await;
    assert_eq!(sent.unwrap(), 0);
    assert_eq!(
        read.unwrap(),
        SocketReceiveResult {
            address: Some(peer),
            ..SocketReceiveResult::default()
        }
    );
    let (read, sent) = zip(
        reader.read(&never),
        writer.write(b"", Some(address), &never),
    )
    .await;
    assert_eq!(sent.unwrap(), 0);
    let message = read.unwrap().expect("an empty datagram, not a closed read");
    assert!(message.payload().is_empty());
    reader.close().await.unwrap();
    writer.close().await.unwrap();
}

/// How long a read waits for a refusal. ICMP over loopback arrives at once, so a read still pending after this means no refusal came.
const REFUSAL: std::time::Duration = std::time::Duration::from_secs(5);

/// Assert that a read waiting for a refusal failed with it, rather than being cancelled at the deadline or failing otherwise.
#[track_caller]
pub(crate) fn assert_refused(error: OperationError) {
    assert!(
        !matches!(error, OperationError::Cancelled(_)),
        "no refusal arrived within {REFUSAL:?}: the system sent none, or dropped it, as macOS's ICMP rate limit can, or on Windows another socket took the closed port"
    );
    assert_eq!(
        error.kind(),
        refusal(),
        "the read failed with {error}, not the refusal"
    );
}

/// A cancellation that a helper thread cancels `REFUSAL` after this call, or as soon as the returned sender is dropped, after which nothing waits on it.
pub(crate) fn refusal_deadline() -> (Cancellation, std::sync::mpsc::Sender<()>) {
    let token = Cancellation::new();
    let (done, finished) = std::sync::mpsc::channel::<()>();
    let cancel = token.clone();
    std::thread::spawn(move || {
        let _ = finished.recv_timeout(REFUSAL);
        cancel.cancel();
    });
    (token, done)
}

/// Connect `receiver` to a port on its own address that refuses its datagrams, and return the socket that holds the port, if any, for the case to close once its refusal has arrived. The scheduler opens a datagram socket and binds it to take an ephemeral port on the receiver's address, so that the cases need no networking from the platform's standard library. Except on Windows, the socket is then connected to its own address: a connected datagram socket takes only its peer's datagrams, so the system finds no socket for the receiver's and refuses them, while the port stays in use, so that no other socket binding an ephemeral port can take it and receive them instead, as one could take a port that had been freed. Windows sends no refusal for a datagram that a connected socket does not take, so there the socket is closed to free the port, and another socket can still take it.
pub(crate) async fn connect_to_a_refusing_port<S>(
    scheduler: &S,
    receiver: &S::Socket,
) -> Option<S::Socket>
where
    S: SocketOpen + SocketBind + SocketLocalAddress + SocketClose + SocketConnect,
{
    let never = Cancellation::never();
    let local = scheduler.socket_local_address(receiver).unwrap();
    let holder = scheduler
        .socket_open(
            SocketDomain::from(local),
            SocketType::Datagram,
            Some(SocketProtocol::Udp),
            &never,
        )
        .await
        .unwrap();
    // A copy of the receiver's address, so that an IPv6 receiver's scope ID is kept.
    let mut any = local;
    any.set_port(0);
    scheduler.socket_bind(&holder, any, &never).await.unwrap();
    let refusing = scheduler.socket_local_address(&holder).unwrap();
    #[cfg(windows)]
    let holder = {
        scheduler.socket_close(holder).await.unwrap();
        None
    };
    #[cfg(not(windows))]
    let holder = {
        scheduler
            .socket_connect(&holder, refusing, &never)
            .await
            .unwrap();
        Some(holder)
    };
    scheduler
        .socket_connect(receiver, refusing, &never)
        .await
        .unwrap();
    holder
}

/// Close the socket that `connect_to_a_refusing_port` returned, once the case's refusal has arrived. On Windows there is none, as the port was freed.
pub(crate) async fn release_refusing_port<S: SocketClose>(
    scheduler: &S,
    holder: Option<S::Socket>,
) {
    #[cfg(not(windows))]
    scheduler
        .socket_close(holder.expect("a holder, except on Windows"))
        .await
        .unwrap();
    #[cfg(windows)]
    let _ = (scheduler, holder);
}

/// The refusal the system reports for a datagram sent to a closed port: `ConnectionRefused`, or `ConnectionReset` on Windows.
fn refusal() -> io::ErrorKind {
    #[cfg(windows)]
    let refusal = io::ErrorKind::ConnectionReset;
    #[cfg(not(windows))]
    let refusal = io::ErrorKind::ConnectionRefused;
    refusal
}

/// A read into a buffer, pending on a socket connected to a port held by a socket connected to itself, or on Windows to a closed port, fails with the refusal the system reports for a datagram sent there: `ConnectionRefused`, or `ConnectionReset` on Windows.
pub async fn a_pending_read_fails_with_a_closed_peer_port_s_refusal<S>(
    scheduler: &S,
    _sender: &S::Socket,
    receiver: &S::Socket,
) where
    S: SocketPacketReading
        + SocketPacketWriting
        + SocketOpen
        + SocketBind
        + SocketLocalAddress
        + SocketClose
        + SocketConnect,
    S::Socket: 'static,
{
    let never = Cancellation::never();
    let holder = connect_to_a_refusing_port(scheduler, receiver).await;
    let mut reader = scheduler.socket_packet_reader(receiver).unwrap();
    let mut writer = scheduler.socket_packet_writer(receiver).unwrap();
    let mut bytes = [0; 8];
    {
        let (deadline, _done) = refusal_deadline();
        let mut read = pin!(reader.read_into(&mut bytes, &deadline));
        assert!(poll_once(read.as_mut()).await.is_none());
        writer.write(b"refused", None, &never).await.unwrap();
        assert_refused(read.await.unwrap_err());
    }
    writer.close().await.unwrap();
    reader.close().await.unwrap();
    release_refusing_port(scheduler, holder).await;
}

/// A pooled read, pending on a socket connected to a port held by a socket connected to itself, or on Windows to a closed port, fails with the refusal the system reports for a datagram sent there: `ConnectionRefused`, or `ConnectionReset` on Windows.
pub async fn a_pending_pooled_read_fails_with_a_closed_peer_port_s_refusal<S>(
    scheduler: &S,
    _sender: &S::Socket,
    receiver: &S::Socket,
) where
    S: SocketPacketReading
        + SocketPacketWriting
        + SocketOpen
        + SocketBind
        + SocketLocalAddress
        + SocketClose
        + SocketConnect,
    S::Socket: 'static,
{
    let never = Cancellation::never();
    let holder = connect_to_a_refusing_port(scheduler, receiver).await;
    let mut reader = scheduler.socket_packet_reader(receiver).unwrap();
    let mut writer = scheduler.socket_packet_writer(receiver).unwrap();
    {
        let (deadline, _done) = refusal_deadline();
        let mut read = pin!(reader.read(&deadline));
        assert!(poll_once(read.as_mut()).await.is_none());
        writer.write(b"refused", None, &never).await.unwrap();
        assert_refused(
            read.await
                .err()
                .expect("the pooled read received a datagram, not the refusal"),
        );
    }
    writer.close().await.unwrap();
    reader.close().await.unwrap();
    release_refusing_port(scheduler, holder).await;
}

/// After a write shutdown, each write form fails with `BrokenPipe` at once, sending nothing.
pub async fn writes_after_a_write_shutdown_fail_with_broken_pipe<S>(
    scheduler: &S,
    sender: &S::Socket,
    receiver: &S::Socket,
) where
    S: SocketPacketWriting + SocketLocalAddress + SocketConnect + SocketShutdown,
    S::Socket: 'static,
{
    let never = Cancellation::never();
    let address = scheduler.socket_local_address(receiver).unwrap();
    scheduler
        .socket_connect(sender, address, &never)
        .await
        .unwrap();
    scheduler
        .socket_shutdown(sender, Shutdown::Write)
        .await
        .unwrap();
    let mut writer = scheduler.socket_packet_writer(sender).unwrap();
    let broken = |result: OperationResult<usize>| {
        assert_eq!(
            result.err().map(|error| error.kind()),
            Some(io::ErrorKind::BrokenPipe)
        );
    };
    broken(writer.write(b"after", None, &never).await);
    broken(
        writer
            .write_vectored(&[IoSlice::new(b"after")], None, &never)
            .await,
    );
    let (result, _) = writer.write_owned(b"after".to_vec(), None, &never).await;
    broken(result);
    writer.close().await.unwrap();
}

/// Generate individually reported packet-handle cases. The runner supplies a fresh isolated bound datagram pair, drives I/O, enforces a deadline, and cleans up both sockets.
#[macro_export]
macro_rules! socket_packet_io_tests {
    (run: $run:path $(,)?) => {
        $crate::__conformance_test_cases! { $run;
            borrowed => |scheduler, sender, receiver| {
                $crate::socket_packet_io::borrowed(scheduler, sender, receiver).await;
            },
            owned => |scheduler, sender, receiver| {
                $crate::socket_packet_io::owned(scheduler, sender, receiver).await;
            },
            cancellation => |scheduler, sender, receiver| {
                $crate::socket_packet_io::cancellation(scheduler, sender, receiver).await;
            },
            reads_into_buffers_report_closed_after_a_read_shutdown => |scheduler, sender, receiver| {
                $crate::socket_packet_io::reads_into_buffers_report_closed_after_a_read_shutdown(scheduler, sender, receiver).await;
            },
            message_reads_return_none_after_a_read_shutdown => |scheduler, sender, receiver| {
                $crate::socket_packet_io::message_reads_return_none_after_a_read_shutdown(scheduler, sender, receiver).await;
            },
            a_pending_read_into_reports_closed_at_a_read_shutdown => |scheduler, sender, receiver| {
                $crate::socket_packet_io::a_pending_read_into_reports_closed_at_a_read_shutdown(scheduler, sender, receiver).await;
            },
            a_pending_owned_read_reports_closed_at_a_read_shutdown => |scheduler, sender, receiver| {
                $crate::socket_packet_io::a_pending_owned_read_reports_closed_at_a_read_shutdown(scheduler, sender, receiver).await;
            },
            a_pending_message_read_returns_none_at_a_read_shutdown => |scheduler, sender, receiver| {
                $crate::socket_packet_io::a_pending_message_read_returns_none_at_a_read_shutdown(scheduler, sender, receiver).await;
            },
            empty_datagrams_are_not_closed => |scheduler, sender, receiver| {
                $crate::socket_packet_io::empty_datagrams_are_not_closed(scheduler, sender, receiver).await;
            },
            a_pending_read_fails_with_a_closed_peer_port_s_refusal => |scheduler, sender, receiver| {
                $crate::socket_packet_io::a_pending_read_fails_with_a_closed_peer_port_s_refusal(scheduler, sender, receiver).await;
            },
            a_pending_pooled_read_fails_with_a_closed_peer_port_s_refusal => |scheduler, sender, receiver| {
                $crate::socket_packet_io::a_pending_pooled_read_fails_with_a_closed_peer_port_s_refusal(scheduler, sender, receiver).await;
            },
            writes_after_a_write_shutdown_fail_with_broken_pipe => |scheduler, sender, receiver| {
                $crate::socket_packet_io::writes_after_a_write_shutdown_fail_with_broken_pipe(scheduler, sender, receiver).await;
            },
        }
    };
}
