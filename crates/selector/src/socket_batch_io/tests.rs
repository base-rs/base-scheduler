// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::*;
use socket2::{Domain, Protocol, SockAddr, Type};
use std::io::IoSliceMut;

fn udp(domain: Domain) -> Socket {
    let socket = Socket::new(domain, Type::DGRAM, Some(Protocol::UDP)).unwrap();
    let local: SocketAddr = if domain == Domain::IPV4 {
        "127.0.0.1:0".parse().unwrap()
    } else {
        "[::1]:0".parse().unwrap()
    };
    socket.bind(&SockAddr::from(local)).unwrap();
    socket
}

fn address(socket: &Socket) -> SocketAddr {
    socket.local_addr().unwrap().as_socket().unwrap()
}

// Block until a datagram is queued: loopback delivery can trail the send.
fn wait(socket: &Socket) {
    #[cfg(unix)]
    {
        let mut descriptor = libc::pollfd {
            fd: std::os::fd::AsRawFd::as_raw_fd(socket),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: One initialized pollfd, retained through the call.
        assert_eq!(unsafe { libc::poll(&mut descriptor, 1, 5000) }, 1);
    }
    // A blocking peek with room for any datagram, which Windows would otherwise report as truncated.
    #[cfg(windows)]
    {
        let mut storage = vec![std::mem::MaybeUninit::<u8>::uninit(); 65_536];
        socket
            .set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .unwrap();
        socket.set_nonblocking(false).unwrap();
        socket.peek(&mut storage).unwrap();
        socket.set_nonblocking(true).unwrap();
    }
}

// Receive `count` datagrams of up to 2,048 bytes, one per call.
fn drain(socket: &Socket, count: usize) -> Vec<Vec<u8>> {
    let mut receiver = BatchReceiver::new(1);
    let mut storage = [0; 2048];
    let mut results = [ReceivedPacketBatch::default()];
    (0..count)
        .map(|_| {
            wait(socket);
            let filled = receiver
                .receive(socket, &mut [IoSliceMut::new(&mut storage)], &mut results)
                .unwrap();
            assert_eq!(filled, 1);
            storage[..results[0].bytes].to_vec()
        })
        .collect()
}

/// The batches' messages, which `split` visits.
fn messages<'a>(
    batches: &[PacketBatch<'a>],
    limits: PacketBatchLimits,
) -> std::vec::IntoIter<Message<'a>> {
    let mut messages = Vec::new();
    split(batches, limits, |message| {
        messages.push(message);
        true
    });
    messages.into_iter()
}

fn limits(segments: usize) -> PacketBatchLimits {
    PacketBatchLimits::new(segments, MESSAGE_BYTES)
}

#[test]
fn capacities_are_nonzero_and_bounded() {
    assert_eq!(capacity(0).unwrap_err().kind(), io::ErrorKind::InvalidInput);
    assert_eq!(capacity(1).unwrap(), 1);
    assert_eq!(capacity(1 << 20).unwrap(), CAPACITY_LIMIT);
    let payload = [0; 4];
    assert!(validate(&[PacketBatch::new(&payload, 1, None)]).is_ok());
    assert_eq!(
        validate(&[
            PacketBatch::new(&payload, 1, None),
            PacketBatch::new(&payload, 0, None)
        ])
        .unwrap_err()
        .kind(),
        io::ErrorKind::InvalidInput
    );
}

// Messages respect both limits, keep a short last segment in the last message, and carry the segment size only when they hold several datagrams.
#[test]
fn messages_fit_the_limits() {
    let payload = vec![7; 100 * 1200 + 1];
    let destination: Option<SocketAddr> = Some("127.0.0.1:9".parse().unwrap());
    let batch = [PacketBatch::new(&payload, 1200, destination)];
    let segmented: Vec<_> = messages(&batch, limits(64))
        .map(|message| {
            (
                message.payload.len(),
                message.datagrams,
                message.segment_size,
            )
        })
        .collect();
    assert_eq!(
        segmented,
        [(54 * 1200, 54, Some(1200)), (46 * 1200 + 1, 47, Some(1200))]
    );
    assert!(messages(&batch, limits(64)).all(|message| message.address == destination));
    let small = vec![1; 200];
    let by_segments: Vec<_> = messages(&[PacketBatch::new(&small, 2, None)], limits(64))
        .map(|message| message.datagrams)
        .collect();
    assert_eq!(by_segments, [64, 36]);
    // Without segmentation, and for segments too large to pair, every datagram is a message.
    assert_eq!(
        messages(&[PacketBatch::new(&small, 50, None)], limits(1)).count(),
        4
    );
    let large = vec![2; 80_000];
    let unpaired: Vec<_> = messages(&[PacketBatch::new(&large, 40_000, None)], limits(64))
        .map(|message| (message.payload.len(), message.segment_size))
        .collect();
    assert_eq!(unpaired, [(40_000, None), (40_000, None)]);
    // An empty payload is one empty datagram.
    let empty: Vec<_> = messages(&[PacketBatch::datagram(&[], None)], limits(64))
        .map(|message| (message.payload.len(), message.datagrams))
        .collect();
    assert_eq!(empty, [(0, 1)]);
}

// A second datagram too large to send ends the call with the first, and the next call, starting there, reports the error.
#[test]
fn a_later_failure_returns_the_prefix() {
    let receiver = udp(Domain::IPV4);
    let sender = udp(Domain::IPV4);
    let destination = Some(address(&receiver));
    let mut writer = BatchSender::new(&sender, 4);
    let oversized = vec![0; 70_000];
    let batches = [
        PacketBatch::datagram(b"first", destination),
        PacketBatch::datagram(&oversized, destination),
    ];
    assert_eq!(writer.send(&sender, &batches).unwrap(), 1);
    assert!(writer.send(&sender, &batches[1..]).is_err());
    assert_eq!(drain(&receiver, 1), [b"first".to_vec()]);
}

// A read stops at the first receive that would block once one has arrived, and an empty socket would block.
#[test]
fn receives_stop_when_one_would_block() {
    let receiver = udp(Domain::IPV6);
    let sender = udp(Domain::IPV6);
    let mut reader = BatchReceiver::new(4);
    let mut storage = [[0; 64]; 2];
    let mut results = [ReceivedPacketBatch::default(); 2];
    let [first, second] = &mut storage;
    let error = reader
        .receive(
            &receiver,
            &mut [IoSliceMut::new(first), IoSliceMut::new(second)],
            &mut results,
        )
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
    sender
        .send_to(b"one", &receiver.local_addr().unwrap())
        .unwrap();
    wait(&receiver);
    let [first, second] = &mut storage;
    let filled = reader
        .receive(
            &receiver,
            &mut [IoSliceMut::new(first), IoSliceMut::new(second)],
            &mut results,
        )
        .unwrap();
    assert_eq!(filled, 1);
    assert_eq!(&storage[0][..results[0].bytes], b"one");
    assert_eq!(results[0].address, Some(address(&sender)));
    assert_eq!(results[0].segment_size, None);
}

// Other platforms keep an error met after a receive for the next call, which reports it before receiving again.
#[cfg(not(any(target_os = "linux", target_os = "android")))]
#[test]
fn a_later_receive_error_is_kept_for_the_next_call() {
    let receiver = udp(Domain::IPV4);
    let sender = udp(Domain::IPV4);
    for datagram in [b"a", b"b"] {
        sender
            .send_to(datagram, &receiver.local_addr().unwrap())
            .unwrap();
    }
    wait(&receiver);
    let mut reader = BatchReceiver::new(4);
    let mut storage = [[0; 8]; 2];
    let mut results = [ReceivedPacketBatch::default(); 2];
    RECEIVE_FAULT.set(Some((1, io::ErrorKind::ConnectionRefused)));
    let [first, second] = &mut storage;
    let filled = reader
        .receive(
            &receiver,
            &mut [IoSliceMut::new(first), IoSliceMut::new(second)],
            &mut results,
        )
        .unwrap();
    assert_eq!(filled, 1);
    assert_eq!(&storage[0][..1], b"a");
    let [first, second] = &mut storage;
    let error = reader
        .receive(
            &receiver,
            &mut [IoSliceMut::new(first), IoSliceMut::new(second)],
            &mut results,
        )
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
    assert_eq!(drain(&receiver, 1), [b"b".to_vec()]);
}

// Windows makes the socket nonblocking once per call, before any I/O, and a failure to do so is the call's error; a kept receive error is still returned before it.
#[cfg(windows)]
#[test]
fn a_nonblocking_setup_failure_fails_the_call_before_io() {
    use crate::socket_io::NONBLOCKING_ERROR;
    let receiver = udp(Domain::IPV4);
    let sender = udp(Domain::IPV4);
    let destination = Some(address(&receiver));
    let mut writer = BatchSender::new(&sender, 4);
    NONBLOCKING_ERROR.with(|slot| slot.set(Some(io::ErrorKind::PermissionDenied)));
    let error = writer
        .send(&sender, &[PacketBatch::datagram(b"lost", destination)])
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    assert_eq!(
        writer
            .send(&sender, &[PacketBatch::datagram(b"sent", destination)])
            .unwrap(),
        1
    );
    let mut reader = BatchReceiver::new(4);
    let mut storage = [0; 8];
    let mut results = [ReceivedPacketBatch::default()];
    wait(&receiver);
    NONBLOCKING_ERROR.with(|slot| slot.set(Some(io::ErrorKind::PermissionDenied)));
    let error = reader
        .receive(
            &receiver,
            &mut [IoSliceMut::new(&mut storage)],
            &mut results,
        )
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    reader.pending = Some(io::ErrorKind::ConnectionReset.into());
    NONBLOCKING_ERROR.with(|slot| slot.set(Some(io::ErrorKind::PermissionDenied)));
    let error = reader
        .receive(
            &receiver,
            &mut [IoSliceMut::new(&mut storage)],
            &mut results,
        )
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
    // The kept error was returned before the setup, whose failure is still armed for the next call.
    let error = reader
        .receive(
            &receiver,
            &mut [IoSliceMut::new(&mut storage)],
            &mut results,
        )
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    assert_eq!(drain(&receiver, 1), [b"sent".to_vec()]);
}

#[cfg(any(target_os = "linux", target_os = "android"))]
mod linux {
    use super::*;

    // An address round-trips through the system's form, and a family other than IP, or a length shorter than its form, reads as none.
    #[test]
    fn addresses_round_trip_and_reject_other_families() {
        let mut address = Address::new();
        assert_eq!(address.get(size_of::<Address>() as _), None);
        let v4: SocketAddr = "192.0.2.1:7".parse().unwrap();
        let length = address.set(v4);
        assert_eq!(address.get(length), Some(v4));
        assert_eq!(address.get(length - 1), None);
        let v6 = SocketAddr::V6(std::net::SocketAddrV6::new(
            "2001:db8::1".parse().unwrap(),
            7,
            5,
            3,
        ));
        let length = address.set(v6);
        assert_eq!(address.get(length), Some(v6));
        assert_eq!(address.get(length - 1), None);
        // `set` writes socket2's encoding and `get` decodes it, so a byte-order mistake made in both cannot cancel out.
        for expected in [v4, v6] {
            let length = address.set(expected);
            let reference = SockAddr::from(expected);
            assert_eq!(length, reference.len());
            // SAFETY: `set` initialized the first `length` bytes of `address`, and `reference` holds `length` initialized bytes.
            let (written, encoded) = unsafe {
                (
                    std::slice::from_raw_parts((&raw const address).cast::<u8>(), length as usize),
                    std::slice::from_raw_parts(reference.as_ptr().cast::<u8>(), length as usize),
                )
            };
            assert_eq!(written, encoded, "{expected} encoded differently");
            let mut decoded = Address::new();
            // SAFETY: `length` fits both, and the source and destination are distinct.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    encoded.as_ptr(),
                    (&raw mut decoded).cast::<u8>(),
                    length as usize,
                )
            };
            assert_eq!(decoded.get(length), Some(expected));
        }
    }

    fn fault(fault: Fault) {
        FAULT.with(|slot| slot.set(Some(fault)));
    }

    fn run(segment_size: usize, count: usize) -> Vec<u8> {
        (0..segment_size * count)
            .map(|index| (index / segment_size) as u8)
            .collect()
    }

    // `EIO` from a segmented first message turns segmentation off for good, and the same call resends one datagram per message.
    #[test]
    fn eio_turns_segmentation_off() {
        let receiver = udp(Domain::IPV4);
        let sender = udp(Domain::IPV4);
        let mut writer = BatchSender::new(&sender, 8);
        assert_eq!(writer.limits().segments, SEGMENTS);
        let payload = run(100, 4);
        let batch = [PacketBatch::new(&payload, 100, Some(address(&receiver)))];
        fault(Fault::Error(libc::EIO));
        assert_eq!(writer.send(&sender, &batch).unwrap(), 4);
        assert_eq!(writer.limits().segments, 1);
        assert_eq!(drain(&receiver, 4).concat(), payload);
        // A later `EIO` is returned, since no message is segmented any more.
        fault(Fault::Error(libc::EIO));
        assert_eq!(
            writer.send(&sender, &batch).unwrap_err().raw_os_error(),
            Some(libc::EIO)
        );
    }

    // `EINVAL` turns segmentation off only before a segmented send has succeeded.
    #[test]
    fn einval_turns_segmentation_off_only_before_a_segmented_send() {
        let receiver = udp(Domain::IPV4);
        let sender = udp(Domain::IPV4);
        let payload = run(100, 3);
        let batch = [PacketBatch::new(&payload, 100, Some(address(&receiver)))];
        let mut fresh = BatchSender::new(&sender, 8);
        fault(Fault::Error(libc::EINVAL));
        assert_eq!(fresh.send(&sender, &batch).unwrap(), 3);
        assert_eq!(fresh.limits().segments, 1);
        let mut proven = BatchSender::new(&sender, 8);
        assert_eq!(proven.send(&sender, &batch).unwrap(), 3);
        fault(Fault::Error(libc::EINVAL));
        assert_eq!(
            proven.send(&sender, &batch).unwrap_err().raw_os_error(),
            Some(libc::EINVAL)
        );
        assert_eq!(proven.limits().segments, SEGMENTS);
        assert_eq!(
            drain(&receiver, 6).concat(),
            [payload.clone(), payload].concat()
        );
    }

    // Other errors, and any error of an unsegmented first message, are returned without changing the limits.
    #[test]
    fn other_failures_are_returned() {
        let receiver = udp(Domain::IPV4);
        let sender = udp(Domain::IPV4);
        let destination = Some(address(&receiver));
        let mut writer = BatchSender::new(&sender, 8);
        let payload = run(100, 3);
        fault(Fault::Error(libc::ENOBUFS));
        assert_eq!(
            writer
                .send(&sender, &[PacketBatch::new(&payload, 100, destination)])
                .unwrap_err()
                .raw_os_error(),
            Some(libc::ENOBUFS)
        );
        fault(Fault::Error(libc::EIO));
        assert_eq!(
            writer
                .send(&sender, &[PacketBatch::datagram(b"single", destination)])
                .unwrap_err()
                .raw_os_error(),
            Some(libc::EIO)
        );
        assert_eq!(writer.limits().segments, SEGMENTS);
    }

    // A partial `sendmmsg` returns the datagrams of the messages it sent.
    #[test]
    fn partial_sends_return_the_prefix() {
        let receiver = udp(Domain::IPV6);
        let sender = udp(Domain::IPV6);
        let destination = Some(address(&receiver));
        let mut writer = BatchSender::new(&sender, 8);
        let payload = run(100, 4);
        let batches = [
            PacketBatch::new(&payload, 100, destination),
            PacketBatch::datagram(b"last", destination),
        ];
        fault(Fault::Limit(1));
        assert_eq!(writer.send(&sender, &batches).unwrap(), 4);
        assert_eq!(writer.send(&sender, &batches[1..]).unwrap(), 1);
        assert_eq!(
            drain(&receiver, 5).concat(),
            [payload, b"last".to_vec()].concat()
        );
    }

    // A socket that does not take `UDP_SEGMENT`, such as a Unix datagram socket, sends one datagram per message, to its connected peer.
    #[test]
    fn sockets_without_segmentation_send_datagrams() {
        let (sender, receiver) = Socket::pair(Domain::UNIX, Type::DGRAM, None).unwrap();
        let mut writer = BatchSender::new(&sender, 8);
        assert_eq!(writer.limits().segments, 1);
        let payload = run(10, 3);
        assert_eq!(
            writer
                .send(&sender, &[PacketBatch::new(&payload, 10, None)])
                .unwrap(),
            3
        );
        receiver.set_nonblocking(true).unwrap();
        let mut reader = BatchReceiver::new(8);
        let mut storage = [[0; 16]; 3];
        let mut results = [ReceivedPacketBatch::default(); 3];
        let [a, b, c] = &mut storage;
        let filled = reader
            .receive(
                &receiver,
                &mut [IoSliceMut::new(a), IoSliceMut::new(b), IoSliceMut::new(c)],
                &mut results,
            )
            .unwrap();
        assert_eq!(filled, 3);
        assert_eq!(storage.map(|slot| slot[..10].to_vec()).concat(), payload);
        // An unnamed peer has no IP address.
        assert!(
            results
                .iter()
                .all(|result| result.address.is_none() && result.bytes == 10)
        );
    }

    // The receive shim fails a `recvmmsg` or passes it fewer messages.
    #[test]
    fn receives_fail_or_stop_short() {
        let receiver = udp(Domain::IPV4);
        let sender = udp(Domain::IPV4);
        for datagram in [b"a", b"b"] {
            sender
                .send_to(datagram, &receiver.local_addr().unwrap())
                .unwrap();
        }
        wait(&receiver);
        let mut reader = BatchReceiver::new(4);
        let mut storage = [[0; 8]; 2];
        let mut results = [ReceivedPacketBatch::default(); 2];
        fault(Fault::Error(libc::ENOMEM));
        let [first, second] = &mut storage;
        assert_eq!(
            reader
                .receive(
                    &receiver,
                    &mut [IoSliceMut::new(first), IoSliceMut::new(second)],
                    &mut results,
                )
                .unwrap_err()
                .raw_os_error(),
            Some(libc::ENOMEM)
        );
        fault(Fault::Limit(1));
        let [first, second] = &mut storage;
        assert_eq!(
            reader
                .receive(
                    &receiver,
                    &mut [IoSliceMut::new(first), IoSliceMut::new(second)],
                    &mut results,
                )
                .unwrap(),
            1
        );
        assert_eq!(&storage[0][..1], b"a");
        assert_eq!(drain(&receiver, 1), [b"b".to_vec()]);
    }
}

// The readiness batch handles return a failed socket-type query from construction.
#[test]
fn construction_returns_socket_type_failures() {
    use base_scheduler::{
        Cancellation, SocketClose, SocketDomain, SocketOpen, SocketPacketBatchReading,
        SocketPacketBatchWriting, SocketProtocol, SocketType,
    };
    let scheduler =
        crate::ReadinessSelector::with_options(crate::SelectorOptions::default()).unwrap();
    futures_lite::future::block_on(async {
        let never = Cancellation::never();
        let socket = scheduler
            .socket_open(
                SocketDomain::Ipv4,
                SocketType::Datagram,
                Some(SocketProtocol::Udp),
                &never,
            )
            .await
            .unwrap();
        for reader in [false, true] {
            crate::socket_io::SOCKET_TYPE_ERROR
                .with(|slot| slot.set(Some(io::ErrorKind::NotFound)));
            let result = if reader {
                scheduler.socket_packet_batch_reader(&socket, 1).map(drop)
            } else {
                scheduler.socket_packet_batch_writer(&socket, 1).map(drop)
            };
            assert_eq!(result.unwrap_err().kind(), io::ErrorKind::NotFound);
        }
        scheduler.socket_close(socket).await.unwrap();
        scheduler.shutdown().await;
    });
}

// Transfers through handles of a closed scheduler fail with `BrokenPipe` before any system call.
#[test]
fn transfers_fail_once_the_scheduler_closes() {
    use base_scheduler::{
        Cancellation, OperationError, PacketBatch, SocketDomain, SocketOpen,
        SocketPacketBatchReader, SocketPacketBatchReading, SocketPacketBatchWriter,
        SocketPacketBatchWriting, SocketProtocol, SocketType,
    };
    let scheduler =
        crate::ReadinessSelector::with_options(crate::SelectorOptions::default()).unwrap();
    futures_lite::future::block_on(async {
        let never = Cancellation::never();
        let socket = scheduler
            .socket_open(
                SocketDomain::Ipv4,
                SocketType::Datagram,
                Some(SocketProtocol::Udp),
                &never,
            )
            .await
            .unwrap();
        let mut writer = scheduler.socket_packet_batch_writer(&socket, 1).unwrap();
        let mut reader = scheduler.socket_packet_batch_reader(&socket, 1).unwrap();
        scheduler.close();
        let destination = Some("127.0.0.1:9".parse().unwrap());
        let closed = |result: Result<usize, OperationError>| match result {
            Err(OperationError::Io(error)) => assert_eq!(error.kind(), io::ErrorKind::BrokenPipe),
            other => panic!("{other:?}"),
        };
        closed(
            writer
                .write_batches(&[PacketBatch::datagram(b"closed", destination)], &never)
                .await,
        );
        let mut slot = [0; 8];
        let mut results = [ReceivedPacketBatch::default()];
        closed(
            reader
                .read_batches(&mut [IoSliceMut::new(&mut slot)], &mut results, &never)
                .await,
        );
        drop((writer, reader, socket));
        scheduler.shutdown().await;
    });
}
