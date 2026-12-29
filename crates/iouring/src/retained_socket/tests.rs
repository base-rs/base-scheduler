// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::*;
use crate::{IoUringSelector, test_buffers::LargeMapping};
use base_scheduler::{Cancellation, SocketClose, SocketDomain, SocketOpen, SocketType};
use futures_lite::future::block_on;
use socket2::Socket;
use std::{
    io::{Read, Write},
    os::unix::net::{UnixDatagram, UnixStream},
};

fn registered(socket: impl Into<Socket>) -> RegisteredSocket {
    Arc::new(base_scheduler_selector::RegisteredSocket::new(socket.into()).unwrap())
}

#[test]
fn scalar_stream_reads_preserve_peek_empty_ranges_and_would_block() {
    let (socket, mut peer) = UnixStream::pair().unwrap();
    let socket = registered(socket);
    let mut bytes = [0; 16];
    assert_eq!(
        recv(&socket, &mut bytes, SocketReceiveFlags::default())
            .unwrap_err()
            .kind(),
        io::ErrorKind::WouldBlock
    );
    peer.write_all(b"hello").unwrap();
    assert_eq!(
        recv(&socket, &mut [], SocketReceiveFlags::default()).unwrap(),
        0
    );
    assert_eq!(
        recv(&socket, &mut bytes[..2], SocketReceiveFlags { peek: true }).unwrap(),
        2
    );
    assert_eq!(&bytes[..2], b"he");
    assert_eq!(
        recv(&socket, &mut bytes, SocketReceiveFlags::default()).unwrap(),
        5
    );
    assert_eq!(&bytes[..5], b"hello");
    drop(peer);
    assert_eq!(
        recv(&socket, &mut bytes, SocketReceiveFlags::default()).unwrap(),
        0
    );
}

#[test]
fn scalar_stream_writes_preserve_empty_ranges_and_report_broken_peers() {
    let (socket, mut peer) = UnixStream::pair().unwrap();
    let socket = registered(socket);
    assert_eq!(send(&socket, &[], SocketSendFlags::default()).unwrap(), 0);
    assert_eq!(
        send(&socket, b"hello", SocketSendFlags::default()).unwrap(),
        5
    );
    let mut bytes = [0; 5];
    peer.read_exact(&mut bytes).unwrap();
    assert_eq!(&bytes, b"hello");
    drop(peer);
    assert_eq!(
        send(&socket, b"hello", SocketSendFlags::default())
            .unwrap_err()
            .kind(),
        io::ErrorKind::BrokenPipe
    );
}

#[test]
fn scalar_datagrams_transfer_and_consume_empty_messages() {
    let (sender, receiver) = UnixDatagram::pair().unwrap();
    let sender = registered(sender);
    let receiver = registered(receiver);
    let mut bytes = [0; 16];
    assert_eq!(send(&sender, &[], SocketSendFlags::default()).unwrap(), 0);
    assert_eq!(
        recv(&receiver, &mut bytes, SocketReceiveFlags::default()).unwrap(),
        0
    );
    assert_eq!(
        recv(&receiver, &mut bytes, SocketReceiveFlags::default())
            .unwrap_err()
            .kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(
        send(&sender, b"hello", SocketSendFlags { dont_route: true }).unwrap(),
        5
    );
    assert_eq!(
        recv(&receiver, &mut [], SocketReceiveFlags::default()).unwrap(),
        0
    );
    assert_eq!(
        recv(&receiver, &mut bytes, SocketReceiveFlags::default())
            .unwrap_err()
            .kind(),
        io::ErrorKind::WouldBlock
    );
}

#[test]
fn oversized_native_messages_are_rejected_before_accessing_payload_pages() {
    let (selector, _driver) = IoUringSelector::new(Default::default()).unwrap();
    let socket = block_on(selector.socket_open(
        SocketDomain::Ipv4,
        SocketType::Datagram,
        None,
        &Cancellation::never(),
    ))
    .unwrap();
    let retained = socket.retain_socket();
    let mut mapping = LargeMapping::new();
    assert_eq!(
        recvmsg(
            &retained,
            &mut [IoSliceMut::new(mapping.bytes_mut())],
            SocketReceiveFlags::default(),
            Receive::Packet,
        )
        .unwrap_err()
        .kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(
        sendmsg(
            &retained,
            &[IoSlice::new(mapping.bytes())],
            None,
            SocketSendFlags::default(),
        )
        .unwrap_err()
        .kind(),
        io::ErrorKind::InvalidInput
    );
    drop(mapping);
    drop(retained);
    block_on(selector.socket_close(socket)).unwrap();
}

#[test]
fn a_datagram_queued_before_the_probe_finds_the_shutdown_is_received() {
    let peer = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let receiver = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    receiver.connect(peer.local_addr().unwrap()).unwrap();
    peer.send_to(b"late", receiver.local_addr().unwrap())
        .unwrap();
    let socket = registered(receiver);
    socket.get_ref().shutdown(std::net::Shutdown::Read).unwrap();
    let mut bytes = [0; 8];
    let mut probe = ShutdownProbe::woken();
    // A `WouldBlock` from before the datagram arrived finds the shutdown, and stands.
    let error = probe
        .check(&socket, Err(io::ErrorKind::WouldBlock.into()), closed)
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
    let result = probe
        .check(
            &socket,
            recvmsg(
                &socket,
                &mut [IoSliceMut::new(&mut bytes)],
                SocketReceiveFlags::default(),
                Receive::Packet,
            ),
            closed,
        )
        .unwrap();
    assert_eq!((result.bytes, result.closed), (4, false));
    assert_eq!(&bytes[..4], b"late");
}

#[test]
fn a_would_block_after_the_probe_finds_the_shutdown_is_closed() {
    let peer = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let receiver = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    receiver.connect(peer.local_addr().unwrap()).unwrap();
    let socket = registered(receiver);
    socket.get_ref().shutdown(std::net::Shutdown::Read).unwrap();
    let mut probe = ShutdownProbe::woken();
    let _ = probe.check(&socket, Err(io::ErrorKind::WouldBlock.into()), closed);
    assert!(
        probe
            .check(&socket, Err(io::ErrorKind::WouldBlock.into()), closed)
            .unwrap()
            .closed
    );
}

#[test]
fn an_error_other_than_would_block_passes_through_the_probe() {
    let receiver = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let socket = registered(receiver);
    let mut probe = ShutdownProbe::woken();
    let error = probe
        .check(
            &socket,
            Err(io::ErrorKind::ConnectionRefused.into()),
            closed,
        )
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
}
