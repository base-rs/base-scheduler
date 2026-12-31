// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::super::tests::{drain, drive, pair, set_option};
use super::*;
use crate::SocketMessage;
use futures_lite::future::{block_on, poll_once};
use std::cell::{Cell, RefCell};
use std::sync::atomic::AtomicUsize;

/// How this thread's ring receives complete, so that a test covers a kernel's behaviour after a read shutdown whatever kernel runs it.
#[derive(Clone, Copy, PartialEq)]
enum RingReceive {
    /// As the running kernel completes them.
    Kernel,
    /// With `EAGAIN` while nothing is queued, as Linux 7.0 completes one on a nonblocking socket.
    WouldBlock,
    /// Empty and from no sender while nothing is queued, as Linux 7.3 completes one after a read shutdown.
    Empty,
}

/// A hook and the empty ring receive, counting from one, at which it runs.
type AfterEmpty = Option<(usize, Box<dyn FnOnce()>)>;

thread_local! {
    static RING_RECEIVE: Cell<RingReceive> = const { Cell::new(RingReceive::Kernel) };
    /// Runs at the given ring receive, counting from one, of those that complete with nothing queued.
    static AFTER_EMPTY_RING_RECEIVE: RefCell<AfterEmpty> = const { RefCell::new(None) };
}

/// Ring receives on this thread complete as `mode` says until this is dropped.
struct RingReceives;

impl RingReceives {
    fn new(mode: RingReceive) -> Self {
        RING_RECEIVE.set(mode);
        Self
    }

    fn after_empty(self, count: usize, hook: impl FnOnce() + 'static) -> Self {
        AFTER_EMPTY_RING_RECEIVE.with(|after| *after.borrow_mut() = Some((count, Box::new(hook))));
        self
    }
}

impl Drop for RingReceives {
    fn drop(&mut self) {
        RING_RECEIVE.set(RingReceive::Kernel);
        AFTER_EMPTY_RING_RECEIVE.with(|after| after.borrow_mut().take());
    }
}

/// A ring receive's flags: one that stands in for a kernel never waits, so that it finds the socket as it is at submission.
pub(super) fn ring_receive_flags(flags: libc::c_int) -> libc::c_int {
    match RING_RECEIVE.get() {
        RingReceive::Kernel => flags,
        RingReceive::WouldBlock | RingReceive::Empty => flags | libc::MSG_DONTWAIT,
    }
}

/// A ring operation's completion as the kernel this thread stands in for gives it.
pub(super) fn ring_completion(
    operation: MessageOperation,
    result: io::Result<usize>,
    header: &mut libc::msghdr,
) -> io::Result<usize> {
    let MessageOperation::Receive(..) = operation else {
        return result;
    };
    match result {
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
            let hook = AFTER_EMPTY_RING_RECEIVE.with(|after| {
                let mut after = after.borrow_mut();
                let (count, _) = after.as_mut()?;
                *count -= 1;
                if *count == 0 { after.take() } else { None }
            });
            if let Some((_, hook)) = hook {
                hook();
            }
            match RING_RECEIVE.get() {
                RingReceive::Empty => {
                    header.msg_namelen = 0;
                    Ok(0)
                }
                RingReceive::Kernel | RingReceive::WouldBlock => Err(error),
            }
        }
        result => result,
    }
}

async fn socket(selector: &IoUringSelector) -> NativeSocket {
    let never = Cancellation::never();
    let socket = selector
        .socket_open(SocketDomain::Ipv4, SocketType::Datagram, None, &never)
        .await
        .unwrap();
    selector
        .socket_bind(&socket, "127.0.0.1:0".parse().unwrap(), &never)
        .await
        .unwrap();
    socket
}

async fn operation<B: IoBufSequenceMut>(
    selector: &IoUringSelector,
    socket: &NativeSocket,
    buffers: B,
    send: bool,
    token: &Cancellation,
) -> (OperationResult<usize>, B) {
    if send {
        let (result, message) = selector
            .socket_sendmsg(
                socket,
                SocketMessage {
                    buffers,
                    address: Some(socket.local_addr().unwrap()),
                },
                SocketSendFlags::default(),
                crate::retained_socket::Transfer::Packet,
                token,
            )
            .await;
        (result, message.buffers)
    } else {
        let (result, buffers) = selector
            .socket_recvmsg(
                socket,
                buffers,
                SocketReceiveFlags::default(),
                crate::retained_socket::Receive::Packet,
                token,
            )
            .await;
        (result.map(|result| result.bytes), buffers)
    }
}

struct Observed {
    bytes: Vec<u8>,
    drops: Arc<AtomicUsize>,
}
impl AsRef<[u8]> for Observed {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
impl AsMut<[u8]> for Observed {
    fn as_mut(&mut self) -> &mut [u8] {
        &mut self.bytes
    }
}
// SAFETY: Vec owns initialized, exclusively accessible stable storage.
unsafe impl IoBuf for Observed {}
// SAFETY: This owner has exclusive access to its initialized bytes.
unsafe impl IoBufMut for Observed {}
impl Drop for Observed {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn message_cancellation_and_abandonment_retain_payload_until_original_completion() {
    block_on(async {
        for send in [false, true] {
            for abandon in [false, true] {
                for success in [false, true] {
                    let (selector, mut driver) = pair(1);
                    let socket = socket(&selector).await;
                    let drops = Arc::new(AtomicUsize::new(0));
                    let buffers = [Observed {
                        bytes: vec![7],
                        drops: Arc::clone(&drops),
                    }];
                    let pointer = buffers[0].bytes.as_ptr();
                    let token = Cancellation::new();
                    let mut future = Box::pin(operation(&selector, &socket, buffers, send, &token));
                    assert!(poll_once(&mut future).await.is_none());
                    let Command::Submit(mut request) = driver
                        .reactor
                        .as_ref()
                        .unwrap()
                        .incoming
                        .try_recv()
                        .unwrap()
                    else {
                        panic!("expected submission")
                    };
                    assert_eq!(
                        request.entry().get_opcode() as u8,
                        if send {
                            opcode::SendMsg::CODE
                        } else {
                            opcode::RecvMsg::CODE
                        }
                    );
                    assert!(request.begin_cancellation());
                    assert!(!request.begin_cancellation());
                    token.cancel();
                    assert!(poll_once(&mut future).await.is_none());
                    assert!(
                        matches!(driver.reactor.as_ref().unwrap().incoming.try_recv().unwrap(), Command::Cancel(id) if id == request.identifier())
                    );
                    assert_eq!(drops.load(Ordering::SeqCst), 0);
                    let result = if success {
                        Ok(0)
                    } else {
                        Err(io::Error::from_raw_os_error(libc::ECANCELED))
                    };
                    if abandon {
                        drop(future);
                        assert_eq!(drops.load(Ordering::SeqCst), 0);
                        request.finish(result);
                    } else {
                        request.finish(result);
                        let (result, buffers) = future.await;
                        if success {
                            assert_eq!(result.unwrap(), 0);
                        } else {
                            assert!(matches!(result, Err(OperationError::Cancelled(_))));
                        }
                        assert_eq!(buffers[0].bytes.as_ptr(), pointer);
                        drop(buffers);
                    }
                    assert_eq!(drops.load(Ordering::SeqCst), 1);
                    selector.socket_close(socket).await.unwrap();
                    drain(&selector, &mut driver);
                }
            }
        }
    });
}

#[test]
fn queued_or_disconnected_message_requests_return_owners_and_unknown_completion_panics() {
    block_on(async {
        for send in [false, true] {
            for lose_reply in [false, true] {
                let (selector, mut driver) = pair(1);
                let socket = socket(&selector).await;
                let never = Cancellation::never();
                let mut future = Box::pin(operation(&selector, &socket, [vec![9]], send, &never));
                assert!(poll_once(&mut future).await.is_none());
                let Command::Submit(request) = driver
                    .reactor
                    .as_ref()
                    .unwrap()
                    .incoming
                    .try_recv()
                    .unwrap()
                else {
                    panic!("expected submission")
                };
                if lose_reply {
                    drop(request.take_reply());
                    assert!(request.take_reply().is_none());
                    // This harness never submitted to the kernel, so it can release the request. Production failure retains unknown in-flight storage.
                    drop(request);
                    assert!(
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| block_on(future)))
                            .is_err()
                    );
                } else {
                    drop(request);
                    let (result, buffers) = future.await;
                    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
                    assert_eq!(buffers, [vec![9]]);
                }
                selector.socket_close(socket).await.unwrap();
                drain(&selector, &mut driver);
            }
        }
    });
}

#[test]
fn message_admission_is_lazy_cancellable_and_reports_closure_or_exhaustion() {
    block_on(async {
        let (selector, mut driver) = pair(1);
        let socket = socket(&selector).await;
        let never = Cancellation::never();
        for send in [false, true] {
            let cancelled = Cancellation::new();
            cancelled.cancel();
            let buffers = [vec![42]];
            let pointer = buffers[0].as_ptr();
            let (result, buffers) = operation(&selector, &socket, buffers, send, &cancelled).await;
            assert!(matches!(result, Err(OperationError::Cancelled(_))));
            assert_eq!(buffers, [vec![42]]);
            assert_eq!(buffers[0].as_ptr(), pointer);
            drop(operation(&selector, &socket, [vec![1]], send, &never));
            assert!(
                driver
                    .reactor
                    .as_ref()
                    .unwrap()
                    .incoming
                    .try_recv()
                    .is_err()
            );
        }
        let mut first = Box::pin(operation(&selector, &socket, [vec![1]], false, &never));
        assert!(poll_once(&mut first).await.is_none());
        for send in [false, true] {
            let token = Cancellation::new();
            let mut second = Box::pin(operation(&selector, &socket, [vec![2]], send, &token));
            assert!(poll_once(&mut second).await.is_none());
            token.cancel();
            let (result, buffers) = second.await;
            assert!(matches!(result, Err(OperationError::Cancelled(_))));
            assert_eq!(buffers, [vec![2]]);
        }
        drop(first);
        drain(&selector, &mut driver);
        for send in [false, true] {
            let (result, buffers) = operation(&selector, &socket, [vec![3]], send, &never).await;
            assert_eq!(result.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
            assert_eq!(buffers, [vec![3]]);
        }
        let (selector, mut driver) = pair(1);
        let socket = self::socket(&selector).await;
        selector.controllers[0]
            .next_identifier
            .store(CANCEL_TAG - 1, Ordering::Relaxed);
        for send in [false, true] {
            assert_eq!(
                operation(&selector, &socket, [vec![4]], send, &never)
                    .await
                    .0
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::Other
            );
        }
        drain(&selector, &mut driver);
    });
}

#[test]
fn message_length_validation_rejects_overflow_without_truncating_datagrams() {
    for (count, lengths) in [
        (i32::MAX as usize + 1, vec![]),
        (1, vec![i32::MAX as usize + 1]),
        (2, vec![usize::MAX, 1]),
    ] {
        assert_eq!(
            validate_lengths(count, lengths.into_iter())
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }
    validate_lengths(1, [i32::MAX as usize].into_iter()).unwrap();
    validate_lengths(0, [].into_iter()).unwrap();
}

#[test]
fn ordinary_sequences_preserve_datagram_addresses_flags_and_payloads() {
    let (selector, mut driver) = pair(2);
    let sender = block_on(socket(&selector));
    let receiver = block_on(socket(&selector));
    let never = Cancellation::never();
    let address = receiver.local_addr().unwrap();
    let (result, message) = drive(
        &mut driver,
        selector.socket_sendmsg(
            &sender,
            SocketMessage {
                buffers: [
                    b"abc".to_vec().into_boxed_slice(),
                    b"def".to_vec().into_boxed_slice(),
                ],
                address: Some(address),
            },
            SocketSendFlags { dont_route: true },
            crate::retained_socket::Transfer::Packet,
            &never,
        ),
    );
    assert_eq!(result.unwrap(), 6);
    assert_eq!(message.address, Some(address));
    for peek in [true, false] {
        let (result, buffers) = drive(
            &mut driver,
            selector.socket_recvmsg(
                &receiver,
                [vec![0; 2].into_boxed_slice(), vec![0; 2].into_boxed_slice()],
                SocketReceiveFlags { peek },
                crate::retained_socket::Receive::Packet,
                &never,
            ),
        );
        let result = result.unwrap();
        assert_eq!(result.bytes, 4);
        assert!(result.truncated);
        assert_eq!(result.address, Some(sender.local_addr().unwrap()));
        assert_eq!(&*buffers[0], b"ab");
        assert_eq!(&*buffers[1], b"cd");
    }
    // Neither side supplies ancillary storage. Linux reports discarded packet metadata.
    let retained = retain_socket(&receiver);
    let enabled: libc::c_int = 1;
    // SAFETY: setsockopt reads a live integer synchronously; socket and registration are retained and unchanged.
    assert_eq!(
        unsafe {
            libc::setsockopt(
                retained.get_ref().as_raw_fd(),
                libc::IPPROTO_IP,
                libc::IP_PKTINFO,
                (&enabled as *const libc::c_int).cast(),
                std::mem::size_of_val(&enabled) as _,
            )
        },
        0
    );
    // The packet information alone fits the control storage of a marking and a segment size; with the TTL it cannot.
    assert_eq!(
        unsafe {
            libc::setsockopt(
                retained.get_ref().as_raw_fd(),
                libc::IPPROTO_IP,
                libc::IP_RECVTTL,
                (&enabled as *const libc::c_int).cast(),
                std::mem::size_of_val(&enabled) as _,
            )
        },
        0
    );
    drop(retained);
    drive(
        &mut driver,
        selector.socket_sendmsg(
            &sender,
            SocketMessage {
                buffers: [vec![42]],
                address: Some(address),
            },
            SocketSendFlags::default(),
            crate::retained_socket::Transfer::Packet,
            &never,
        ),
    )
    .0
    .unwrap();
    let (result, buffers) = drive(
        &mut driver,
        selector.socket_recvmsg(
            &receiver,
            [vec![0]],
            SocketReceiveFlags::default(),
            crate::retained_socket::Receive::Packet,
            &never,
        ),
    );
    assert!(result.unwrap().control_truncated);
    assert_eq!(buffers, [vec![42]]);
    block_on(selector.socket_close(sender)).unwrap();
    block_on(selector.socket_close(receiver)).unwrap();
    drain(&selector, &mut driver);
}

#[test]
fn empty_receive_consumes_one_datagram_without_replacing_the_sequence() {
    let (selector, mut driver) = pair(2);
    let socket = block_on(socket(&selector));
    let never = Cancellation::never();
    let sender = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    sender.send_to(b"", socket.local_addr().unwrap()).unwrap();
    let (result, buffers) = drive(
        &mut driver,
        selector.socket_recvmsg(
            &socket,
            Vec::<Vec<u8>>::new(),
            SocketReceiveFlags::default(),
            crate::retained_socket::Receive::Packet,
            &never,
        ),
    );
    assert_eq!(result.unwrap().bytes, 0);
    assert!(buffers.is_empty());
    sender
        .send_to(b"next", socket.local_addr().unwrap())
        .unwrap();
    let (result, buffers) = drive(
        &mut driver,
        selector.socket_recvmsg(
            &socket,
            [vec![0; 4]],
            SocketReceiveFlags::default(),
            crate::retained_socket::Receive::Packet,
            &never,
        ),
    );
    assert_eq!(result.unwrap().bytes, 4);
    assert_eq!(buffers, [b"next".to_vec()]);
    drain(&selector, &mut driver);
}

#[test]
fn an_empty_datagram_from_an_unnamed_sender_after_a_read_shutdown_is_not_closed() {
    use base_scheduler::{SocketRegistration, SocketShutdown};
    let (selector, mut driver) = pair(2);
    let never = Cancellation::never();
    let (sender, receiver) = std::os::unix::net::UnixDatagram::pair().unwrap();
    let socket = selector
        .register_socket(std::net::TcpStream::from(std::os::fd::OwnedFd::from(
            receiver,
        )))
        .unwrap();
    sender.send(b"").unwrap();
    sender.send(b"next").unwrap();
    drive(
        &mut driver,
        selector.socket_shutdown(&socket, std::net::Shutdown::Read),
    )
    .unwrap();
    let receive = |buffers| {
        selector.socket_recvmsg(
            &socket,
            buffers,
            SocketReceiveFlags::default(),
            crate::retained_socket::Receive::Packet,
            &never,
        )
    };
    let (result, _) = drive(&mut driver, receive([vec![0; 4]]));
    assert_eq!(result.unwrap(), SocketReceiveResult::default());
    let (result, buffers) = drive(&mut driver, receive([vec![0; 4]]));
    assert_eq!(result.unwrap().bytes, 4);
    assert_eq!(buffers, [b"next".to_vec()]);
    drop(socket);
    drain(&selector, &mut driver);
}

// A connected socket from `socket` whose reads are shut down, with nothing queued, and its peer.
fn shut_down(
    selector: &IoUringSelector,
    driver: &mut IoUringDriver,
) -> (NativeSocket, std::net::UdpSocket) {
    use base_scheduler::{SocketConnect, SocketShutdown};
    let never = Cancellation::never();
    let socket = block_on(socket(selector));
    let peer = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    drive(
        driver,
        selector.socket_connect(&socket, peer.local_addr().unwrap(), &never),
    )
    .unwrap();
    drive(
        driver,
        selector.socket_shutdown(&socket, std::net::Shutdown::Read),
    )
    .unwrap();
    (socket, peer)
}

/// Linux 7.3's empty completion, whatever the kernel: a datagram queued after it is received by the receive again.
#[test]
fn a_datagram_queued_after_the_kernel_receive_finds_the_shutdown_is_received() {
    let (selector, mut driver) = pair(2);
    let never = Cancellation::never();
    let (socket, peer) = shut_down(&selector, &mut driver);
    let _receives = RingReceives::new(RingReceive::Empty);
    let address = socket.local_addr().unwrap();
    // The datagram arrives after the kernel's receive found the shutdown, as one checked for before a concurrent shutdown can.
    super::super::tests::BEFORE_SYSCALL.with(|hook| {
        *hook.borrow_mut() = Some((
            "message-receive-again",
            Box::new(move || {
                peer.send_to(b"late", address).unwrap();
            }),
        ));
    });
    let (result, buffers) = drive(
        &mut driver,
        selector.socket_recvmsg(
            &socket,
            [vec![0; 4]],
            SocketReceiveFlags::default(),
            crate::retained_socket::Receive::Packet,
            &never,
        ),
    );
    let result = result.unwrap();
    assert_eq!((result.bytes, result.closed), (4, false));
    assert_eq!(buffers, [b"late".to_vec()]);
    drain(&selector, &mut driver);
}

/// Linux 7.3's empty completion, whatever the kernel: an error from the receive again is reported.
#[test]
fn an_error_receiving_again_after_the_kernel_receive_finds_the_shutdown_is_reported() {
    let (selector, mut driver) = pair(2);
    let never = Cancellation::never();
    let (socket, _peer) = shut_down(&selector, &mut driver);
    let _receives = RingReceives::new(RingReceive::Empty);
    let _failures = super::super::tests::Failures::new([(
        "message-receive-again",
        io::Error::from_raw_os_error(libc::ECONNREFUSED),
    )]);
    let (result, _) = drive(
        &mut driver,
        selector.socket_recvmsg(
            &socket,
            [vec![0; 4]],
            SocketReceiveFlags::default(),
            crate::retained_socket::Receive::Packet,
            &never,
        ),
    );
    assert_eq!(result.unwrap_err().raw_os_error(), Some(libc::ECONNREFUSED));
    drain(&selector, &mut driver);
}

fn receive_packet(
    selector: &IoUringSelector,
    driver: &mut IoUringDriver,
    socket: &NativeSocket,
) -> (io::Result<SocketReceiveResult>, [Vec<u8>; 1]) {
    let (result, buffers) = drive(
        driver,
        selector.socket_recvmsg(
            socket,
            [vec![0; 4]],
            SocketReceiveFlags::default(),
            crate::retained_socket::Receive::Packet,
            &Cancellation::never(),
        ),
    );
    (result.map_err(io::Error::from), buffers)
}

/// The running kernel's completion, whichever it is: Linux 7.0 completes the ring receive with `EAGAIN`, so the probe completes it, and Linux 7.3 completes it empty, so the request does.
#[test]
fn a_packet_receive_after_a_read_shutdown_completes_as_closed_on_the_running_kernel() {
    let (selector, mut driver) = pair(2);
    let (socket, _peer) = shut_down(&selector, &mut driver);
    let (result, buffers) = receive_packet(&selector, &mut driver, &socket);
    assert_eq!(result.unwrap(), crate::retained_socket::closed());
    assert_eq!(buffers, [vec![0; 4]]);
    drain(&selector, &mut driver);
}

/// Linux 7.3's empty completion, whatever the kernel: with nothing to receive again, the receive completes as closed.
#[test]
fn a_packet_receive_completing_empty_after_a_read_shutdown_completes_as_closed() {
    let (selector, mut driver) = pair(2);
    let (socket, _peer) = shut_down(&selector, &mut driver);
    let _receives = RingReceives::new(RingReceive::Empty);
    let (result, buffers) = receive_packet(&selector, &mut driver, &socket);
    assert_eq!(result.unwrap(), crate::retained_socket::closed());
    assert_eq!(buffers, [vec![0; 4]]);
    drain(&selector, &mut driver);
}

/// Linux 7.0's `EAGAIN` completion, whatever the kernel: the probe completes the receive as closed.
#[test]
fn a_packet_receive_completing_with_would_block_after_a_read_shutdown_completes_as_closed() {
    let (selector, mut driver) = pair(2);
    let (socket, _peer) = shut_down(&selector, &mut driver);
    let _receives = RingReceives::new(RingReceive::WouldBlock);
    let (result, buffers) = receive_packet(&selector, &mut driver, &socket);
    assert_eq!(result.unwrap(), crate::retained_socket::closed());
    assert_eq!(buffers, [vec![0; 4]]);
    drain(&selector, &mut driver);
}

/// Linux 7.0's `EAGAIN` completion, whatever the kernel: the `EAGAIN` that finds the shutdown stands, so a datagram queued as it does is received.
#[test]
fn a_datagram_queued_as_a_would_block_completion_finds_the_shutdown_is_received() {
    let (selector, mut driver) = pair(2);
    let (socket, peer) = shut_down(&selector, &mut driver);
    let address = socket.local_addr().unwrap();
    // The first `EAGAIN` is taken at its word and the second asks, so the datagram is queued at the second.
    let _receives = RingReceives::new(RingReceive::WouldBlock).after_empty(2, move || {
        peer.send_to(b"late", address).unwrap();
    });
    let (result, buffers) = receive_packet(&selector, &mut driver, &socket);
    let result = result.unwrap();
    assert_eq!((result.bytes, result.closed), (4, false));
    assert_eq!(buffers, [b"late".to_vec()]);
    drain(&selector, &mut driver);
}

/// Linux 7.0's `EAGAIN` completion, whatever the kernel: a stream receive waits for data after it.
#[test]
fn a_stream_receive_completing_with_would_block_waits_for_data() {
    use std::io::Write;
    let (selector, mut driver) = pair(2);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (mut server, _) = listener.accept().unwrap();
    let socket = selector.register_socket(client).unwrap();
    let _receives = RingReceives::new(RingReceive::WouldBlock).after_empty(1, move || {
        server.write_all(b"data").unwrap();
    });
    let (result, buffers) = drive(
        &mut driver,
        selector.socket_recvmsg(
            &socket,
            [vec![0; 4]],
            SocketReceiveFlags::default(),
            crate::retained_socket::Receive::Stream,
            &Cancellation::never(),
        ),
    );
    assert_eq!(result.unwrap().bytes, 4);
    assert_eq!(buffers, [b"data".to_vec()]);
    drain(&selector, &mut driver);
}

struct InlineBuffers {
    // Vec has stable payload storage; the iovec itself moves with this owner before submission.
    bytes: Vec<u8>,
    slices: [std::io::IoSliceMut<'static>; 1],
}
impl InlineBuffers {
    fn new(mut bytes: Vec<u8>) -> Self {
        // SAFETY: The private Vec retains this allocation until drop. All byte access uses slices; the owner never reallocates or exposes the erased lifetime.
        let slice = unsafe {
            std::mem::transmute::<std::io::IoSliceMut<'_>, std::io::IoSliceMut<'static>>(
                std::io::IoSliceMut::new(&mut bytes),
            )
        };
        Self {
            bytes,
            slices: [slice],
        }
    }
}
// SAFETY: This owner retains one unchanged initialized range and a consistent native vector. The vector is inline, so completion backends must keep the sequence immobile after borrowing it.
unsafe impl IoBufSequence for InlineBuffers {
    fn buffer_count(&self) -> usize {
        1
    }
    fn buffer(&self, index: usize) -> &[u8] {
        &self.slices[index]
    }
    fn io_slices(&self) -> Option<&[std::io::IoSlice<'_>]> {
        // SAFETY: On Linux both standard types have the iovec ABI; this shared view cannot write payload or replace vectors.
        Some(unsafe { std::slice::from_raw_parts(self.slices.as_ptr().cast(), 1) })
    }
}
// SAFETY: Only this owner accesses its single writable range; its vector and payload are retained unchanged until retirement.
unsafe impl IoBufSequenceMut for InlineBuffers {
    fn buffer_mut(&mut self, index: usize) -> &mut [u8] {
        &mut self.slices[index]
    }
    fn io_slices_mut(&mut self) -> Option<&[std::io::IoSliceMut<'_>]> {
        Some(&self.slices)
    }
}

#[test]
fn inline_prepared_vectors_survive_submission_and_are_used_without_copying() {
    let (selector, mut driver) = pair(2);
    let (sender, receiver) = block_on(base_scheduler_conformance::socket::stream_pair(
        &selector,
        SocketDomain::Ipv4,
    ));
    let never = Cancellation::never();
    let (result, message) = drive(
        &mut driver,
        selector.socket_sendmsg(
            &sender,
            SocketMessage {
                buffers: InlineBuffers::new(b"inline".to_vec()),
                address: None,
            },
            SocketSendFlags::default(),
            crate::retained_socket::Transfer::Packet,
            &never,
        ),
    );
    assert_eq!(result.unwrap(), 6);
    assert_eq!(message.buffers.bytes.len(), 6);
    assert_eq!(message.buffers.buffer(0), b"inline");
    let (result, mut buffers) = drive(
        &mut driver,
        selector.socket_recvmsg(
            &receiver,
            InlineBuffers::new(vec![0; 6]),
            SocketReceiveFlags::default(),
            crate::retained_socket::Receive::Packet,
            &never,
        ),
    );
    assert_eq!(result.unwrap().bytes, 6);
    assert_eq!(buffers.buffer_mut(0), b"inline");
    block_on(selector.socket_close(sender)).unwrap();
    block_on(selector.socket_close(receiver)).unwrap();
    drain(&selector, &mut driver);
}

#[test]
fn submitted_message_keeps_payload_alive_after_waiter_drop_until_driver_retirement() {
    let (selector, mut driver) = pair(1);
    let socket = block_on(socket(&selector));
    let drops = Arc::new(AtomicUsize::new(0));
    let never = Cancellation::never();
    let mut operation = Box::pin(selector.socket_recvmsg(
        &socket,
        IoBuffersMut::new([Observed {
            bytes: vec![0],
            drops: Arc::clone(&drops),
        }]),
        SocketReceiveFlags::default(),
        crate::retained_socket::Receive::Packet,
        &never,
    ));
    assert!(block_on(poll_once(&mut operation)).is_none());
    driver.turn(Some(Duration::ZERO)).unwrap();
    assert_eq!(driver.reactor.as_ref().unwrap().in_flight.0.len(), 1);
    drop(operation);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drain(&selector, &mut driver);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

/// A bound datagram socket whose first receive reported the ICMP refusal of a send to a port held only by a socket connected to itself, and whose error queue, under `IP_RECVERR`, still holds that error, so that every poll reports `POLLERR`.
fn refused(selector: &IoUringSelector, driver: &mut IoUringDriver) -> NativeSocket {
    let socket = block_on(socket(selector));
    set_option(&socket, libc::IPPROTO_IP, libc::IP_RECVERR, 1);
    // Connected to its own address, the holder keeps the port in use, so that no other socket can take it, but takes no other socket's datagrams, so that the system refuses them.
    let holder = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let refusing = holder.local_addr().unwrap();
    holder.connect(refusing).unwrap();
    socket2::SockRef::from(&socket)
        .send_to(b"x", &refusing.into())
        .unwrap();
    let (refused, _) = receive_packet(selector, driver, &socket);
    assert_eq!(
        refused.unwrap_err().kind(),
        io::ErrorKind::ConnectionRefused
    );
    socket
}

/// An owned receive through `reader`, as packet readers' owned reads are.
fn receive_owned<'a>(
    reader: &'a mut impl base_scheduler::SocketPacketReader,
    never: &'a Cancellation,
) -> impl Future<Output = (OperationResult<SocketReceiveResult>, [Vec<u8>; 1])> + 'a {
    reader.read_owned_vectored([vec![0; 4]], SocketReceiveFlags::default(), never)
}

/// Poll `receive` 64 times with a driver turn after each, asserting that it stays pending.
fn park<F: Future>(driver: &mut IoUringDriver, mut receive: std::pin::Pin<&mut F>) {
    for _ in 0..64 {
        assert!(block_on(poll_once(receive.as_mut())).is_none());
        driver.turn(Some(std::time::Duration::ZERO)).unwrap();
    }
}

/// With Linux 7.0's `EAGAIN` completions, a packet reader's owned receive waiting while the socket's error queue holds an ICMP error kept by `IP_RECVERR`, which keeps `POLLERR` reported, parks on the reader's monitor until a datagram arrives rather than retrying at every poll.
#[test]
fn a_packet_receive_waiting_while_the_error_queue_holds_a_message_parks_on_its_reader_s_monitor_until_a_datagram_arrives()
 {
    use base_scheduler::SocketPacketReading;
    let (selector, mut driver) = pair(2);
    let socket = refused(&selector, &mut driver);
    let mut reader = selector.socket_packet_reader(&socket).unwrap();
    // The first attempt, the one after the one-shot poll that found only `POLLERR`, and the one after the monitor's first report.
    let _receives = RingReceives::new(RingReceive::WouldBlock)
        .after_empty(4, || panic!("the receive retried while nothing changed"));
    let never = Cancellation::never();
    let mut receive = std::pin::pin!(receive_owned(&mut reader, &never));
    park(&mut driver, receive.as_mut());
    let address = selector.socket_local_address(&socket).unwrap();
    std::net::UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .send_to(b"data", address)
        .unwrap();
    let (result, buffers) = drive(&mut driver, receive);
    assert_eq!(result.unwrap().bytes, 4);
    assert_eq!(buffers, [b"data".to_vec()]);
    drain(&selector, &mut driver);
}

/// Closing a packet reader after an owned receive that waited on its monitor, then dropping it, releases the socket, which then closes.
#[test]
fn closing_a_packet_reader_after_a_receive_on_its_monitor_releases_the_socket() {
    use base_scheduler::{SocketPacketReader, SocketPacketReading};
    let (selector, mut driver) = pair(2);
    let socket = refused(&selector, &mut driver);
    let mut reader = selector.socket_packet_reader(&socket).unwrap();
    let _receives = RingReceives::new(RingReceive::WouldBlock);
    let never = Cancellation::never();
    {
        let mut receive = std::pin::pin!(receive_owned(&mut reader, &never));
        park(&mut driver, receive.as_mut());
        let address = selector.socket_local_address(&socket).unwrap();
        std::net::UdpSocket::bind("127.0.0.1:0")
            .unwrap()
            .send_to(b"data", address)
            .unwrap();
        assert_eq!(drive(&mut driver, receive).0.unwrap().bytes, 4);
    }
    drive(&mut driver, reader.close()).unwrap();
    drop(reader);
    block_on(selector.socket_close(socket)).unwrap();
    drain(&selector, &mut driver);
}

/// A `refused` socket connected to a live peer, as a connected datagram socket that once sent to a closed port is.
fn refused_and_connected(
    selector: &IoUringSelector,
    driver: &mut IoUringDriver,
) -> (NativeSocket, std::net::UdpSocket) {
    use base_scheduler::SocketConnect;
    let socket = refused(selector, driver);
    let peer = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    drive(
        driver,
        selector.socket_connect(&socket, peer.local_addr().unwrap(), &Cancellation::never()),
    )
    .unwrap();
    (socket, peer)
}

/// With Linux 7.0's `EAGAIN` completions, a packet reader's owned receive pending on the reader's monitor completes as closed at a read shutdown, which the monitor reports once.
#[test]
fn a_packet_receive_pending_on_its_reader_s_monitor_completes_as_closed_at_a_read_shutdown() {
    use base_scheduler::{SocketPacketReading, SocketShutdown};
    let (selector, mut driver) = pair(2);
    let (socket, _peer) = refused_and_connected(&selector, &mut driver);
    let mut reader = selector.socket_packet_reader(&socket).unwrap();
    let _receives = RingReceives::new(RingReceive::WouldBlock);
    let never = Cancellation::never();
    let mut receive = std::pin::pin!(receive_owned(&mut reader, &never));
    park(&mut driver, receive.as_mut());
    drive(
        &mut driver,
        selector.socket_shutdown(&socket, std::net::Shutdown::Read),
    )
    .unwrap();
    let (result, _) = drive(&mut driver, receive);
    assert_eq!(result.unwrap(), crate::retained_socket::closed());
    drain(&selector, &mut driver);
}

/// With Linux 7.0's `EAGAIN` completions, a packet reader's owned receive after another that took a datagram and, with it, the monitor's report of a read shutdown, completes as closed without a report of its own: its probe finds the shutdown at its second `WouldBlock`.
#[test]
fn a_packet_receive_after_one_that_consumed_a_read_shutdown_s_report_completes_as_closed() {
    use base_scheduler::{SocketPacketReading, SocketShutdown};
    let (selector, mut driver) = pair(2);
    let (socket, peer) = refused_and_connected(&selector, &mut driver);
    let mut reader = selector.socket_packet_reader(&socket).unwrap();
    let _receives = RingReceives::new(RingReceive::WouldBlock);
    let never = Cancellation::never();
    {
        let mut receive = std::pin::pin!(receive_owned(&mut reader, &never));
        park(&mut driver, receive.as_mut());
        peer.send_to(b"last", socket.local_addr().unwrap()).unwrap();
        drive(
            &mut driver,
            selector.socket_shutdown(&socket, std::net::Shutdown::Read),
        )
        .unwrap();
        // Let the monitor publish both reports before the receive wakes and consumes them.
        for _ in 0..8 {
            driver
                .turn(Some(std::time::Duration::from_millis(1)))
                .unwrap();
        }
        let (result, buffers) = drive(&mut driver, receive);
        assert_eq!(result.unwrap().bytes, 4);
        assert_eq!(buffers, [b"last".to_vec()]);
    }
    let (result, _) = drive(&mut driver, receive_owned(&mut reader, &never));
    assert_eq!(result.unwrap(), crate::retained_socket::closed());
    drain(&selector, &mut driver);
}
