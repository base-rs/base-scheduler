// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::super::tests::{Failures, drain, drive, pair, set_option};
use super::*;
use crate::Interest;
use futures_lite::future::{block_on, poll_once};
use std::cell::Cell;

#[test]
fn transient_socket_failures_retry_and_preserve_the_owner() {
    let (selector, mut driver) = pair(1);
    let never = Cancellation::never();
    let socket =
        block_on(selector.socket_open(SocketDomain::Ipv4, SocketType::Datagram, None, &never))
            .unwrap();
    block_on(selector.socket_bind(&socket, "127.0.0.1:0".parse().unwrap(), &never)).unwrap();
    let controller = selector.route();
    for kind in [io::ErrorKind::Interrupted, io::ErrorKind::WouldBlock] {
        let mut attempts = 0;
        let (result, buffer) = drive(
            &mut driver,
            retry_operation(
                &selector,
                &controller,
                &socket,
                vec![7],
                |buffer| {
                    attempts += 1;
                    let result = if attempts == 1 {
                        Err(kind.into())
                    } else {
                        Ok(1)
                    };
                    async move { (result, buffer) }
                },
                Wait,
                Interest::Writable,
                &never,
            ),
        );
        assert_eq!(result.unwrap(), 1);
        assert_eq!(attempts, 2);
        assert_eq!(buffer, [7]);
    }
    let token = Cancellation::new();
    let mut operation = Box::pin(retry_operation(
        &selector,
        &controller,
        &socket,
        vec![9],
        |buffer| async { (Err::<usize, _>(io::ErrorKind::WouldBlock.into()), buffer) },
        Wait,
        Interest::Readable,
        &token,
    ));
    assert!(block_on(poll_once(&mut operation)).is_none());
    token.cancel();
    let (result, buffer) = drive(&mut driver, operation);
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::Interrupted);
    assert_eq!(buffer, [9]);
    drain(&selector, &mut driver);
}

#[test]
fn scalar_socket_requests_use_ring_opcodes_and_release_before_notification() {
    for write in [false, true] {
        let (selector, mut driver) = pair(2);
        let (sender, receiver) = block_on(base_scheduler_conformance::socket::stream_pair(
            &selector,
            SocketDomain::Ipv4,
        ));
        if write {
            retain_socket(&sender)
                .get_ref()
                .set_send_buffer_size(4096)
                .unwrap();
            retain_socket(&receiver)
                .get_ref()
                .set_recv_buffer_size(4096)
                .unwrap();
            let payload = [0x5a; 65536];
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            loop {
                match sender.try_send(&payload, SocketSendFlags::default()) {
                    Ok(_) => assert!(std::time::Instant::now() < deadline),
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                    Err(error) => panic!("filling socket failed: {error}"),
                }
            }
        }
        let token = Cancellation::new();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        // TCP acknowledgements may briefly free capacity after filling. Only inspect a Send request once the owned write really suspends.
        let mut operation = loop {
            let mut operation: std::pin::Pin<Box<dyn Future<Output = BufferResult<Vec<u8>>>>> =
                if write {
                    Box::pin(selector.socket_write(&sender, vec![7], &token))
                } else {
                    Box::pin(selector.socket_read(&receiver, vec![7], &token))
                };
            match block_on(poll_once(&mut operation)) {
                None => break operation,
                Some((result, _)) => {
                    assert!(write);
                    assert!(result.unwrap() > 0);
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "peer did not apply backpressure"
            );
        };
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
            if write {
                opcode::Send::CODE
            } else {
                opcode::Recv::CODE
            }
        );
        token.cancel();
        assert!(block_on(poll_once(&mut operation)).is_none());
        assert!(matches!(
            driver
                .reactor
                .as_ref()
                .unwrap()
                .incoming
                .try_recv()
                .unwrap(),
            Command::Cancel(_)
        ));
        request.finish(Err(io::Error::from_raw_os_error(libc::ECANCELED)));
        let (result, buffer) = block_on(operation);
        assert!(matches!(result, Err(OperationError::Cancelled(_))));
        assert_eq!(buffer, [7]);
        block_on(selector.socket_close(sender)).unwrap();
        block_on(selector.socket_close(receiver)).unwrap();
        drain(&selector, &mut driver);
    }
}

#[test]
fn socket_retries_keep_the_original_ring_across_threads_and_nested_workers() {
    use base_scheduler_selector::{SelectorDriver, SelectorWorker};
    let (selector, mut drivers) =
        IoUringSelector::with_workers(IoUringOptions::default(), 2).unwrap();
    let mut other_worker = drivers.pop().unwrap().enter();
    let mut original_driver = drivers.pop().unwrap();
    let controller = Arc::clone(&selector.controllers[0]);
    let never = Cancellation::never();
    let socket =
        block_on(selector.socket_open(SocketDomain::Ipv4, SocketType::Datagram, None, &never))
            .unwrap();
    block_on(selector.socket_bind(&socket, "127.0.0.1:0".parse().unwrap(), &never)).unwrap();
    let mut attempts = 0;
    let mut operation = Box::pin(retry_operation(
        &selector,
        &controller,
        &socket,
        vec![7],
        |buffer| {
            attempts += 1;
            let result = if attempts == 1 {
                Err(io::ErrorKind::WouldBlock.into())
            } else {
                Ok(1)
            };
            async move { (result, buffer) }
        },
        Wait,
        Interest::Writable,
        &never,
    ));
    assert!(block_on(poll_once(&mut operation)).is_none());
    assert_eq!(controller.capacity.state.load(Ordering::Acquire), 1);
    assert_eq!(
        selector.controllers[1]
            .capacity
            .state
            .load(Ordering::Acquire),
        0
    );
    let (result, buffer) = std::thread::scope(|scope| {
        let task = scope.spawn(move || block_on(operation));
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while controller.capacity.state.load(Ordering::Acquire) != 0 {
            assert!(
                !original_driver
                    .turn(Some(Duration::from_millis(1)))
                    .unwrap()
            );
            assert!(std::time::Instant::now() < deadline);
        }
        task.join().unwrap()
    });
    assert_eq!(result.unwrap(), 1);
    assert_eq!(buffer, [7]);
    assert_eq!(attempts, 2);
    selector.close();
    while !other_worker.turn(Some(Duration::from_millis(10))).unwrap() {}
    drain(&selector, &mut original_driver);
}

#[test]
fn socket_retry_readiness_cancels_and_closes_after_kernel_submission() {
    for close in [false, true] {
        let (selector, mut driver) = pair(1);
        let never = Cancellation::never();
        let socket =
            block_on(selector.socket_open(SocketDomain::Ipv4, SocketType::Datagram, None, &never))
                .unwrap();
        block_on(selector.socket_bind(&socket, "127.0.0.1:0".parse().unwrap(), &never)).unwrap();
        let controller = selector.route();
        let token = Cancellation::new();
        let mut attempts = 0;
        let mut operation = Box::pin(retry_operation(
            &selector,
            &controller,
            &socket,
            vec![9],
            |buffer| {
                attempts += 1;
                async { (Err::<usize, _>(io::ErrorKind::WouldBlock.into()), buffer) }
            },
            Wait,
            Interest::Readable,
            &token,
        ));
        assert!(block_on(poll_once(&mut operation)).is_none());
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while driver.reactor.as_ref().unwrap().in_flight.0.is_empty() {
            assert!(!driver.turn(Some(Duration::ZERO)).unwrap());
            assert!(std::time::Instant::now() < deadline);
        }
        if close {
            selector.close();
        } else {
            token.cancel();
        }
        let (result, buffer) = drive(&mut driver, operation);
        let error = result.unwrap_err();
        if close {
            assert_eq!(error.raw_os_error(), Some(libc::ECANCELED));
        } else {
            assert_eq!(error.kind(), io::ErrorKind::Interrupted);
        }
        assert_eq!(buffer, [9]);
        assert_eq!(attempts, 1);
        assert_eq!(
            controller.capacity.state.load(Ordering::Acquire) & !CAPACITY_CLOSED,
            0
        );
        drain(&selector, &mut driver);
    }
}

#[test]
fn ready_owned_writes_preserve_the_owner_without_consuming_ring_capacity() {
    let (selector, mut driver) = pair(1);
    let (sender, receiver) = block_on(base_scheduler_conformance::socket::stream_pair(
        &selector,
        SocketDomain::Ipv4,
    ));
    let never = Cancellation::never();
    let mut waiting = Box::pin(selector.socket_wait(&receiver, Interest::Readable, &never));
    assert!(block_on(poll_once(&mut waiting)).is_none());
    let identifier = selector.controllers[0]
        .next_identifier
        .load(Ordering::Relaxed);
    let mut source = Vec::with_capacity(64);
    source.extend_from_slice(b"ready");
    let pointer = source.as_ptr();
    let capacity = source.capacity();
    let (result, returned) = block_on(selector.socket_write(&sender, source, &never));
    assert_eq!(result.unwrap(), 5);
    assert_eq!(returned.as_ptr(), pointer);
    assert_eq!(returned.capacity(), capacity);
    assert_eq!(returned, b"ready");
    assert_eq!(
        selector.controllers[0]
            .next_identifier
            .load(Ordering::Relaxed),
        identifier
    );
    let mut received = [0; 5];
    assert_eq!(
        receiver
            .try_recv(&mut received, SocketReceiveFlags::default())
            .unwrap(),
        5
    );
    assert_eq!(&received, b"ready");
    drop(waiting);
    drain(&selector, &mut driver);
}

#[test]
fn owned_write_fast_path_errors_and_ring_fallbacks_preserve_the_owner() {
    let (selector, mut driver) = pair(1);
    let (sender, receiver) = block_on(base_scheduler_conformance::socket::stream_pair(
        &selector,
        SocketDomain::Ipv4,
    ));
    let never = Cancellation::never();
    for kind in [
        io::ErrorKind::WouldBlock,
        io::ErrorKind::Interrupted,
        io::ErrorKind::PermissionDenied,
    ] {
        let mut source = Vec::with_capacity(32);
        source.extend_from_slice(b"test");
        let pointer = source.as_ptr();
        let capacity = source.capacity();
        let mut operation = Box::pin(selector.socket_write(&sender, source, &never));
        let initial = {
            let _failure = Failures::new([("socket-write", kind.into())]);
            block_on(poll_once(&mut operation))
        };
        let (result, returned) = if kind == io::ErrorKind::PermissionDenied {
            let output = initial.expect("fatal send failure must complete synchronously");
            assert_eq!(output.0.as_ref().unwrap_err().kind(), kind);
            output
        } else {
            assert!(initial.is_none());
            let output = drive(&mut driver, operation);
            assert_eq!(output.0.as_ref().unwrap(), &4);
            let mut received = [0; 4];
            assert_eq!(
                receiver
                    .try_recv(&mut received, SocketReceiveFlags::default())
                    .unwrap(),
                4
            );
            assert_eq!(&received, b"test");
            output
        };
        assert_eq!(returned.as_ptr(), pointer);
        assert_eq!(returned.capacity(), capacity);
        assert_eq!(returned, b"test");
        assert_eq!(result.is_err(), kind == io::ErrorKind::PermissionDenied);
    }
    drain(&selector, &mut driver);
}

#[test]
fn owned_write_checks_precancellation_and_closure_before_sending() {
    let (selector, mut driver) = pair(1);
    let (sender, receiver) = block_on(base_scheduler_conformance::socket::stream_pair(
        &selector,
        SocketDomain::Ipv4,
    ));
    let token = Cancellation::new();
    token.cancel();
    let source = Vec::from(b"cancelled");
    let pointer = source.as_ptr();
    let (result, source) = block_on(selector.socket_write(&sender, source, &token));
    assert!(matches!(result, Err(OperationError::Cancelled(_))));
    assert_eq!(source.as_ptr(), pointer);
    selector.close();
    let (result, source) = block_on(selector.socket_write(&sender, source, &Cancellation::never()));
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    assert_eq!(source.as_ptr(), pointer);
    assert_eq!(source, b"cancelled");
    let mut bytes = [0; 16];
    assert_eq!(
        receiver
            .try_recv(&mut bytes, SocketReceiveFlags::default())
            .unwrap_err()
            .kind(),
        io::ErrorKind::WouldBlock
    );
    drain(&selector, &mut driver);
}

#[test]
fn empty_owned_write_sends_one_udp_datagram_and_returns_the_owner() {
    let (selector, mut driver) = pair(1);
    let never = Cancellation::never();
    let sender =
        block_on(selector.socket_open(SocketDomain::Ipv4, SocketType::Datagram, None, &never))
            .unwrap();
    let receiver =
        block_on(selector.socket_open(SocketDomain::Ipv4, SocketType::Datagram, None, &never))
            .unwrap();
    for socket in [&sender, &receiver] {
        block_on(selector.socket_bind(socket, "127.0.0.1:0".parse().unwrap(), &never)).unwrap();
    }
    block_on(selector.socket_connect(&sender, receiver.local_addr().unwrap(), &never)).unwrap();
    let source = Vec::with_capacity(32);
    let pointer = source.as_ptr();
    let (result, returned) = block_on(selector.socket_write(&sender, source, &never));
    assert_eq!(result.unwrap(), 0);
    assert_eq!(returned.as_ptr(), pointer);
    assert_eq!(returned.capacity(), 32);
    let mut bytes = [0; 1];
    assert_eq!(
        receiver
            .try_recv(&mut bytes, SocketReceiveFlags::default())
            .unwrap(),
        0
    );
    assert_eq!(
        receiver
            .try_recv(&mut bytes, SocketReceiveFlags::default())
            .unwrap_err()
            .kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(
        selector.controllers[0]
            .next_identifier
            .load(Ordering::Relaxed),
        0
    );
    drain(&selector, &mut driver);
}

#[test]
fn abandoned_retry_wait_retains_the_owned_lane_until_poll_retirement() {
    let (selector, mut driver) = pair(1);
    let never = Cancellation::never();
    let socket =
        block_on(selector.socket_open(SocketDomain::Ipv4, SocketType::Datagram, None, &never))
            .unwrap();
    block_on(selector.socket_bind(&socket, "127.0.0.1:0".parse().unwrap(), &never)).unwrap();
    let controller = selector.route();
    let mut state = crate::operation_state::OperationState::default();
    let owner = state.begin(vec![9]).unwrap();
    let mut operation = Box::pin(retry_operation(
        &selector,
        &controller,
        &socket,
        owner,
        |owner| async { (Err::<usize, _>(io::ErrorKind::WouldBlock.into()), owner) },
        Wait,
        Interest::Readable,
        &never,
    ));
    assert!(block_on(poll_once(operation.as_mut())).is_none());
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while driver.reactor.as_ref().unwrap().in_flight.0.is_empty() {
        driver.turn(Some(Duration::ZERO)).unwrap();
        assert!(std::time::Instant::now() < deadline);
    }
    drop(operation);
    let mut close = Box::pin(state.close());
    assert!(
        block_on(poll_once(close.as_mut())).is_none(),
        "raw readiness retains its socket until the original poll retires"
    );
    drive(&mut driver, close);
    block_on(selector.socket_close(socket)).unwrap();
    drain(&selector, &mut driver);
}

/// A bound datagram socket whose error queue holds the ICMP error of a send to a closed port, kept by `IP_RECVERR`, so that every poll reports `POLLERR` and no other event.
fn errored(selector: &IoUringSelector) -> NativeSocket {
    let never = Cancellation::never();
    let socket =
        block_on(selector.socket_open(SocketDomain::Ipv4, SocketType::Datagram, None, &never))
            .unwrap();
    block_on(selector.socket_bind(&socket, "127.0.0.1:0".parse().unwrap(), &never)).unwrap();
    set_option(&socket, libc::IPPROTO_IP, libc::IP_RECVERR, 1);
    let closed = std::net::UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    socket2::SockRef::from(&socket)
        .send_to(b"x", &closed.into())
        .unwrap();
    let mut poll = libc::pollfd {
        fd: std::os::fd::AsRawFd::as_raw_fd(&socket),
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: `poll` is one live `pollfd`.
    assert_eq!(unsafe { libc::poll(&mut poll, 1, 5000) }, 1);
    assert_eq!(poll.revents, libc::POLLERR);
    socket
}

/// An operation whose attempts would block, counting them in `attempts`, until `done` is set.
fn blocked(
    attempts: &Cell<usize>,
    done: &Cell<bool>,
) -> impl FnMut(Vec<u8>) -> std::future::Ready<(io::Result<usize>, Vec<u8>)> {
    move |buffer| {
        attempts.set(attempts.get() + 1);
        let result = if done.get() {
            Ok(1)
        } else {
            Err(io::ErrorKind::WouldBlock.into())
        };
        std::future::ready((result, buffer))
    }
}

/// The readable monitor of an `errored` socket, as a packet reader holds one.
fn monitored(selector: &IoUringSelector) -> (NativeSocket, MonitorStorage) {
    let socket = errored(selector);
    let monitor = selector.socket_monitor(&socket, Interest::Readable);
    (socket, monitor)
}

/// Close `monitor`, as its handle's `close()` does, then `socket`, which must no longer be held.
fn close(
    selector: &IoUringSelector,
    driver: &mut IoUringDriver,
    mut monitor: MonitorStorage,
    socket: NativeSocket,
) {
    drive(driver, selector.socket_monitor_close(&mut monitor)).unwrap();
    drop(monitor);
    block_on(selector.socket_close(socket)).unwrap();
}

/// Poll `operation` 64 times with a driver turn after each, asserting that it stays pending.
fn park<F: Future + Unpin>(driver: &mut IoUringDriver, operation: &mut F) {
    for _ in 0..64 {
        assert!(block_on(poll_once(&mut *operation)).is_none());
        driver.turn(Some(Duration::ZERO)).unwrap();
    }
}

/// Send one datagram to `socket`, which wakes a wait on its readable monitor.
fn wake(selector: &IoUringSelector, socket: &NativeSocket) {
    let address = selector.socket_local_address(socket).unwrap();
    std::net::UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .send_to(b"y", address)
        .unwrap();
}

/// Once a one-shot poll reports only `POLLERR`, a retry through its handle's monitor parks on that monitor, retrying only at its reports, and completes at the attempt after the socket becomes readable.
#[test]
fn a_retry_whose_readiness_persists_parks_on_its_handle_s_monitor_until_the_socket_is_readable() {
    let (selector, mut driver) = pair(2);
    let (socket, monitor) = monitored(&selector);
    let controller = selector.route();
    let never = Cancellation::never();
    let (attempts, done) = (Cell::new(0), Cell::new(false));
    let mut operation = Box::pin(retry_operation(
        &selector,
        &controller,
        &monitor,
        vec![1],
        blocked(&attempts, &done),
        Wait,
        Interest::Readable,
        &never,
    ));
    park(&mut driver, &mut operation);
    // The first attempt, the one after the one-shot poll that found only `POLLERR`, and the one after the monitor's first report.
    assert_eq!(attempts.get(), 3);
    assert!(selector.socket_monitor_armed(&monitor));
    done.set(true);
    wake(&selector, &socket);
    let (result, buffer) = drive(&mut driver, operation);
    assert_eq!(result.unwrap(), 1);
    assert_eq!(attempts.get(), 4);
    assert_eq!(buffer, [1]);
    close(&selector, &mut driver, monitor, socket);
    drain(&selector, &mut driver);
}

/// Completes an operation at a `WouldBlock` once `ready` is set.
struct CompleteWhen<'a>(&'a Cell<bool>);

impl WouldBlock<usize> for CompleteWhen<'_> {
    type State = ();
    fn begin(&self) {}
    fn complete(&self, _state: &mut (), _socket: &impl SocketSource) -> Option<usize> {
        self.0.get().then_some(5)
    }
}

/// A retry parked on its handle's monitor still asks its probe at the `WouldBlock` after a wake, and completes with the probe's result.
#[test]
fn a_retry_parked_on_its_handle_s_monitor_completes_with_its_probe_s_result() {
    let (selector, mut driver) = pair(2);
    let (socket, monitor) = monitored(&selector);
    let controller = selector.route();
    let never = Cancellation::never();
    let (attempts, done, ready) = (Cell::new(0), Cell::new(false), Cell::new(false));
    let mut operation = Box::pin(retry_operation(
        &selector,
        &controller,
        &monitor,
        vec![2],
        blocked(&attempts, &done),
        CompleteWhen(&ready),
        Interest::Readable,
        &never,
    ));
    park(&mut driver, &mut operation);
    assert_eq!(attempts.get(), 3);
    ready.set(true);
    wake(&selector, &socket);
    let (result, buffer) = drive(&mut driver, operation);
    assert_eq!(result.unwrap(), 5);
    assert_eq!(attempts.get(), 4);
    assert_eq!(buffer, [2]);
    close(&selector, &mut driver, monitor, socket);
    drain(&selector, &mut driver);
}

/// Cancelling a retry parked on its handle's monitor interrupts it, as it interrupts one parked on a one-shot poll.
#[test]
fn cancelling_a_retry_parked_on_its_handle_s_monitor_interrupts_it() {
    let (selector, mut driver) = pair(2);
    let (socket, monitor) = monitored(&selector);
    let controller = selector.route();
    let token = Cancellation::new();
    let (attempts, done) = (Cell::new(0), Cell::new(false));
    let mut operation = Box::pin(retry_operation(
        &selector,
        &controller,
        &monitor,
        vec![3],
        blocked(&attempts, &done),
        Wait,
        Interest::Readable,
        &token,
    ));
    park(&mut driver, &mut operation);
    assert_eq!(attempts.get(), 3);
    token.cancel();
    let (result, buffer) = drive(&mut driver, operation);
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::Interrupted);
    assert_eq!(attempts.get(), 3);
    assert_eq!(buffer, [3]);
    close(&selector, &mut driver, monitor, socket);
    drain(&selector, &mut driver);
}

/// A retry checks cancellation before an attempt that follows a wait on its handle's monitor and an interrupted attempt.
#[test]
fn a_retry_checks_cancellation_before_an_attempt_after_a_wait_on_its_handle_s_monitor() {
    let (selector, mut driver) = pair(2);
    let (socket, monitor) = monitored(&selector);
    let controller = selector.route();
    let token = Cancellation::new();
    let attempts = Cell::new(0);
    let (result, buffer) = drive(
        &mut driver,
        retry_operation(
            &selector,
            &controller,
            &monitor,
            vec![4],
            |buffer| {
                attempts.set(attempts.get() + 1);
                // The third attempt is the first after a wait on the monitor.
                let result: io::Result<usize> = if attempts.get() < 3 {
                    Err(io::ErrorKind::WouldBlock.into())
                } else {
                    assert!(selector.socket_monitor_armed(&monitor));
                    token.cancel();
                    Err(io::ErrorKind::Interrupted.into())
                };
                std::future::ready((result, buffer))
            },
            Wait,
            Interest::Readable,
            &token,
        ),
    );
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::Interrupted);
    assert_eq!(attempts.get(), 3);
    assert_eq!(buffer, [4]);
    close(&selector, &mut driver, monitor, socket);
    drain(&selector, &mut driver);
}

/// Poll a retry of `blocked` attempts through `source` for 16 driver turns while `socket`'s error queue keeps `POLLERR` reported, and return its attempts: a retry that keeps one-shot polls attempts again after each.
fn one_shot_attempts(
    selector: &IoUringSelector,
    driver: &mut IoUringDriver,
    source: &impl SocketSource,
) -> usize {
    let controller = selector.route();
    let never = Cancellation::never();
    let (attempts, done) = (Cell::new(0), Cell::new(false));
    let mut operation = Box::pin(retry_operation(
        selector,
        &controller,
        source,
        vec![5],
        blocked(&attempts, &done),
        Wait,
        Interest::Readable,
        &never,
    ));
    for _ in 0..16 {
        assert!(block_on(poll_once(&mut operation)).is_none());
        driver.turn(Some(Duration::from_millis(10))).unwrap();
    }
    done.set(true);
    assert_eq!(drive(driver, operation).0.unwrap(), 1);
    attempts.get()
}

/// A retry on a bare socket, which no handle's monitor serves, keeps waiting on one-shot polls when they keep reporting `POLLERR`.
#[test]
fn a_retry_on_a_bare_socket_whose_readiness_persists_keeps_one_shot_polls() {
    let (selector, mut driver) = pair(2);
    let socket = errored(&selector);
    assert!(one_shot_attempts(&selector, &mut driver, &socket) > 8);
    block_on(selector.socket_close(socket)).unwrap();
    drain(&selector, &mut driver);
}

/// A read retry through a writable monitor neither marks nor waits on it, since that monitor reports another direction.
#[test]
fn a_read_retry_through_a_writable_monitor_keeps_one_shot_polls() {
    let (selector, mut driver) = pair(2);
    let socket = errored(&selector);
    let monitor = selector.socket_monitor(&socket, Interest::Writable);
    assert!(one_shot_attempts(&selector, &mut driver, &monitor) > 8);
    assert!(!selector.socket_monitor_persists(&monitor));
    assert!(!selector.socket_monitor_armed(&monitor));
    close(&selector, &mut driver, monitor, socket);
    drain(&selector, &mut driver);
}

/// A connected TCP socket with a transmit timestamp in its error queue, which keeps `POLLERR` reported, and a full send buffer, so that a poll for `POLLOUT` reports `POLLERR` alone; and its peer, which has read nothing.
fn stamped_and_full(selector: &IoUringSelector) -> (NativeSocket, std::net::TcpStream) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = selector
        .register_socket(listener.accept().unwrap().0)
        .unwrap();
    set_option(&socket, libc::SOL_SOCKET, libc::SO_SNDBUF, 4096);
    set_option(&peer, libc::SOL_SOCKET, libc::SO_RCVBUF, 4096);
    let stamps = libc::SOF_TIMESTAMPING_TX_SOFTWARE
        | libc::SOF_TIMESTAMPING_SOFTWARE
        | libc::SOF_TIMESTAMPING_OPT_TSONLY;
    set_option(
        &socket,
        libc::SOL_SOCKET,
        libc::SO_TIMESTAMPING,
        stamps as libc::c_int,
    );
    let sending = socket2::SockRef::from(&socket);
    loop {
        match sending.send(&[0; 1024]) {
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
            Err(error) => panic!("{error}"),
        }
    }
    let mut poll = libc::pollfd {
        fd: std::os::fd::AsRawFd::as_raw_fd(&socket),
        events: libc::POLLOUT,
        revents: 0,
    };
    // SAFETY: `poll` is one live `pollfd`.
    assert_eq!(unsafe { libc::poll(&mut poll, 1, 5000) }, 1);
    assert_eq!(poll.revents, libc::POLLERR);
    (socket, peer)
}

/// Once a one-shot poll for writability reports only `POLLERR`, a write retry through its handle's writable monitor parks on that monitor and completes at the attempt after the socket becomes writable.
#[test]
fn a_write_retry_whose_readiness_persists_parks_on_its_handle_s_monitor_until_the_socket_is_writable()
 {
    let (selector, mut driver) = pair(2);
    let (socket, mut peer) = stamped_and_full(&selector);
    let monitor = selector.socket_monitor(&socket, Interest::Writable);
    let controller = selector.route();
    let never = Cancellation::never();
    let (attempts, done) = (Cell::new(0), Cell::new(false));
    let mut operation = Box::pin(retry_operation(
        &selector,
        &controller,
        &monitor,
        vec![6],
        blocked(&attempts, &done),
        Wait,
        Interest::Writable,
        &never,
    ));
    park(&mut driver, &mut operation);
    // The first attempt, the one after the one-shot poll that found only `POLLERR`, and the one after the monitor's first report.
    assert_eq!(attempts.get(), 3);
    done.set(true);
    peer.set_nonblocking(true).unwrap();
    let mut sink = [0; 65536];
    while std::io::Read::read(&mut peer, &mut sink).is_ok() {}
    let (result, buffer) = drive(&mut driver, operation);
    assert_eq!(result.unwrap(), 1);
    assert_eq!(attempts.get(), 4);
    assert_eq!(buffer, [6]);
    close(&selector, &mut driver, monitor, socket);
    drain(&selector, &mut driver);
}
