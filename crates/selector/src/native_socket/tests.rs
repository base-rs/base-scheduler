// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::*;
use crate::Interest;

thread_local! {
    static READINESS_ERROR: std::cell::Cell<Option<io::ErrorKind>> = const { std::cell::Cell::new(None) };
}

thread_local! {
    static REGISTRATION_ERROR: std::cell::Cell<Option<io::ErrorKind>> = const { std::cell::Cell::new(None) };
}

pub(super) fn registration_result(
    result: io::Result<async_io::Async<Descriptor>>,
) -> io::Result<async_io::Async<Descriptor>> {
    match REGISTRATION_ERROR.replace(None) {
        Some(kind) => Err(kind.into()),
        None => result,
    }
}

// Inject reactor failures after a real readiness wait without invalidating a live descriptor.
pub(super) fn readiness_result(result: io::Result<()>) -> io::Result<()> {
    match READINESS_ERROR.replace(None) {
        Some(kind) => Err(kind.into()),
        None => result,
    }
}

#[test]
fn direct_nonblocking_calls_support_scalar_and_vectored_datagrams() {
    crate::test_support::run(|| {
        futures_lite::future::block_on(async {
            let sender =
                NativeSocket::new(std::net::UdpSocket::bind("127.0.0.1:0").unwrap().into())
                    .unwrap();
            let receiver =
                NativeSocket::new(std::net::UdpSocket::bind("127.0.0.1:0").unwrap().into())
                    .unwrap();
            sender
                .get_ref()
                .connect(&receiver.local_addr().unwrap().into())
                .unwrap();
            let mut target = [0; 3];
            assert_eq!(
                receiver
                    .try_recv(&mut target, SocketReceiveFlags::default())
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::WouldBlock
            );
            assert_eq!(
                sender.try_send(b"one", SocketSendFlags::default()).unwrap(),
                3
            );
            assert_eq!(
                receiver
                    .io(Interest::Readable, |_| receiver
                        .try_recv(&mut target, SocketReceiveFlags::default()))
                    .await
                    .unwrap(),
                3
            );
            assert_eq!(&target, b"one");
            assert_eq!(
                sender
                    .try_sendmsg(
                        &[io::IoSlice::new(b"t"), io::IoSlice::new(b"wo")],
                        None,
                        SocketSendFlags::default()
                    )
                    .unwrap(),
                3
            );
            let result = receiver
                .io(Interest::Readable, |_| {
                    receiver.try_recvmsg(
                        &mut [io::IoSliceMut::new(&mut target)],
                        SocketReceiveFlags::default(),
                    )
                })
                .await
                .unwrap();
            assert_eq!(result.bytes, 3);
            assert_eq!(result.address, Some(sender.local_addr().unwrap()));
            assert_eq!(&target, b"two");
        })
    });
}
#[test]
fn failed_registration_returns_the_original_error() {
    let socket = NativeSocket::new(
        socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::DGRAM, None).unwrap(),
    )
    .unwrap();
    REGISTRATION_ERROR.set(Some(io::ErrorKind::PermissionDenied));
    let error = futures_lite::future::block_on(socket.io(Interest::Readable, |_| {
        Err::<(), _>(io::ErrorKind::WouldBlock.into())
    }))
    .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    // A failed registration is not retained; the next wait registers.
    assert!(socket.inner.fallback().is_ok());
}

#[test]
fn the_portable_reactor_registers_only_for_a_fallback_wait() {
    crate::test_support::run(|| {
        let socket = NativeSocket::new(
            socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::DGRAM, None).unwrap(),
        )
        .unwrap();
        #[cfg(unix)]
        assert!(socket.get_ref().nonblocking().unwrap());
        // Immediate progress needs no reactor registration.
        futures_lite::future::block_on(socket.io(Interest::Writable, |_| Ok(()))).unwrap();
        assert!(socket.inner.fallback.get().is_none());
        let mut attempts = 0;
        futures_lite::future::block_on(socket.io(Interest::Writable, |_| {
            attempts += 1;
            if attempts == 1 {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            Ok(())
        }))
        .unwrap();
        assert!(socket.inner.fallback.get().is_some());
        // Later fallback waits reuse the registration.
        assert!(std::ptr::eq(
            socket.inner.fallback().unwrap(),
            socket.inner.fallback.get().unwrap()
        ));
        // Retained owners expose the socket's own handle.
        #[cfg(unix)]
        {
            use std::os::fd::{AsFd, AsRawFd};
            let raw = socket.get_ref().as_raw_fd();
            assert_eq!(socket.inner.as_raw_fd(), raw);
            assert_eq!(socket.inner.as_fd().as_raw_fd(), raw);
        }
        #[cfg(windows)]
        {
            use std::os::windows::io::{AsRawSocket, AsSocket};
            let raw = socket.get_ref().as_raw_socket();
            assert_eq!(socket.inner.as_raw_socket(), raw);
            assert_eq!(socket.inner.as_socket().as_raw_socket(), raw);
        }
        // Closing deregisters the borrowed view before closing the descriptor.
        socket.into_close()().unwrap();
    });
}

#[test]
fn transient_would_block_retries_through_writable_readiness() {
    crate::test_support::run(|| {
        let socket = NativeSocket::new(
            socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::DGRAM, None).unwrap(),
        )
        .unwrap();
        socket
            .get_ref()
            .bind(
                &"127.0.0.1:0"
                    .parse::<std::net::SocketAddr>()
                    .unwrap()
                    .into(),
            )
            .unwrap();
        let mut attempts = 0;
        let result = futures_lite::future::block_on(socket.io(Interest::Writable, |socket| {
            attempts += 1;
            if attempts <= 2 {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            socket.local_addr()
        }))
        .unwrap();
        assert!(attempts >= 3);
        assert_eq!(result.as_socket().unwrap(), socket.local_addr().unwrap());
    });
}

#[test]
fn native_retention_preserves_the_registration_until_completion() {
    let socket = NativeSocket::new(
        socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::DGRAM, None).unwrap(),
    )
    .unwrap();
    socket
        .get_ref()
        .bind(
            &"127.0.0.1:0"
                .parse::<std::net::SocketAddr>()
                .unwrap()
                .into(),
        )
        .unwrap();
    // SAFETY: The simulated backend only observes the address and drops its retained owner before exclusive close.
    let retained = unsafe { socket.retain_native() };
    assert_eq!(Arc::strong_count(&socket.inner), 2);
    assert_eq!(
        retained.get_ref().local_addr().unwrap().as_socket(),
        Some(socket.local_addr().unwrap())
    );
    drop(retained);
    assert_eq!(Arc::strong_count(&socket.inner), 1);
    socket.into_close()().unwrap();
}

#[test]
fn unrelated_polls_do_not_retry_a_blocked_socket_operation() {
    use futures_lite::future::{block_on, poll_once};
    use std::io::Write;
    use std::sync::atomic::{AtomicUsize, Ordering};
    crate::test_support::run(|| {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let socket = super::NativeSocket::new(listener.accept().unwrap().0.into()).unwrap();
        let calls = AtomicUsize::new(0);
        let mut buffer = [0; 8];
        let mut operation = Box::pin(socket.io(crate::Interest::Readable, |socket| {
            calls.fetch_add(1, Ordering::Relaxed);
            crate::socket_io::recv_poll(
                socket,
                &mut buffer,
                base_scheduler::SocketReceiveFlags::default(),
            )
        }));
        for _ in 0..5 {
            assert!(block_on(poll_once(&mut operation)).is_none());
            assert_eq!(calls.load(Ordering::Relaxed), 1);
        }
        peer.write_all(b"ready").unwrap();
        assert_eq!(block_on(operation).unwrap(), 5);
        assert_eq!(&buffer[..5], b"ready");
    });
}

#[test]
fn readiness_errors_return_without_retrying_the_operation() {
    crate::test_support::run(|| {
        for interest in [Interest::Readable, Interest::Writable] {
            let socket =
                NativeSocket::new(std::net::UdpSocket::bind("127.0.0.1:0").unwrap().into())
                    .unwrap();
            let peer = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
            peer.send_to(b"ready", socket.local_addr().unwrap())
                .unwrap();
            READINESS_ERROR.set(Some(io::ErrorKind::PermissionDenied));
            let mut calls = 0;
            let error = futures_lite::future::block_on(socket.io(interest, |_| {
                calls += 1;
                Err::<(), _>(io::ErrorKind::WouldBlock.into())
            }))
            .unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
            assert_eq!(calls, 1);
            assert_eq!(READINESS_ERROR.get(), None);
        }
    });
}

// The raw and borrowed descriptor forms name the socket's own descriptor.
#[test]
fn descriptors_borrow_the_native_socket() {
    let socket = NativeSocket::new(
        socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::DGRAM, None).unwrap(),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::fd::{AsFd, AsRawFd};
        assert_eq!(socket.as_raw_fd(), socket.get_ref().as_raw_fd());
        assert_eq!(socket.as_fd().as_raw_fd(), socket.as_raw_fd());
    }
    #[cfg(windows)]
    {
        use std::os::windows::io::{AsRawSocket, AsSocket};
        assert_eq!(socket.as_raw_socket(), socket.get_ref().as_raw_socket());
        assert_eq!(socket.as_socket().as_raw_socket(), socket.as_raw_socket());
    }
}

// Windows refuses every receive after a read shutdown, but an operation whose attempt still would block, as this stand-in's does, must park again rather than complete each further wait on the shutdown.
#[cfg(windows)]
#[test]
fn an_attempt_that_still_would_block_after_a_read_shutdown_waits_again() {
    use futures_lite::future::{block_on, poll_once};
    use std::sync::atomic::{AtomicUsize, Ordering};
    crate::test_support::run(|| {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let _peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let socket = NativeSocket::new(listener.accept().unwrap().0.into()).unwrap();
        let attempts = AtomicUsize::new(0);
        let mut operation = Box::pin(socket.io(Interest::Readable, |_| {
            attempts.fetch_add(1, Ordering::Relaxed);
            Err::<(), _>(io::ErrorKind::WouldBlock.into())
        }));
        assert!(block_on(poll_once(&mut operation)).is_none());
        socket.shutdown(std::net::Shutdown::Read).unwrap();
        assert!(block_on(poll_once(&mut operation)).is_none());
        // The first attempt, and one more on the shutdown.
        assert_eq!(attempts.load(Ordering::Relaxed), 2);
    });
}

// `WSAPoll` reports nothing at a read shutdown, so a readable wait completes on the scheduler's own shutdown instead, as `poll` reports on Unix.
#[cfg(windows)]
#[test]
fn a_pending_readable_wait_completes_at_a_read_shutdown() {
    use futures_lite::future::{block_on, poll_once};
    crate::test_support::run(|| {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let _peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let socket = NativeSocket::new(listener.accept().unwrap().0.into()).unwrap();
        let mut waiting = Box::pin(socket.io(Interest::Readable, |_| {
            socket.wait_attempt(Interest::Readable)
        }));
        assert!(block_on(poll_once(&mut waiting)).is_none());
        socket.shutdown(std::net::Shutdown::Read).unwrap();
        assert!(matches!(block_on(poll_once(&mut waiting)), Some(Ok(()))));
    });
}

// A read that waits for readability between receives, as the pooled readers do, ends after the shutdown rather than waiting or retrying without end.
#[cfg(windows)]
#[test]
fn a_wait_then_receive_loop_ends_at_a_read_shutdown() {
    use futures_lite::future::{block_on, poll_once};
    crate::test_support::run(|| {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let _peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let socket = NativeSocket::new(listener.accept().unwrap().0.into()).unwrap();
        let mut iterations = 0;
        let mut reading = Box::pin(async {
            let mut buffer = [0; 16];
            loop {
                iterations += 1;
                assert!(iterations <= 2, "the loop retries after the shutdown");
                match socket.try_recv(&mut buffer, SocketReceiveFlags::default()) {
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => (),
                    result => return result,
                }
                socket
                    .io(Interest::Readable, |_| socket.wait_attempt(Interest::Readable))
                    .await?;
            }
        });
        assert!(block_on(poll_once(&mut reading)).is_none());
        socket.shutdown(std::net::Shutdown::Read).unwrap();
        assert!(matches!(block_on(poll_once(&mut reading)), Some(Ok(0))));
        drop(reading);
        // The receive before the wait, and the one after it that ends the stream.
        assert_eq!(iterations, 2);
    });
}
