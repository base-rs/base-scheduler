// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::*;
use crate::{SelectorDriver, SelectorOptions};
use futures_lite::future::{block_on, poll_once};
use std::io::Read;

fn setup() -> (
    ReadinessSelector,
    crate::ReadinessWorker,
    NativeSocket,
    std::net::TcpStream,
) {
    let (selector, drivers) =
        ReadinessSelector::with_workers(SelectorOptions::default(), 1).unwrap();
    let worker = drivers.into_iter().next().unwrap().enter();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    peer.set_read_timeout(Some(std::time::Duration::from_secs(3)))
        .unwrap();
    let (socket, _) = listener.accept().unwrap();
    (
        selector,
        worker,
        NativeSocket::new(socket.into()).unwrap(),
        peer,
    )
}

#[test]
fn ready_writes_skip_registration_and_blocked_writes_retain_it() {
    let (selector, _worker, socket, mut peer) = setup();
    let never = Cancellation::never();
    let mut writer = ReadinessSocketStreamWriter::<Vec<u8>>::new(&selector, &socket).unwrap();
    assert_eq!(block_on(writer.write(b"first", &never)).unwrap(), 5);
    assert!(writer.registration.is_none());
    let mut received = [0; 5];
    peer.read_exact(&mut received).unwrap();
    assert_eq!(&received, b"first");

    // Registration is shared with a reader, but a ready write still needs no lookup.
    let group = selector.readiness.as_ref().unwrap();
    let registration = socket.registrations.get(group, socket.get_ref()).unwrap();
    assert_eq!(
        block_on(writer.write_vectored(&[IoSlice::new(b"next")], &never)).unwrap(),
        4
    );
    assert!(writer.registration.is_none());
    peer.read_exact(&mut received[..4]).unwrap();
    assert_eq!(&received[..4], b"next");

    let mut attempts = 0;
    assert_eq!(
        block_on(writer.write_with(&never, |socket| {
            attempts += 1;
            if attempts == 1 {
                Err(io::ErrorKind::WouldBlock.into())
            } else {
                socket_io::send_poll(socket, b"retry", SocketSendFlags::default())
            }
        }))
        .unwrap(),
        5
    );
    assert_eq!(attempts, 2);
    assert!(Arc::ptr_eq(
        writer.registration.as_ref().unwrap(),
        &registration
    ));
    peer.read_exact(&mut received).unwrap();
    assert_eq!(&received, b"retry");

    let direction = registration.direction(Interest::Writable);
    direction.publish();
    let mut attempts = 0;
    assert_eq!(
        block_on(writer.write_with(&never, |socket| {
            attempts += 1;
            if attempts == 1 {
                // A newer event delivered during WouldBlock must survive its clear.
                direction.publish();
                Err(io::ErrorKind::WouldBlock.into())
            } else {
                socket_io::send_poll(socket, b"last", SocketSendFlags::default())
            }
        }))
        .unwrap(),
        4
    );
    assert_eq!(attempts, 2);
    assert_ne!(direction.snapshot() & 1, 0);
    peer.read_exact(&mut received[..4]).unwrap();
    assert_eq!(&received[..4], b"last");
}

#[test]
fn pending_writes_observe_cancellation_and_scheduler_closure() {
    let (selector, _worker, socket, _peer) = setup();
    let mut writer = ReadinessSocketStreamWriter::<Vec<u8>>::new(&selector, &socket).unwrap();
    let cancel = Cancellation::new();
    {
        let mut writing =
            pin!(writer.write_with(&cancel, |_| Err(io::ErrorKind::WouldBlock.into())));
        assert!(block_on(poll_once(writing.as_mut())).is_none());
        cancel.cancel();
        assert!(matches!(
            block_on(writing),
            Err(OperationError::Cancelled(_))
        ));
    }
    let registration = writer.registration.as_ref().unwrap().clone();
    assert!(
        block_on(writer.write_with(&Cancellation::never(), |_| Err(
            io::ErrorKind::PermissionDenied.into()
        )))
        .is_err()
    );
    assert!(Arc::ptr_eq(
        writer.registration.as_ref().unwrap(),
        &registration
    ));
    let never = Cancellation::never();
    let mut writing = pin!(writer.write_with(&never, |_| Err(io::ErrorKind::WouldBlock.into())));
    assert!(block_on(poll_once(writing.as_mut())).is_none());
    selector.close();
    assert_eq!(
        block_on(writing).unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );

    let (selector, _worker, socket, _peer) = setup();
    let mut writer = ReadinessSocketStreamWriter::<Vec<u8>>::new(&selector, &socket).unwrap();
    assert_eq!(
        block_on(writer.write_with(&never, |_| {
            selector.close();
            Err(io::ErrorKind::WouldBlock.into())
        }))
        .unwrap_err()
        .kind(),
        io::ErrorKind::BrokenPipe
    );
}

#[test]
fn ready_results_win_cancellation_and_closure_after_admission() {
    for close in [false, true] {
        let (selector, _worker, socket, _peer) = setup();
        let mut writer = ReadinessSocketStreamWriter::<Vec<u8>>::new(&selector, &socket).unwrap();
        let cancellation = Cancellation::new();
        assert_eq!(
            block_on(writer.write_with(&cancellation, |_| {
                if close {
                    selector.close();
                } else {
                    cancellation.cancel();
                }
                Ok(3)
            }))
            .unwrap(),
            3
        );
        assert!(writer.registration.is_none());
    }
}

#[test]
fn ready_write_admission_is_lazy_and_prevents_syscalls_after_cancel_or_close() {
    let (selector, _worker, socket, _peer) = setup();
    let mut writer = ReadinessSocketStreamWriter::<Vec<u8>>::new(&selector, &socket).unwrap();
    let cancellation = Cancellation::new();
    let attempts = std::sync::atomic::AtomicUsize::new(0);
    let send = |_: &socket2::Socket| {
        attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(1)
    };
    let unpolled = writer.write_with(&cancellation, send);
    drop(unpolled);
    assert_eq!(attempts.load(std::sync::atomic::Ordering::Relaxed), 0);
    cancellation.cancel();
    assert!(matches!(
        block_on(writer.write_with(&cancellation, send)),
        Err(OperationError::Cancelled(_))
    ));
    selector.close();
    assert_eq!(
        block_on(writer.write_with(&Cancellation::never(), send))
            .unwrap_err()
            .kind(),
        io::ErrorKind::BrokenPipe
    );
    assert_eq!(attempts.load(std::sync::atomic::Ordering::Relaxed), 0);
}

#[test]
fn a_blocked_registered_write_waits_without_a_same_generation_probe() {
    let (selector, _worker, socket, _peer) = setup();
    let mut writer = ReadinessSocketStreamWriter::<Vec<u8>>::new(&selector, &socket).unwrap();
    let never = Cancellation::never();
    let mut attempts = 0;
    block_on(writer.write_with(&never, |_| {
        attempts += 1;
        if attempts == 1 {
            Err(io::ErrorKind::WouldBlock.into())
        } else {
            Ok(1)
        }
    }))
    .unwrap();
    let registration = writer.registration.as_ref().unwrap().clone();
    let direction = registration.direction(Interest::Writable);
    direction.publish();
    let attempts = std::sync::atomic::AtomicUsize::new(0);
    let mut writing = std::pin::pin!(writer.write_with(&never, |_| {
        attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Err(io::ErrorKind::WouldBlock.into())
    }));
    assert!(block_on(poll_once(writing.as_mut())).is_none());
    assert_eq!(attempts.load(std::sync::atomic::Ordering::Relaxed), 1);
    direction.publish();
    assert!(block_on(poll_once(writing.as_mut())).is_none());
    assert_eq!(attempts.load(std::sync::atomic::Ordering::Relaxed), 2);
}

#[test]
fn worker_driven_writes_resume_after_real_tcp_backpressure() {
    use crate::SelectorWorker;
    use std::time::{Duration, Instant};
    let (selector, mut worker, socket, mut peer) = setup();
    socket.get_ref().set_send_buffer_size(4096).unwrap();
    socket2::SockRef::from(&peer)
        .set_recv_buffer_size(4096)
        .unwrap();
    let payload = [0x37; 64 * 1024];
    let mut queued = 0;
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        assert!(Instant::now() < deadline, "TCP send queue did not fill");
        match socket_io::send_poll(socket.get_ref(), &payload, SocketSendFlags::default()) {
            Ok(count) => {
                assert_ne!(count, 0);
                queued += count;
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
            Err(error) => panic!("send failed: {error}"),
        }
    }
    let mut writer = ReadinessSocketStreamWriter::<Vec<u8>>::new(&selector, &socket).unwrap();
    let never = Cancellation::never();
    // TCP may free capacity between the saturation probe and the first write.
    // Keep accepted progress in the prefix until a write actually suspends.
    let extra = std::cell::Cell::new(0);
    let resume = std::cell::Cell::new(false);
    let mut writing = pin!(async {
        loop {
            let count = writer.write(&[0x37], &never).await?;
            extra.set(extra.get() + count);
            if resume.get() {
                return Ok::<usize, OperationError>(count);
            }
        }
    });
    assert!(block_on(poll_once(writing.as_mut())).is_none());
    let expected = queued + extra.get() + 1;
    resume.set(true);
    let receiving = std::thread::spawn(move || {
        let mut received = vec![0; expected];
        peer.read_exact(&mut received).unwrap();
        assert!(received.iter().all(|byte| *byte == 0x37));
    });
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if let Some(result) = block_on(poll_once(writing.as_mut())) {
            assert_eq!(result.unwrap(), 1);
            break;
        }
        assert!(
            Instant::now() < deadline,
            "worker did not resume the blocked write"
        );
        worker.turn(Some(Duration::from_millis(10))).unwrap();
    }
    receiving.join().unwrap();
}

#[test]
fn blocked_writes_report_failed_registration_and_closure_during_the_first_wait() {
    for fail_registration in [false, true] {
        let (selector, _worker, socket, _peer) = setup();
        let mut writer = ReadinessSocketStreamWriter::<Vec<u8>>::new(&selector, &socket).unwrap();
        let never = Cancellation::never();
        if fail_registration {
            selector
                .readiness
                .as_ref()
                .unwrap()
                .fail_next_registration(libc::ENOMEM);
        }
        let mut writing =
            pin!(writer.write_with(&never, |_| Err(io::ErrorKind::WouldBlock.into())));
        if fail_registration {
            assert_eq!(
                block_on(writing).unwrap_err().kind(),
                io::ErrorKind::OutOfMemory
            );
        } else {
            assert!(block_on(poll_once(writing.as_mut())).is_none());
            selector.close();
            assert_eq!(
                block_on(writing).unwrap_err().kind(),
                io::ErrorKind::BrokenPipe
            );
        }
    }
}

#[test]
fn owned_writes_use_the_bound_registration_and_return_their_buffer_when_cancelled() {
    let (selector, _worker, socket, _peer) = setup();
    let Some(group) = selector.readiness.as_ref() else {
        return;
    };
    let never = Cancellation::never();
    let mut writer = ReadinessSocketStreamWriter::<Vec<u8>>::new(&selector, &socket).unwrap();
    // A ready owned write needs no registration, like a borrowed one.
    let (result, buffer) = block_on(writer.write_owned(vec![1; 16], &never));
    assert_eq!(result.unwrap(), 16);
    assert_eq!(buffer.len(), 16);
    assert!(writer.registration.is_none());
    // Fill the send buffer, since the peer never reads, until an owned write must wait.
    let cancellation = Cancellation::new();
    for _ in 0..10_000 {
        let mut writing = Box::pin(writer.write_owned(vec![2; 1 << 16], &cancellation));
        if block_on(poll_once(&mut writing)).is_none() {
            cancellation.cancel();
            let (result, buffer) = block_on(writing);
            assert!(matches!(result, Err(OperationError::Cancelled(_))));
            assert!(buffer.len() == 1 << 16 && buffer.iter().all(|&byte| byte == 2));
            // The wait registered the writer itself, on the socket's shared registration.
            assert!(Arc::ptr_eq(
                writer.registration.as_ref().unwrap(),
                &socket.registrations.existing(group).unwrap()
            ));
            return;
        }
    }
    panic!("the send buffer never filled");
}

#[test]
fn owned_vectored_writes_use_the_bound_registration_and_return_their_buffers_when_cancelled() {
    let (selector, _worker, socket, mut peer) = setup();
    let Some(group) = selector.readiness.as_ref() else {
        return;
    };
    let never = Cancellation::never();
    let flags = SocketSendFlags::default();
    let mut writer = ReadinessSocketStreamWriter::<Vec<u8>>::new(&selector, &socket).unwrap();
    // A ready owned sequence needs no registration, like a borrowed one.
    let (result, buffers) =
        block_on(writer.write_owned_vectored([b"head".to_vec(), b"body".to_vec()], flags, &never));
    assert_eq!(result.unwrap(), 8);
    assert_eq!(buffers, [b"head".to_vec(), b"body".to_vec()]);
    assert!(writer.registration.is_none());
    let mut received = [0; 8];
    peer.read_exact(&mut received).unwrap();
    assert_eq!(&received, b"headbody");
    // Fill the send buffer, since the peer stops reading, until a write must wait.
    let cancellation = Cancellation::new();
    for _ in 0..10_000 {
        let mut writing = Box::pin(writer.write_owned_vectored(
            [vec![2; 1 << 15], vec![3; 1 << 15]],
            flags,
            &cancellation,
        ));
        if block_on(poll_once(&mut writing)).is_none() {
            cancellation.cancel();
            let (result, [first, second]) = block_on(writing);
            assert!(matches!(result, Err(OperationError::Cancelled(_))));
            assert!(first.len() == 1 << 15 && first.iter().all(|&byte| byte == 2));
            assert!(second.len() == 1 << 15 && second.iter().all(|&byte| byte == 3));
            // The wait registered the writer itself, on the socket's shared registration.
            assert!(Arc::ptr_eq(
                writer.registration.as_ref().unwrap(),
                &socket.registrations.existing(group).unwrap()
            ));
            return;
        }
    }
    panic!("the send buffer never filled");
}

// A submission admitted at once keeps the unit it spent; one whose admission waits for
// capacity gives it back, in the same poll.
#[test]
fn a_submission_keeps_its_unit_unless_admission_waits() {
    use base_scheduler::budget::{BUDGET_COUNT, budget, poll_proceed};
    use std::task::{Context, Poll, Waker};
    let (selector, drivers) = ReadinessSelector::with_workers(
        SelectorOptions {
            blocking_operation_thread_count: 1,
            blocking_operation_queue_length_limit: 0,
        },
        1,
    )
    .unwrap();
    let mut worker = drivers.into_iter().next().unwrap().enter();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (socket, _) = listener.accept().unwrap();
    let socket = NativeSocket::new(socket.into()).unwrap();
    let never = Cancellation::never();
    for waits in [false, true] {
        let mut writer = ReadinessSocketStreamWriter::<Vec<u8>>::new(&selector, &socket).unwrap();
        // The only admission place taken, so that the submission waits for it.
        let held = waits.then(|| {
            let (started, start) = std::sync::mpsc::channel();
            let (release, released) = std::sync::mpsc::channel::<()>();
            let running = block_on(selector.work.spawn(
                move || {
                    started.send(()).unwrap();
                    released.recv().unwrap();
                },
                &never,
            ))
            .unwrap();
            start.recv().unwrap();
            (release, running)
        });
        let mut context = Context::from_waker(Waker::noop());
        let mut submitting = Box::pin(writer.submit(vec![1], &never));
        let (accepted, left) = budget(|| {
            // Every unit but one spent, so that the submission spends the last.
            for _ in 1..BUDGET_COUNT {
                match poll_proceed(&mut context) {
                    Poll::Ready(progress) => progress.made_progress(),
                    Poll::Pending => panic!("the budget ran out early"),
                }
            }
            let accepted = match submitting.as_mut().poll(&mut context) {
                Poll::Ready(result) => {
                    result.map_err(|(error, _)| error).unwrap();
                    true
                }
                Poll::Pending => false,
            };
            let left = poll_proceed(&mut context)
                .map(|progress| progress.made_progress())
                .is_ready();
            (accepted, left)
        });
        assert_eq!(accepted, !waits, "accepted at once (admission waits: {waits})");
        assert_eq!(left, waits, "a unit left after the submission (admission waits: {waits})");
        if let Some((release, running)) = held {
            release.send(()).unwrap();
            block_on(running).unwrap();
            block_on(submitting).map_err(|(error, _)| error).unwrap();
        } else {
            drop(submitting);
        }
        block_on(writer.flush(&never)).unwrap();
        block_on(writer.close()).unwrap();
    }
    drop(peer);
    let _ = &mut worker;
}
