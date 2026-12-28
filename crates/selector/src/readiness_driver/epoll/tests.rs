// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::*;
use std::{
    io::{Read, Write},
    os::unix::net::UnixStream,
    time::Instant,
};

#[test]
fn notification_is_retained_drained_and_reusable() {
    let poller = Poller::new().unwrap();
    let mut events = Events::new();
    poller.notify().unwrap();
    poller.notify().unwrap();
    assert_eq!(poller.wait(&mut events, None).unwrap(), 1);
    assert_eq!(events.iter().next().unwrap().key, INTERRUPT);
    poller.clear_notification().unwrap();
    events.clear();
    assert_eq!(poller.wait(&mut events, Some(Duration::ZERO)).unwrap(), 0);
    // A notification arriving after the previous drain survives into the next turn.
    poller.notify().unwrap();
    assert_eq!(poller.wait(&mut events, None).unwrap(), 1);
    poller.clear_notification().unwrap();
    events.clear();
    assert!(events.iter().next().is_none());
}

#[test]
fn another_thread_can_interrupt_an_indefinite_wait() {
    let poller = Poller::new().unwrap();
    std::thread::scope(|scope| {
        let (started, ready) = std::sync::mpsc::channel();
        let notify = &poller;
        scope.spawn(move || {
            ready.recv().unwrap();
            notify.notify().unwrap();
        });
        started.send(()).unwrap();
        let mut events = Events::new();
        assert_eq!(poller.wait(&mut events, None).unwrap(), 1);
        poller.clear_notification().unwrap();
    });
}

#[test]
fn edge_registration_reuses_the_native_buffer_and_deletes_synchronously() {
    let poller = Poller::new().unwrap();
    let (stream, mut peer) = UnixStream::pair().unwrap();
    stream.set_nonblocking(true).unwrap();
    let socket: socket2::Socket = stream.into();
    // SAFETY: The socket stays owned until after successful synchronous deletion.
    unsafe {
        poller
            .add_with_mode(&socket, Event::readable(17), PollMode::Edge)
            .unwrap();
    }
    peer.write_all(b"a").unwrap();
    let mut events = Events::new();
    assert_eq!(
        poller
            .wait(&mut events, Some(Duration::from_secs(1)))
            .unwrap(),
        1
    );
    let event = events.iter().next().unwrap();
    assert_eq!(event.key, 17);
    assert!(event.readable);
    assert!(!event.writable);
    let allocation = events.raw.as_ptr();
    events.clear();
    assert_eq!(poller.wait(&mut events, Some(Duration::ZERO)).unwrap(), 0);
    assert_eq!(events.raw.as_ptr(), allocation);
    let mut byte = [0];
    (&socket).read_exact(&mut byte).unwrap();
    assert_eq!(byte, [b'a']);
    peer.write_all(b"b").unwrap();
    assert_eq!(
        poller
            .wait(&mut events, Some(Duration::from_secs(1)))
            .unwrap(),
        1
    );
    poller.delete(&socket).unwrap();
    events.clear();
    assert_eq!(poller.wait(&mut events, Some(Duration::ZERO)).unwrap(), 0);
}

use super::syscalls::fault::{Call, drained, plan};

// Exercise real backpressure without allowing a fixture error to masquerade as WouldBlock.
fn until_blocked(mut operation: impl FnMut() -> io::Result<usize>) {
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        assert!(Instant::now() < deadline, "socket did not reach WouldBlock");
        match operation() {
            Ok(0) => panic!("unexpected zero progress"),
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => return,
            Err(error) => panic!("unexpected socket failure: {error}"),
        }
    }
}

fn native(poller: &Poller) -> &NativePoller {
    let Backend::Native(native) = &poller.backend else {
        panic!("expected native epoll")
    };
    native
}

// Whether this host's kernel and seccomp filter, if any, accept `epoll_pwait2`; Linux before 5.11 does not. The assertions that need it running only follow it, so full coverage needs a host that has it.
fn host_is_precise() -> bool {
    let poller = Poller::new().unwrap();
    poller
        .wait(&mut Events::new(), Some(Duration::from_nanos(1)))
        .unwrap();
    native(&poller).precise.load(Ordering::Relaxed)
}

#[test]
fn timed_waits_never_end_before_their_deadline_on_either_path() {
    let precise = host_is_precise();
    for refusal in [
        None,
        Some(libc::ENOSYS),
        Some(libc::EPERM),
        Some(libc::EACCES),
    ] {
        let poller = Poller::new().unwrap();
        assert!(poller.supports_edge());
        let mut events = Events::new();
        if let Some(error) = refusal {
            plan(&[(Call::PreciseWait, error)]);
        }
        let started = Instant::now();
        assert_eq!(
            poller
                .wait(&mut events, Some(Duration::from_micros(100)))
                .unwrap(),
            0
        );
        drained();
        let elapsed = started.elapsed();
        assert!(elapsed >= Duration::from_micros(100));
        assert_eq!(
            native(&poller).precise.load(Ordering::Relaxed),
            precise && refusal.is_none()
        );
        if refusal.is_some() {
            // The refusal is kept: later timed waits go straight to `epoll_pwait`, rounded up to a millisecond.
            assert!(elapsed >= Duration::from_millis(1));
            plan(&[(Call::Wait, libc::EIO)]);
            assert_eq!(
                poller
                    .wait(&mut events, Some(Duration::from_micros(1)))
                    .unwrap_err()
                    .raw_os_error(),
                Some(libc::EIO)
            );
            drained();
            let started = Instant::now();
            poller
                .wait(&mut events, Some(Duration::from_nanos(1)))
                .unwrap();
            assert!(started.elapsed() >= Duration::from_millis(1));
        }
        assert!(events.iter().next().is_none());
        // A notification still ends a wait on either path, even one whose timeout the kernel saturates.
        poller.notify().unwrap();
        poller.wait(&mut events, Some(Duration::MAX)).unwrap();
        assert_eq!(
            events.iter().map(|event| event.key).collect::<Vec<_>>(),
            [INTERRUPT]
        );
        poller.clear_notification().unwrap();
        events.clear();
        assert_eq!(poller.wait(&mut events, Some(Duration::ZERO)).unwrap(), 0);
    }
}

#[test]
fn precise_waits_keep_every_nanosecond() {
    for (duration, seconds, nanoseconds) in [
        (Duration::from_nanos(1), 0, 1),
        (Duration::from_micros(100), 0, 100_000),
        (Duration::new(3, 999_999_999), 3, 999_999_999),
        (Duration::new(i64::MAX as u64 + 1, 5), i64::MAX, 5),
        (Duration::MAX, i64::MAX, 999_999_999),
    ] {
        let timeout = timespec(duration);
        assert_eq!((timeout.tv_sec, timeout.tv_nsec), (seconds, nanoseconds));
    }
}

#[test]
fn millisecond_waits_round_up() {
    for (duration, expected) in [
        (Duration::from_nanos(1), 1),
        (Duration::from_micros(999), 1),
        (Duration::from_millis(1), 1),
        (Duration::from_nanos(1_000_001), 2),
        (Duration::new(2, 1), 2_001),
        (Duration::from_millis(i32::MAX as u64), i32::MAX),
        (Duration::from_millis(i32::MAX as u64 + 1), i32::MAX),
        (Duration::MAX, i32::MAX),
    ] {
        assert_eq!(whole_milliseconds(duration), expected, "{duration:?}");
    }
    assert_eq!(whole_milliseconds(Duration::ZERO), 0);
}

#[test]
fn early_socket_and_notification_wakes_end_a_timed_wait() {
    let poller = Poller::new().unwrap();
    let (stream, mut peer) = UnixStream::pair().unwrap();
    let socket: socket2::Socket = stream.into();
    unsafe {
        poller
            .add_with_mode(&socket, Event::readable(23), PollMode::Edge)
            .unwrap()
    };
    let mut events = Events::new();
    peer.write_all(b"a").unwrap();
    poller
        .wait(&mut events, Some(Duration::from_secs(10)))
        .unwrap();
    assert_eq!(events.iter().next().unwrap().key, 23);
    poller.notify().unwrap();
    events.clear();
    poller
        .wait(&mut events, Some(Duration::from_secs(10)))
        .unwrap();
    assert_eq!(events.iter().next().unwrap().key, INTERRUPT);
    poller.clear_notification().unwrap();
    events.clear();
    assert_eq!(poller.wait(&mut events, Some(Duration::ZERO)).unwrap(), 0);
    poller.delete(&socket).unwrap();
}

#[test]
fn constructor_failures_preserve_compatible_backends() {
    plan(&[(Call::Queue, libc::EMFILE)]);
    assert_eq!(
        Poller::new().err().unwrap().raw_os_error(),
        Some(libc::EMFILE)
    );
    drained();
    for error in [
        libc::ENOSYS,
        libc::EPERM,
        libc::EACCES,
        libc::EMFILE,
        libc::ENOMEM,
    ] {
        plan(&[(Call::Interrupt, error)]);
        let poller = Poller::new().unwrap();
        drained();
        assert!(matches!(poller.backend, Backend::Compatible(_)));
        assert!(poller.supports_edge());
        let mut events = Events::new();
        assert_eq!(poller.wait(&mut events, Some(Duration::ZERO)).unwrap(), 0);
        poller.notify().unwrap();
        assert_eq!(poller.wait(&mut events, None).unwrap(), 0);
        let start = Instant::now();
        poller
            .wait(&mut events, Some(Duration::from_micros(100)))
            .unwrap();
        assert!(start.elapsed() >= Duration::from_micros(100));
        let (stream, mut peer) = UnixStream::pair().unwrap();
        let socket: socket2::Socket = stream.into();
        unsafe {
            poller
                .add_with_mode(&socket, Event::all(25), PollMode::Edge)
                .unwrap()
        };
        peer.write_all(b"x").unwrap();
        poller.wait(&mut events, None).unwrap();
        let event = events.iter().next().unwrap();
        assert_eq!(event.key, 25);
        assert!(event.readable && event.writable);
        events.clear();
        assert_eq!(poller.wait(&mut events, Some(Duration::ZERO)).unwrap(), 0);
        poller.delete(&socket).unwrap();
    }
    // Registering the interrupt is the constructor's only control operation.
    plan(&[(Call::Control, libc::EIO)]);
    assert_eq!(Poller::new().err().unwrap().raw_os_error(), Some(libc::EIO));
    drained();
}

#[test]
fn native_control_retries_and_propagates_failures_for_every_interest() {
    plan(&[(Call::Control, libc::EINTR)]);
    let poller = Poller::new().unwrap();
    drained();
    for interest in [
        Event::none(1),
        Event::readable(2),
        Event::writable(3),
        Event::all(4),
    ] {
        let (stream, _peer) = UnixStream::pair().unwrap();
        let socket: socket2::Socket = stream.into();
        plan(&[(Call::Control, libc::EIO)]);
        assert_eq!(
            unsafe { poller.add_with_mode(&socket, interest, PollMode::Edge) }
                .unwrap_err()
                .raw_os_error(),
            Some(libc::EIO)
        );
        drained();
        plan(&[(Call::Control, libc::EINTR)]);
        unsafe {
            poller
                .add_with_mode(&socket, interest, PollMode::Edge)
                .unwrap()
        };
        drained();
        plan(&[(Call::Control, libc::EIO)]);
        assert_eq!(
            poller.delete(&socket).unwrap_err().raw_os_error(),
            Some(libc::EIO)
        );
        drained();
        poller.delete(&socket).unwrap();
    }
}

#[test]
fn notification_retries_and_saturation_preserve_wakes() {
    let poller = Poller::new().unwrap();
    poller.clear_notification().unwrap(); // real EAGAIN
    let value = u64::MAX - 1;
    assert_eq!(
        unsafe {
            libc::write(
                native(&poller).interrupt.as_raw_fd(),
                (&value as *const u64).cast(),
                8,
            )
        },
        8
    );
    poller.notify().unwrap(); // real saturation/EAGAIN
    let mut events = Events::new();
    poller.wait(&mut events, None).unwrap();
    assert_eq!(events.iter().next().unwrap().key, INTERRUPT);
    plan(&[(Call::Read, libc::EINTR)]);
    poller.clear_notification().unwrap();
    drained();
    plan(&[(Call::Write, libc::EINTR)]);
    poller.notify().unwrap();
    drained();
    plan(&[(Call::Read, libc::EIO)]);
    assert_eq!(
        poller.clear_notification().unwrap_err().raw_os_error(),
        Some(libc::EIO)
    );
    drained();
    poller.clear_notification().unwrap();
    plan(&[(Call::Write, libc::EIO)]);
    assert_eq!(poller.notify().unwrap_err().raw_os_error(), Some(libc::EIO));
    drained();
}

#[test]
fn wait_errors_keep_retained_events() {
    let precise = host_is_precise();
    let poller = Poller::new().unwrap();
    let mut events = Events::new();
    poller
        .wait(&mut events, Some(Duration::from_micros(1)))
        .unwrap();
    poller.notify().unwrap();
    poller.wait(&mut events, None).unwrap();
    let length = events.raw.len();
    let retained = |events: &Events| {
        assert_eq!(events.raw.len(), length);
        assert_eq!(
            events.iter().map(|event| event.key).collect::<Vec<_>>(),
            [INTERRUPT]
        );
    };
    // Zero and indefinite waits use `epoll_pwait` alone, and report its failures.
    for timeout in [Some(Duration::ZERO), None] {
        for error in [libc::EINTR, libc::EIO, libc::EBADF, libc::EINVAL] {
            plan(&[(Call::Wait, error)]);
            assert_eq!(
                poller
                    .wait(&mut events, timeout)
                    .unwrap_err()
                    .raw_os_error(),
                Some(error)
            );
            drained();
            retained(&events);
        }
    }
    if precise {
        // An interrupted precise wait is reported, and the next one is precise again.
        plan(&[(Call::PreciseWait, libc::EINTR)]);
        assert_eq!(
            poller
                .wait(&mut events, Some(Duration::from_secs(1)))
                .unwrap_err()
                .kind(),
            io::ErrorKind::Interrupted
        );
        drained();
        retained(&events);
        assert!(native(&poller).precise.load(Ordering::Relaxed));
    }
    // Any other failure turns to `epoll_pwait`, whose own failure is reported.
    for error in [libc::EIO, libc::EBADF] {
        let poller = Poller::new().unwrap();
        let mut events = Events::new();
        poller.notify().unwrap();
        poller.wait(&mut events, None).unwrap();
        plan(&[(Call::PreciseWait, error), (Call::Wait, error)]);
        assert_eq!(
            poller
                .wait(&mut events, Some(Duration::from_secs(1)))
                .unwrap_err()
                .raw_os_error(),
            Some(error)
        );
        drained();
        retained(&events);
        assert!(!native(&poller).precise.load(Ordering::Relaxed));
        poller.clear_notification().unwrap();
    }
    poller.clear_notification().unwrap();
    events.clear();
    assert_eq!(poller.wait(&mut events, Some(Duration::ZERO)).unwrap(), 0);
}

#[test]
fn fatal_notification_and_wait_errors_close_the_worker() {
    use crate::{ReadinessSelector, SelectorDriver, SelectorOptions, SelectorWorker};
    for notification in [true, false] {
        let (selector, drivers) =
            ReadinessSelector::with_workers(SelectorOptions::default(), 1).unwrap();
        let mut worker = drivers.into_iter().next().unwrap().enter();
        if notification {
            worker.waker().wake_by_ref();
            plan(&[(Call::Read, libc::EIO)]);
        } else {
            // Every fresh poller tries `epoll_pwait2` first, so this holds whether or not the host has it.
            plan(&[(Call::PreciseWait, libc::EIO), (Call::Wait, libc::EIO)]);
        }
        assert_eq!(
            worker
                .turn(Some(Duration::from_secs(1)))
                .unwrap_err()
                .raw_os_error(),
            Some(libc::EIO)
        );
        drained();
        assert!(selector.readiness.as_ref().unwrap().closed.is_cancelled());
        assert!(worker.turn(None).unwrap());
    }
}

#[test]
fn compatible_events_preserve_direction_and_reuse_their_scratch() {
    plan(&[(Call::Interrupt, libc::EPERM)]);
    let poller = Poller::new().unwrap();
    drained();
    let (stream, mut peer) = UnixStream::pair().unwrap();
    stream.set_nonblocking(true).unwrap();
    let mut socket: socket2::Socket = stream.into();
    // Saturate output so only readable readiness can be delivered.
    let bytes = [0; 8192];
    until_blocked(|| socket.write(&bytes));
    unsafe {
        poller
            .add_with_mode(&socket, Event::all(37), PollMode::Edge)
            .unwrap()
    };
    peer.write_all(b"x").unwrap();
    let mut events = Events::new();
    poller
        .wait(&mut events, Some(Duration::from_secs(1)))
        .unwrap();
    let event = events.iter().next().unwrap();
    assert_eq!(event.key, 37);
    assert!(event.readable);
    assert!(!event.writable);
    poller.delete(&socket).unwrap();
    events.clear();
    let (stream, _peer) = UnixStream::pair().unwrap();
    let socket: socket2::Socket = stream.into();
    unsafe {
        poller
            .add_with_mode(&socket, Event::all(41), PollMode::Edge)
            .unwrap()
    };
    poller
        .wait(&mut events, Some(Duration::from_secs(1)))
        .unwrap();
    let event = events.iter().next().unwrap();
    assert_eq!(event.key, 41);
    assert!(!event.readable);
    assert!(event.writable);
    poller.delete(&socket).unwrap();
}

#[test]
fn compatible_worker_preserves_duplex_waiters_cancellation_and_closure() {
    use crate::{NativeSocket, ReadinessSelector, SelectorDriver, SelectorOptions, SelectorWorker};
    use base_scheduler::*;
    use futures_lite::future::{block_on, poll_once};
    plan(&[(Call::Interrupt, libc::EPERM)]);
    let (selector, drivers) =
        ReadinessSelector::with_workers(SelectorOptions::default(), 1).unwrap();
    drained();
    let mut worker = drivers.into_iter().next().unwrap().enter();
    let (stream, mut peer) = UnixStream::pair().unwrap();
    stream.set_nonblocking(true).unwrap();
    let mut socket: socket2::Socket = stream.into();
    let bytes = [0; 8192];
    until_blocked(|| socket.write(&bytes));
    let socket = NativeSocket::new(socket).unwrap();
    let never = Cancellation::never();
    let cancel = Cancellation::new();
    let mut first = Box::pin(selector.socket_read(&socket, vec![0; 1], &cancel));
    let mut second = Box::pin(selector.socket_read(&socket, vec![0; 1], &never));
    let mut output = Box::pin(selector.socket_write(&socket, b"y".to_vec(), &never));
    assert!(block_on(poll_once(first.as_mut())).is_none());
    assert!(block_on(poll_once(second.as_mut())).is_none());
    assert!(block_on(poll_once(output.as_mut())).is_none());
    cancel.cancel();
    assert!(matches!(
        block_on(first).0,
        Err(OperationError::Cancelled(_))
    ));
    peer.write_all(b"x").unwrap();
    worker.turn(Some(Duration::from_secs(1))).unwrap();
    assert_eq!(block_on(second).0.unwrap(), 1);
    assert!(block_on(poll_once(output.as_mut())).is_none());
    peer.set_nonblocking(true).unwrap();
    until_blocked(|| peer.read(&mut [0; 8192]));
    worker.turn(Some(Duration::from_secs(1))).unwrap();
    assert_eq!(block_on(output).0.unwrap(), 1);
    let mut pending = Box::pin(selector.socket_read(&socket, vec![0; 1], &never));
    assert!(block_on(poll_once(pending.as_mut())).is_none());
    worker.close();
    assert_eq!(
        block_on(pending).0.unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
    assert!(worker.turn(None).unwrap());
    drop(socket);
}

#[test]
fn native_failed_registration_and_deletion_quarantine_until_stop() {
    use crate::{NativeSocket, ReadinessSelector, SelectorDriver, SelectorOptions};
    for add in [false, true] {
        let (selector, drivers) =
            ReadinessSelector::with_workers(SelectorOptions::default(), 1).unwrap();
        let worker = drivers.into_iter().next().unwrap().enter();
        let group = selector.readiness.as_ref().unwrap();
        let owner = &group.controllers[0];
        let socket =
            NativeSocket::new(std::net::UdpSocket::bind("127.0.0.1:0").unwrap().into()).unwrap();
        if add {
            plan(&[(Call::Control, libc::EIO)]);
            assert_eq!(
                socket
                    .registrations
                    .get(group, socket.get_ref())
                    .err()
                    .unwrap()
                    .raw_os_error(),
                Some(libc::EIO)
            );
            drained();
        } else {
            let registration = socket.registrations.get(group, socket.get_ref()).unwrap();
            let weak = std::sync::Arc::downgrade(&registration);
            drop(registration);
            plan(&[(Call::Control, libc::EIO)]);
            drop(socket);
            drained();
            assert!(
                weak.upgrade()
                    .unwrap()
                    .inactive
                    .load(std::sync::atomic::Ordering::Acquire)
            );
        }
        assert_eq!(owner.table.lock().unwrap().registrations.len(), 1);
        selector.close();
        assert_eq!(owner.table.lock().unwrap().registrations.len(), 1);
        drop(worker);
        assert!(owner.table.lock().unwrap().registrations.is_empty());
    }
}

#[test]
fn compatible_creation_and_wait_errors_preserve_os_errors_and_retained_events() {
    plan(&[
        (Call::Interrupt, libc::EPERM),
        (Call::CompatibleCreate, libc::EMFILE),
    ]);
    assert_eq!(
        Poller::new().err().unwrap().raw_os_error(),
        Some(libc::EMFILE)
    );
    drained();
    plan(&[(Call::Interrupt, libc::ENOSYS)]);
    let poller = Poller::new().unwrap();
    drained();
    let (stream, mut peer) = UnixStream::pair().unwrap();
    let socket: socket2::Socket = stream.into();
    unsafe {
        poller
            .add_with_mode(&socket, Event::readable(43), PollMode::Edge)
            .unwrap()
    };
    peer.write_all(b"x").unwrap();
    let mut events = Events::new();
    poller.wait(&mut events, None).unwrap();
    for error in [libc::EINTR, libc::EIO] {
        plan(&[(Call::CompatibleWait, error)]);
        assert_eq!(
            poller
                .wait(&mut events, Some(Duration::ZERO))
                .unwrap_err()
                .raw_os_error(),
            Some(error)
        );
        drained();
        let retained = events.iter().collect::<Vec<_>>();
        assert_eq!(retained.len(), 1);
        assert_eq!(retained[0].key, 43);
        assert!(retained[0].readable && !retained[0].writable);
    }
    events.clear();
    assert_eq!(poller.wait(&mut events, Some(Duration::ZERO)).unwrap(), 0);
    poller.delete(&socket).unwrap();
}
