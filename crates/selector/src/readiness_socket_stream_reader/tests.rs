// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::*;
use crate::{ReadinessWorker, SelectorDriver, SelectorOptions, SelectorWorker};
use base_scheduler::SocketStreamReading;
use futures_lite::future::{block_on, poll_once};
#[cfg(any(target_os = "macos", target_os = "linux"))]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::{
    io::Write,
    time::{Duration, Instant},
};

thread_local! {
    static BEFORE_WAIT: std::cell::Cell<Option<Box<dyn FnOnce()>>> = const { std::cell::Cell::new(None) };
}

// Force a publication between a receive's readiness check and its wait.
#[cfg(unix)]
pub(super) fn before_wait() {
    if let Some(hook) = BEFORE_WAIT.take() {
        hook();
    }
}

fn setup() -> (
    ReadinessSelector,
    ReadinessWorker,
    NativeSocket,
    std::net::TcpStream,
) {
    let (selector, drivers) =
        ReadinessSelector::with_workers(SelectorOptions::default(), 1).unwrap();
    let worker = drivers.into_iter().next().unwrap().enter();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    peer.set_nodelay(true).unwrap();
    let (socket, _) = listener.accept().unwrap();
    (
        selector,
        worker,
        NativeSocket::new(socket.into()).unwrap(),
        peer,
    )
}

fn drive<F: Future>(future: F, worker: &mut ReadinessWorker) -> F::Output {
    let mut future = pin!(future);
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if let Some(result) = block_on(poll_once(future.as_mut())) {
            return result;
        }
        assert!(Instant::now() < deadline, "stream read stalled");
        worker.turn(Some(Duration::from_millis(10))).unwrap();
    }
}

fn prime<const OOB: bool>(
    reader: &mut ReadinessSocketStreamReader<'_, OOB>,
    peer: &mut std::net::TcpStream,
    worker: &mut ReadinessWorker,
) {
    let never = Cancellation::never();
    let mut buffer = [0; 8];
    let mut reading = Box::pin(reader.read_into(&mut buffer, &never));
    assert!(block_on(poll_once(&mut reading)).is_none());
    peer.write_all(b"x").unwrap();
    assert_eq!(drive(reading, worker).unwrap(), 1);
    assert_eq!(buffer[0], b'x');
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn short_reads_wait_without_a_syscall_and_full_reads_keep_ready() {
    let (selector, mut worker, socket, mut peer) = setup();
    if selector.readiness.is_none() {
        return;
    }
    let never = Cancellation::never();
    let mut reader = ReadinessSocketStreamReader::<false>::new(&selector, &socket).unwrap();
    // Initial ready progress still needs no registration.
    peer.write_all(b"a").unwrap();
    assert_eq!(
        drive(reader.read_into(&mut [0; 8], &never), &mut worker).unwrap(),
        1
    );
    prime(&mut reader, &mut peer, &mut worker);
    let registration = reader.registration.as_ref().unwrap().clone();
    assert_eq!(registration.direction(Interest::Readable).snapshot() & 1, 0);

    let calls = AtomicUsize::new(0);
    let mut buffer = [0; 4];
    {
        let mut reading = Box::pin(reader.read_with(buffer.len(), &never, |socket| {
            calls.fetch_add(1, Ordering::Relaxed);
            socket_io::recv_poll(socket, &mut buffer, SocketReceiveFlags::default())
        }));
        assert!(block_on(poll_once(&mut reading)).is_none());
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        peer.write_all(b"abcdefgh").unwrap();
        assert_eq!(drive(reading, &mut worker).unwrap(), 4);
    }
    assert_eq!(&buffer, b"abcd");
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_ne!(registration.direction(Interest::Readable).snapshot() & 1, 0);
    assert_eq!(block_on(reader.read_into(&mut buffer, &never)).unwrap(), 4);
    assert_eq!(&buffer, b"efgh");

    // A full read does not prove exhaustion. One WouldBlock clears the hint.
    let calls = AtomicUsize::new(0);
    {
        let mut reading = Box::pin(reader.read_with(buffer.len(), &never, |socket| {
            calls.fetch_add(1, Ordering::Relaxed);
            socket_io::recv_poll(socket, &mut buffer, SocketReceiveFlags::default())
        }));
        assert!(block_on(poll_once(&mut reading)).is_none());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert!(block_on(poll_once(&mut reading)).is_none());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        peer.write_all(b"z").unwrap();
        assert_eq!(drive(reading, &mut worker).unwrap(), 1);
    }
    assert_eq!(buffer[0], b'z');
    assert!(Arc::ptr_eq(
        reader.registration.as_ref().unwrap(),
        &registration
    ));
    assert!(reader.pool.is_none());

    peer.shutdown(std::net::Shutdown::Write).unwrap();
    assert_eq!(
        drive(reader.read_into(&mut buffer, &never), &mut worker).unwrap(),
        0
    );
    assert!(reader.eof);
    assert_eq!(block_on(reader.read_into(&mut buffer, &never)).unwrap(), 0);
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn owned_reads_share_the_bound_registration_and_return_their_buffer() {
    let (selector, mut worker, socket, mut peer) = setup();
    if selector.readiness.is_none() {
        return;
    }
    let never = Cancellation::never();
    let mut reader = ReadinessSocketStreamReader::<false>::new(&selector, &socket).unwrap();
    // The first owned wait registers the reader itself.
    let mut reading = Box::pin(reader.read_owned(vec![0; 8], &never));
    assert!(block_on(poll_once(&mut reading)).is_none());
    peer.write_all(b"x").unwrap();
    let (result, buffer) = drive(reading, &mut worker);
    assert_eq!(result.unwrap(), 1);
    assert_eq!(buffer[0], b'x');
    assert!(reader.established);
    // A short owned read clears its observation, so the next one waits
    // without a receive, as a borrowed read does.
    let registration = Arc::clone(reader.registration.as_ref().unwrap());
    assert_eq!(registration.direction(Interest::Readable).snapshot() & 1, 0);

    // A cancelled wait returns the owner untouched.
    let cancellation = Cancellation::new();
    let mut reading = Box::pin(reader.read_owned(vec![0x5a; 4], &cancellation));
    assert!(block_on(poll_once(&mut reading)).is_none());
    cancellation.cancel();
    let (result, buffer) = block_on(reading);
    assert!(matches!(
        result,
        Err(base_scheduler::OperationError::Cancelled(_))
    ));
    assert_eq!(buffer, [0x5a; 4]);

    peer.write_all(b"abc").unwrap();
    let (result, buffer) = drive(reader.read_owned(vec![0; 8], &never), &mut worker);
    assert_eq!(result.unwrap(), 3);
    assert_eq!(&buffer[..3], b"abc");
    assert!(Arc::ptr_eq(
        reader.registration.as_ref().unwrap(),
        &registration
    ));
    peer.shutdown(std::net::Shutdown::Write).unwrap();
    let (result, _) = drive(reader.read_owned(vec![0; 8], &never), &mut worker);
    assert_eq!(result.unwrap(), 0);
    assert!(reader.eof);
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn a_fresh_readers_waiting_message_receive_registers_the_reader() {
    let (selector, _worker, socket, _peer) = setup();
    let Some(group) = selector.readiness.as_ref() else {
        return;
    };
    let never = Cancellation::never();
    let mut reader = ReadinessSocketStreamReader::<false>::new(&selector, &socket).unwrap();
    {
        let mut bytes = [0; 8];
        let mut vectors = [IoSliceMut::new(&mut bytes)];
        let mut reading = pin!(reader.read_vectored(&mut vectors, &never));
        assert!(block_on(poll_once(reading.as_mut())).is_none());
    }
    // The wait registered the reader itself, on the socket's shared registration, so later message receives reuse it.
    assert!(Arc::ptr_eq(
        reader.registration.as_ref().unwrap(),
        &socket.registrations.existing(group).unwrap()
    ));
}

// Deliver pending readiness to the reader's direction.
#[cfg(any(target_os = "macos", target_os = "linux"))]
fn await_readable(direction: &crate::readiness_driver::Direction, worker: &mut ReadinessWorker) {
    let deadline = Instant::now() + Duration::from_secs(3);
    while direction.snapshot() & 1 == 0 {
        assert!(Instant::now() < deadline, "readability was not delivered");
        worker.turn(Some(Duration::from_millis(10))).unwrap();
    }
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn every_consuming_receive_waits_on_readiness_and_clears_it_after_a_short_read() {
    let (selector, mut worker, socket, mut peer) = setup();
    if selector.readiness.is_none() {
        return;
    }
    let never = Cancellation::never();
    let mut reader = ReadinessSocketStreamReader::<false>::new(&selector, &socket).unwrap();
    prime(&mut reader, &mut peer, &mut worker);
    let registration = reader.registration.as_ref().unwrap().clone();
    let direction = registration.direction(Interest::Readable);
    assert_eq!(direction.snapshot() & 1, 0);
    // Without a driver turn readiness stays clear, so an established receive
    // of any shape waits instead of reaching the socket, then clears
    // readiness after its short receive.
    let mut bytes = [0; 8];
    peer.write_all(b"abc").unwrap();
    {
        let mut vectors = [IoSliceMut::new(&mut bytes)];
        let mut reading = pin!(reader.read_vectored(&mut vectors, &never));
        assert!(block_on(poll_once(reading.as_mut())).is_none());
        assert_eq!(drive(reading, &mut worker).unwrap(), 3);
    }
    assert_eq!(&bytes[..3], b"abc");
    assert_eq!(direction.snapshot() & 1, 0);
    peer.write_all(b"defg").unwrap();
    {
        let mut vectors = [IoSliceMut::new(&mut bytes)];
        let mut reading = pin!(reader.read_vectored_with_flags(
            &mut vectors,
            SocketReceiveFlags::default(),
            &never
        ));
        assert!(block_on(poll_once(reading.as_mut())).is_none());
        assert_eq!(drive(reading, &mut worker).unwrap().bytes, 4);
    }
    assert_eq!(&bytes[..4], b"defg");
    assert_eq!(direction.snapshot() & 1, 0);
    peer.write_all(b"xyz").unwrap();
    {
        let mut reading = pin!(reader.read_owned_vectored(
            [vec![0; 2], vec![0; 4]],
            SocketReceiveFlags::default(),
            &never
        ));
        assert!(block_on(poll_once(reading.as_mut())).is_none());
        let (result, buffers) = drive(reading, &mut worker);
        assert_eq!(result.unwrap().bytes, 3);
        assert_eq!(buffers, [b"xy".to_vec(), b"z\0\0\0".to_vec()]);
    }
    assert_eq!(direction.snapshot() & 1, 0);

    // A full receive does not prove the queue drained, so it keeps readiness.
    peer.write_all(b"12345678").unwrap();
    await_readable(direction, &mut worker);
    {
        let (head, tail) = bytes.split_at_mut(4);
        let mut vectors = [IoSliceMut::new(head), IoSliceMut::new(tail)];
        assert_eq!(
            block_on(reader.read_vectored(&mut vectors, &never)).unwrap(),
            8
        );
    }
    assert_ne!(direction.snapshot() & 1, 0);
    {
        let mut vectors = [IoSliceMut::new(&mut bytes)];
        let mut reading = pin!(reader.read_vectored(&mut vectors, &never));
        assert!(block_on(poll_once(reading.as_mut())).is_none());
    }
    assert_eq!(direction.snapshot() & 1, 0);

    // A cancelled owned wait returns the sequence untouched.
    let cancellation = Cancellation::new();
    let mut reading = Box::pin(reader.read_owned_vectored(
        [vec![0x5a; 2], vec![0x5a; 4]],
        SocketReceiveFlags::default(),
        &cancellation,
    ));
    assert!(block_on(poll_once(&mut reading)).is_none());
    cancellation.cancel();
    let (result, buffers) = block_on(reading);
    assert!(matches!(
        result,
        Err(base_scheduler::OperationError::Cancelled(_))
    ));
    assert_eq!(buffers, [vec![0x5a; 2], vec![0x5a; 4]]);
    assert!(Arc::ptr_eq(
        reader.registration.as_ref().unwrap(),
        &registration
    ));
    peer.shutdown(std::net::Shutdown::Write).unwrap();
    assert_eq!(
        drive(
            reader.read_vectored(&mut [IoSliceMut::new(&mut bytes)], &never),
            &mut worker
        )
        .unwrap(),
        0
    );
    assert!(reader.eof);
}

// Wait until `count` bytes are queued on the socket without consuming them or
// touching the reader's readiness. Loopback delivery can trail a peer write,
// notably on macOS, so a syscall-first assertion must not race it.
#[cfg(any(target_os = "macos", target_os = "linux"))]
fn await_queued(socket: &NativeSocket, count: usize) {
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut bytes = [std::mem::MaybeUninit::<u8>::uninit(); 64];
    while !matches!(socket.get_ref().peek(&mut bytes), Ok(queued) if queued >= count) {
        assert!(Instant::now() < deadline, "input was not delivered");
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn peeks_reach_the_socket_first_and_keep_readiness() {
    let (selector, mut worker, socket, mut peer) = setup();
    if selector.readiness.is_none() {
        return;
    }
    let never = Cancellation::never();
    let peek = SocketReceiveFlags { peek: true };
    let mut reader = ReadinessSocketStreamReader::<false>::new(&selector, &socket).unwrap();
    prime(&mut reader, &mut peer, &mut worker);
    let registration = reader.registration.as_ref().unwrap().clone();
    let direction = registration.direction(Interest::Readable);
    assert_eq!(direction.snapshot() & 1, 0);
    let mut bytes = [0; 8];
    // A peek with nothing queued waits on the reader's registration.
    {
        let mut peeking = pin!(reader.read_into_with_flags(&mut bytes, peek, &never));
        assert!(block_on(poll_once(peeking.as_mut())).is_none());
        peer.write_all(b"ab").unwrap();
        assert_eq!(drive(peeking, &mut worker).unwrap(), 2);
    }
    // A short peek consumed nothing, so it keeps observed readiness.
    assert_ne!(direction.snapshot() & 1, 0);
    assert_eq!(block_on(reader.read_into(&mut bytes, &never)).unwrap(), 2);
    assert_eq!(&bytes[..2], b"ab");
    assert_eq!(direction.snapshot() & 1, 0);
    // An established peek still reaches the socket while readiness is clear.
    peer.write_all(b"cd").unwrap();
    await_queued(&socket, 2);
    {
        let mut vectors = [IoSliceMut::new(&mut bytes)];
        let mut peeking = pin!(reader.read_vectored_with_flags(&mut vectors, peek, &never));
        assert_eq!(
            block_on(poll_once(peeking.as_mut()))
                .unwrap()
                .unwrap()
                .bytes,
            2
        );
    }
    let (result, buffers) = block_on(reader.read_owned_vectored([vec![0; 8]], peek, &never));
    assert_eq!(result.unwrap().bytes, 2);
    assert_eq!(&buffers[0][..2], b"cd");
    assert_eq!(direction.snapshot() & 1, 0);
    assert_eq!(
        drive(reader.read_into(&mut bytes, &never), &mut worker).unwrap(),
        2
    );
    // A peek of nothing at the peer's shutdown leaves EOF to the consuming
    // receive, which records it.
    peer.shutdown(std::net::Shutdown::Write).unwrap();
    assert_eq!(
        drive(
            reader.read_into_with_flags(&mut bytes, peek, &never),
            &mut worker
        )
        .unwrap(),
        0
    );
    assert!(!reader.eof);
    let (result, _) = block_on(reader.read_owned_vectored([vec![0; 8]], peek, &never));
    assert_eq!(result.unwrap().bytes, 0);
    assert!(!reader.eof);
    // The consuming receive waits for the driver to publish the EOF the peek
    // already saw.
    assert_eq!(
        drive(
            reader.read_vectored_with_flags(
                &mut [IoSliceMut::new(&mut bytes)],
                SocketReceiveFlags::default(),
                &never
            ),
            &mut worker
        )
        .unwrap()
        .bytes,
        0
    );
    assert!(reader.eof);
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn a_waiting_peek_observes_driver_closure() {
    let (selector, mut worker, socket, mut peer) = setup();
    if selector.readiness.is_none() {
        return;
    }
    let never = Cancellation::never();
    let mut reader = ReadinessSocketStreamReader::<false>::new(&selector, &socket).unwrap();
    prime(&mut reader, &mut peer, &mut worker);
    let mut bytes = [0; 8];
    let mut peeking = Box::pin(reader.read_into_with_flags(
        &mut bytes,
        SocketReceiveFlags { peek: true },
        &never,
    ));
    assert!(block_on(poll_once(&mut peeking)).is_none());
    selector.close();
    assert_eq!(
        block_on(peeking).unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn owned_vectored_receives_record_eof() {
    let (selector, mut worker, socket, peer) = setup();
    if selector.readiness.is_none() {
        return;
    }
    let never = Cancellation::never();
    let mut reader = ReadinessSocketStreamReader::<false>::new(&selector, &socket).unwrap();
    peer.shutdown(std::net::Shutdown::Write).unwrap();
    let (result, _) = drive(
        reader.read_owned_vectored([vec![0; 8]], SocketReceiveFlags::default(), &never),
        &mut worker,
    );
    assert_eq!(result.unwrap().bytes, 0);
    assert!(reader.eof);
}

#[cfg(unix)]
#[test]
fn pooled_reads_release_their_buffer_while_waiting_on_the_bound_registration() {
    let (selector, mut worker, socket, mut peer) = setup();
    let Some(group) = selector.readiness.clone() else {
        return;
    };
    let never = Cancellation::never();
    let pool = selector.buffer_pool(BufferPoolOptions::new(1, 8)).unwrap();
    let mut reader = ReadinessSocketStreamReader::<false>::new(&selector, &socket)
        .unwrap()
        .with_pool(pool.clone());
    {
        let mut reading = pin!(reader.read(&never));
        assert!(block_on(poll_once(reading.as_mut())).is_none());
        // The only slot is free while the read waits.
        drop(block_on(poll_once(pool.acquire(&never))).unwrap().unwrap());
        peer.write_all(b"one").unwrap();
        let chunk = drive(reading, &mut worker).unwrap().unwrap();
        assert_eq!(chunk.as_ref(), b"one");
    }
    assert!(Arc::ptr_eq(
        reader.registration.as_ref().unwrap(),
        &socket.registrations.existing(&group).unwrap()
    ));
    // A short pooled receive clears readiness, so the next read waits before
    // taking a slot, even with input already queued.
    let registration = reader.registration.clone().unwrap();
    let direction = registration.direction(Interest::Readable);
    assert_eq!(direction.snapshot() & 1, 0);
    peer.write_all(b"two").unwrap();
    {
        let mut reading = pin!(reader.read(&never));
        assert!(block_on(poll_once(reading.as_mut())).is_none());
        drop(block_on(poll_once(pool.acquire(&never))).unwrap().unwrap());
        assert_eq!(
            drive(reading, &mut worker).unwrap().unwrap().as_ref(),
            b"two"
        );
    }
    // Cancellation ends that wait.
    let cancellation = Cancellation::new();
    {
        let mut reading = pin!(reader.read(&cancellation));
        assert!(block_on(poll_once(reading.as_mut())).is_none());
        cancellation.cancel();
        assert!(matches!(
            block_on(reading),
            Err(base_scheduler::OperationError::Cancelled(_))
        ));
    }
    // A spurious notification takes a slot, receives nothing and returns it
    // before waiting again.
    direction.publish();
    let cancellation = Cancellation::new();
    {
        let mut reading = pin!(reader.read(&cancellation));
        assert!(block_on(poll_once(reading.as_mut())).is_none());
        assert_eq!(direction.snapshot() & 1, 0);
        drop(block_on(poll_once(pool.acquire(&never))).unwrap().unwrap());
        cancellation.cancel();
        assert!(matches!(
            block_on(reading),
            Err(base_scheduler::OperationError::Cancelled(_))
        ));
    }
    // Cancellation also ends a wait for a pooled slot.
    direction.publish();
    let buffer = block_on(pool.acquire(&never)).unwrap();
    let cancellation = Cancellation::new();
    {
        let mut reading = pin!(reader.read(&cancellation));
        assert!(block_on(poll_once(reading.as_mut())).is_none());
        cancellation.cancel();
        assert!(matches!(
            block_on(reading),
            Err(base_scheduler::OperationError::Cancelled(_))
        ));
    }
    drop(buffer);
    peer.shutdown(std::net::Shutdown::Write).unwrap();
    assert!(drive(reader.read(&never), &mut worker).unwrap().is_none());
    assert!(reader.eof);
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn a_readability_event_during_a_short_read_is_not_erased() {
    let (selector, mut worker, socket, mut peer) = setup();
    if selector.readiness.is_none() {
        return;
    }
    let never = Cancellation::never();
    let mut reader = ReadinessSocketStreamReader::<false>::new(&selector, &socket).unwrap();
    prime(&mut reader, &mut peer, &mut worker);
    let registration = reader.registration.as_ref().unwrap().clone();
    let direction = registration.direction(Interest::Readable);
    peer.write_all(b"a").unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while direction.snapshot() & 1 == 0 {
        assert!(Instant::now() < deadline);
        worker.turn(Some(Duration::from_millis(10))).unwrap();
    }
    let mut buffer = [0; 8];
    let count = block_on(reader.read_with(buffer.len(), &never, |socket| {
        let result = socket_io::recv_poll(socket, &mut buffer, SocketReceiveFlags::default());
        // Model delivery of the new edge between recv and its readiness clear.
        peer.write_all(b"b").unwrap();
        direction.publish();
        result
    }))
    .unwrap();
    assert_eq!(count, 1);
    assert_eq!(buffer[0], b'a');
    assert_ne!(direction.snapshot() & 1, 0);
    assert_eq!(
        drive(reader.read_into(&mut buffer, &never), &mut worker).unwrap(),
        1
    );
    assert_eq!(buffer[0], b'b');
    assert_eq!(direction.snapshot() & 1, 0);
}

#[test]
fn cancellation_shutdown_and_immediate_errors_preserve_stream_state() {
    let (selector, mut worker, socket, mut peer) = setup();
    if selector.readiness.is_none() {
        return;
    }
    let mut reader = ReadinessSocketStreamReader::<false>::new(&selector, &socket).unwrap();
    let cancellation = Cancellation::new();
    let mut buffer = [0x5a; 8];
    {
        let mut reading = Box::pin(reader.read_into(&mut buffer, &cancellation));
        assert!(block_on(poll_once(&mut reading)).is_none());
        cancellation.cancel();
        assert!(matches!(
            block_on(reading),
            Err(base_scheduler::OperationError::Cancelled(_))
        ));
    }
    assert_eq!(buffer, [0x5a; 8]);
    assert!(!reader.established);
    prime(&mut reader, &mut peer, &mut worker);
    // A terminal syscall error is returned without another readiness wait.
    reader
        .registration
        .as_ref()
        .unwrap()
        .direction(Interest::Readable)
        .publish();
    assert_eq!(
        block_on(reader.read_with(8, &Cancellation::never(), |_| Err(
            io::ErrorKind::PermissionDenied.into()
        )))
        .unwrap_err()
        .kind(),
        io::ErrorKind::PermissionDenied
    );
    reader
        .registration
        .as_ref()
        .unwrap()
        .direction(Interest::Readable)
        .clear(
            reader
                .registration
                .as_ref()
                .unwrap()
                .direction(Interest::Readable)
                .snapshot(),
        );
    let never = Cancellation::never();
    // A pending established read receives once after the next publication.
    let registration = Arc::clone(reader.registration.as_ref().unwrap());
    let direction = registration.direction(Interest::Readable);
    let mut calls = 0;
    {
        let mut reading = Box::pin(reader.read_with(8, &never, |_| {
            calls += 1;
            Ok(3)
        }));
        assert!(block_on(poll_once(&mut reading)).is_none());
        direction.publish();
        assert_eq!(block_on(reading).unwrap(), 3);
    }
    assert_eq!(calls, 1);
    // A publication after the receive's readiness check completes its wait immediately.
    direction.clear(direction.snapshot());
    let racing = Arc::clone(&registration);
    BEFORE_WAIT.set(Some(Box::new(move || {
        racing.direction(Interest::Readable).publish();
    })));
    assert_eq!(
        block_on(poll_once(reader.read_with(8, &never, |_| Ok(2))))
            .unwrap()
            .unwrap(),
        2
    );
    direction.clear(direction.snapshot());
    let mut reading = Box::pin(reader.read_into(&mut buffer, &never));
    assert!(block_on(poll_once(&mut reading)).is_none());
    selector.close();
    assert_eq!(
        block_on(reading).unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
    // Later established reads observe the closed scheduler before waiting.
    assert_eq!(
        block_on(reader.read_into(&mut buffer, &never))
            .unwrap_err()
            .kind(),
        io::ErrorKind::BrokenPipe
    );

    let (selector, _worker, socket, _peer) = setup();
    let mut reader = ReadinessSocketStreamReader::<false>::new(&selector, &socket).unwrap();
    // Closure between the initial attempt and lazy registration is propagated.
    let error = block_on(reader.read_with(8, &never, |_| {
        selector.close();
        Err(io::ErrorKind::WouldBlock.into())
    }))
    .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);

    let (selector, _worker, _socket, _peer) = setup();
    let socket = NativeSocket::new(
        socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap(),
    )
    .unwrap();
    let mut reader = ReadinessSocketStreamReader::<false>::new(&selector, &socket).unwrap();
    assert!(block_on(reader.read_into(&mut buffer, &never)).is_err());
    assert!(reader.registration.is_none());
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn data_and_peer_eof_in_one_event_leave_eof_immediately_readable() {
    for shutdown in [std::net::Shutdown::Write, std::net::Shutdown::Both] {
        let (selector, mut worker, socket, mut peer) = setup();
        let never = Cancellation::never();
        let mut reader = ReadinessSocketStreamReader::<false>::new(&selector, &socket).unwrap();
        prime(&mut reader, &mut peer, &mut worker);
        let registration = reader.registration.as_ref().unwrap().clone();
        let direction = registration.direction(Interest::Readable);
        peer.write_all(b"bye").unwrap();
        peer.shutdown(shutdown).unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        while direction.snapshot() & 2 == 0 {
            assert!(Instant::now() < deadline, "peer EOF was not delivered");
            worker.turn(Some(Duration::from_millis(10))).unwrap();
        }
        let mut buffer = [0; 8];
        assert_eq!(block_on(reader.read_into(&mut buffer, &never)).unwrap(), 3);
        assert_eq!(&buffer[..3], b"bye");
        // The same event also reported EOF; no new edge is required to read it.
        assert_eq!(direction.snapshot() & 3, 3);
        let mut reading = pin!(reader.read_into(&mut buffer, &never));
        assert_eq!(block_on(poll_once(reading.as_mut())).unwrap().unwrap(), 0);
    }
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn urgent_boundaries_keep_trailing_bytes_ready_even_if_an_alias_consumes_urgent_data() {
    for consume_urgent in [false, true] {
        let (selector, mut worker, socket, mut peer) = setup();
        let never = Cancellation::never();
        let mut reader = ReadinessSocketStreamReader::<true>::new(&selector, &socket).unwrap();
        prime(&mut reader, &mut peer, &mut worker);
        let registration = reader.registration.as_ref().unwrap().clone();
        let direction = registration.direction(Interest::Readable);
        peer.write_all(b"before").unwrap();
        assert_eq!(
            socket2::SockRef::from(&peer)
                .send_with_flags(b"!", libc::MSG_OOB)
                .unwrap(),
            1
        );
        peer.write_all(b"after").unwrap();
        // Capture one event only after all three loopback segments have arrived.
        std::thread::sleep(Duration::from_millis(10));
        if consume_urgent {
            let mut urgent = [std::mem::MaybeUninit::<u8>::uninit(); 1];
            assert_eq!(
                socket
                    .get_ref()
                    .recv_with_flags(&mut urgent, libc::MSG_OOB | libc::MSG_DONTWAIT)
                    .unwrap(),
                1
            );
        }
        let deadline = Instant::now() + Duration::from_secs(3);
        while direction.snapshot() & 1 == 0 {
            assert!(Instant::now() < deadline);
            worker.turn(Some(Duration::from_millis(10))).unwrap();
        }
        let mut buffer = [0; 64];
        assert_eq!(block_on(reader.read_into(&mut buffer, &never)).unwrap(), 6);
        assert_eq!(&buffer[..6], b"before");
        // A short read at the urgent mark consumed fewer bytes than kqueue
        // reported. Keep readiness so the queued suffix needs no new peer write.
        assert_ne!(direction.snapshot() & 1, 0);
        {
            let mut reading = pin!(reader.read_into(&mut buffer, &never));
            assert_eq!(block_on(poll_once(reading.as_mut())).unwrap().unwrap(), 5);
        }
        assert_eq!(&buffer[..5], b"after");
    }
}

#[cfg(target_os = "linux")]
#[test]
fn default_reader_rejects_urgent_data_and_opt_in_preserves_the_live_reader() {
    let (selector, mut worker, socket, mut peer) = setup();
    let never = Cancellation::never();
    let mut reader = selector.socket_stream_reader(&socket).unwrap();
    let mut buffer = [0; 64];
    {
        let mut reading = Box::pin(reader.read_into(&mut buffer, &never));
        assert!(block_on(poll_once(&mut reading)).is_none());
        peer.write_all(b"x").unwrap();
        assert_eq!(drive(reading, &mut worker).unwrap(), 1);
    }
    peer.write_all(b"before").unwrap();
    socket2::SockRef::from(&peer)
        .send_with_flags(b"!", libc::MSG_OOB)
        .unwrap();
    peer.write_all(b"after").unwrap();
    std::thread::sleep(Duration::from_millis(10));
    assert_eq!(
        drive(reader.read_into(&mut buffer, &never), &mut worker)
            .unwrap_err()
            .kind(),
        io::ErrorKind::Unsupported
    );
    // Each rejection completes its read at once, so it spends a unit: a task that keeps reading gives way.
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    let completed = base_scheduler::budget::budget(|| {
        (0..4 * base_scheduler::budget::BUDGET_COUNT).position(|_| {
            pin!(reader.read_into(&mut buffer, &never))
                .poll(&mut context)
                .is_pending()
        })
    });
    assert_eq!(
        completed,
        Some(base_scheduler::budget::BUDGET_COUNT as usize)
    );
    // Changing the specialization keeps registration and unread normal bytes.
    let mut reader = reader.with_oob_support::<true>();
    assert_eq!(
        drive(reader.read_into(&mut buffer, &never), &mut worker).unwrap(),
        6
    );
    assert_eq!(&buffer[..6], b"before");
    assert_eq!(
        drive(reader.read_into(&mut buffer, &never), &mut worker).unwrap(),
        5
    );
    assert_eq!(&buffer[..5], b"after");
    peer.shutdown(std::net::Shutdown::Write).unwrap();
    assert_eq!(
        drive(reader.read_into(&mut buffer, &never), &mut worker).unwrap(),
        0
    );
    let mut reader = reader.with_oob_support::<false>();
    assert_eq!(block_on(reader.read_into(&mut buffer, &never)).unwrap(), 0);
    block_on(reader.close()).unwrap();
    let mut reader = reader.with_oob_support::<true>();
    assert_eq!(
        block_on(reader.read_into(&mut buffer, &never))
            .unwrap_err()
            .kind(),
        io::ErrorKind::BrokenPipe
    );
}

#[test]
fn compile_time_options_preserve_the_pool_eof_and_closed_state() {
    let (selector, mut worker, socket, mut peer) = setup();
    let never = Cancellation::never();
    let pool = selector.buffer_pool(BufferPoolOptions::new(1, 8)).unwrap();
    let buffer = block_on(pool.acquire(&never)).unwrap();
    let reader = selector
        .socket_stream_reader_with_pool(&socket, pool)
        .unwrap();
    let mut reader = reader.with_oob_support::<true>();
    {
        let mut reading = pin!(reader.read(&never));
        assert!(block_on(poll_once(reading.as_mut())).is_none());
    }
    drop(buffer);
    peer.write_all(b"one").unwrap();
    let chunk = drive(reader.read(&never), &mut worker).unwrap().unwrap();
    assert_eq!(chunk.as_ref(), b"one");
    drop(chunk);
    let mut reader = reader.with_oob_support::<false>();
    peer.shutdown(std::net::Shutdown::Write).unwrap();
    assert!(drive(reader.read(&never), &mut worker).unwrap().is_none());
    let mut reader = reader.with_oob_support::<true>();
    assert_eq!(block_on(reader.read_into(&mut [0; 8], &never)).unwrap(), 0);
    block_on(reader.close()).unwrap();
    let mut reader = reader.with_oob_support::<false>();
    assert_eq!(
        block_on(reader.read_into(&mut [0; 8], &never))
            .unwrap_err()
            .kind(),
        io::ErrorKind::BrokenPipe
    );
}

#[cfg(target_os = "linux")]
#[test]
fn every_consuming_receive_rejects_urgent_data_but_peeks_and_opt_in_readers_continue() {
    let (selector, mut worker, socket, mut peer) = setup();
    if selector.readiness.is_none() {
        return;
    }
    let never = Cancellation::never();
    let pool = selector.buffer_pool(BufferPoolOptions::new(1, 64)).unwrap();
    let mut reader = ReadinessSocketStreamReader::<false>::new(&selector, &socket)
        .unwrap()
        .with_pool(pool);
    prime(&mut reader, &mut peer, &mut worker);
    let registration = reader.registration.clone().unwrap();
    let direction = registration.direction(Interest::Readable);
    peer.write_all(b"before").unwrap();
    socket2::SockRef::from(&peer)
        .send_with_flags(b"!", libc::MSG_OOB)
        .unwrap();
    peer.write_all(b"after").unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while direction.snapshot() & 4 == 0 {
        assert!(
            Instant::now() < deadline,
            "the urgent condition was not delivered"
        );
        worker.turn(Some(Duration::from_millis(10))).unwrap();
    }
    let unsupported = |error: base_scheduler::OperationError| {
        assert_eq!(error.kind(), io::ErrorKind::Unsupported);
    };
    let mut bytes = [0; 64];
    unsupported(
        block_on(reader.read_vectored(&mut [IoSliceMut::new(&mut bytes)], &never)).unwrap_err(),
    );
    unsupported(
        block_on(reader.read_into_with_flags(&mut bytes, SocketReceiveFlags::default(), &never))
            .unwrap_err(),
    );
    let (result, buffers) = block_on(reader.read_owned_vectored(
        [vec![0x5a; 64]],
        SocketReceiveFlags::default(),
        &never,
    ));
    unsupported(result.unwrap_err());
    assert_eq!(buffers, [vec![0x5a; 64]]);
    unsupported(block_on(reader.read(&never)).unwrap_err());
    // A peek consumes nothing and leaves urgent data to later reads.
    let peek = SocketReceiveFlags { peek: true };
    assert_eq!(
        block_on(reader.read_into_with_flags(&mut bytes, peek, &never)).unwrap(),
        6
    );
    assert_eq!(&bytes[..6], b"before");
    // An opt-in reader reads across the mark and keeps readiness after
    // each short receive.
    let mut reader = reader.with_oob_support::<true>();
    assert_eq!(
        block_on(reader.read_vectored(&mut [IoSliceMut::new(&mut bytes)], &never)).unwrap(),
        6
    );
    assert_eq!(&bytes[..6], b"before");
    assert_ne!(direction.snapshot() & 1, 0);
    let chunk = block_on(reader.read(&never)).unwrap().unwrap();
    assert_eq!(chunk.as_ref(), b"after");
    assert_ne!(direction.snapshot() & 1, 0);
}

#[cfg(target_os = "linux")]
#[test]
fn default_owned_reads_reject_urgent_data_like_borrowed_reads() {
    let (selector, mut worker, socket, mut peer) = setup();
    if selector.readiness.is_none() {
        return;
    }
    let never = Cancellation::never();
    let mut reader = ReadinessSocketStreamReader::<false>::new(&selector, &socket).unwrap();
    let mut reading = Box::pin(reader.read_owned(vec![0; 64], &never));
    assert!(block_on(poll_once(&mut reading)).is_none());
    peer.write_all(b"x").unwrap();
    assert_eq!(drive(reading, &mut worker).0.unwrap(), 1);
    peer.write_all(b"before").unwrap();
    socket2::SockRef::from(&peer)
        .send_with_flags(b"!", libc::MSG_OOB)
        .unwrap();
    std::thread::sleep(Duration::from_millis(10));
    // The owner comes back with the rejection.
    let (result, buffer) = drive(reader.read_owned(vec![0x5a; 64], &never), &mut worker);
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::Unsupported);
    assert_eq!(buffer.len(), 64);
}

// A worker-driven selector is the path that caches readiness and clears it
// after a short read, so a read that fills its whole window must not count as
// short, or the input still queued behind it would wait for readiness that
// never comes.
#[test]
fn long_scatters_keep_readiness_after_filling_their_window() {
    let (selector, drivers) =
        ReadinessSelector::with_workers(SelectorOptions::default(), 1).unwrap();
    let mut worker = drivers.into_iter().next().unwrap().enter();
    drive(
        async {
            let (sender, receiver) = base_scheduler_conformance::socket::stream_pair(
                &selector,
                base_scheduler::SocketDomain::Ipv4,
            )
            .await;
            base_scheduler_conformance::socket_stream_writing::long_scatters(
                &selector, &sender, &receiver,
            )
            .await;
            base_scheduler::SocketClose::socket_close(&selector, sender)
                .await
                .unwrap();
            base_scheduler::SocketClose::socket_close(&selector, receiver)
                .await
                .unwrap();
        },
        &mut worker,
    );
}

// A socket outlives the task which last waited on it, as in a pool: the
// task's allocation, which its waker keeps alive, is freed once it finishes,
// whether its last read completed or was abandoned while waiting.
#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn a_finished_task_s_waker_is_released_while_its_socket_stays_open() {
    use std::task::{Context, Poll, Wake, Waker};
    #[derive(Default)]
    struct Task(AtomicUsize);
    impl Wake for Task {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    for abandoned in [false, true] {
        let (selector, mut worker, socket, mut peer) = setup();
        if selector.readiness.is_none() {
            return;
        }
        let task = Arc::new(Task::default());
        let waker = Waker::from(Arc::clone(&task));
        let mut cx = Context::from_waker(&waker);
        let never = Cancellation::never();
        let mut reader = ReadinessSocketStreamReader::<false>::new(&selector, &socket).unwrap();
        let mut buffer = [0; 8];
        let mut reading = Box::pin(reader.read_into(&mut buffer, &never));
        assert!(reading.as_mut().poll(&mut cx).is_pending());
        if !abandoned {
            peer.write_all(b"x").unwrap();
            let deadline = Instant::now() + Duration::from_secs(3);
            loop {
                worker.turn(Some(Duration::from_millis(10))).unwrap();
                if let Poll::Ready(result) = reading.as_mut().poll(&mut cx) {
                    assert_eq!(result.unwrap(), 1);
                    break;
                }
                assert!(Instant::now() < deadline, "stream read stalled");
            }
        }
        drop(reading);
        drop(reader);
        drop(waker);
        // A spurious edge, whose receive would block, can wake the read again
        // before it completes.
        let wakes = task.0.load(Ordering::Relaxed);
        assert!(if abandoned { wakes == 0 } else { wakes >= 1 });
        let released = Arc::downgrade(&task);
        drop(task);
        assert!(
            released.upgrade().is_none(),
            "the open socket keeps a finished task alive (abandoned: {abandoned})"
        );
        drop(socket);
    }
}

// A registered reader's peek, whose first attempt is made inline, fails its checks before any attempt, and a wake
// without data makes its retry would block and wait again.
#[cfg(unix)]
#[test]
fn registered_peeks_check_first_and_retry_after_a_wake_without_data() {
    let (selector, mut worker, socket, mut peer) = setup();
    if selector.readiness.is_none() {
        return;
    }
    let mut reader = ReadinessSocketStreamReader::<false>::new(&selector, &socket).unwrap();
    prime(&mut reader, &mut peer, &mut worker);
    let registration = std::sync::Arc::clone(reader.registration.as_ref().unwrap());
    let peek = SocketReceiveFlags { peek: true };
    let mut bytes = [0; 8];
    let cancelled = Cancellation::new();
    cancelled.cancel();
    assert!(matches!(
        block_on(reader.read_into_with_flags(&mut bytes, peek, &cancelled)),
        Err(base_scheduler::OperationError::Cancelled(_))
    ));
    let never = Cancellation::never();
    let mut peeking = Box::pin(reader.read_into_with_flags(&mut bytes, peek, &never));
    assert!(block_on(poll_once(&mut peeking)).is_none());
    registration.direction(Interest::Readable).publish();
    assert!(block_on(poll_once(&mut peeking)).is_none());
    peer.write_all(b"y").unwrap();
    assert_eq!(drive(peeking, &mut worker).unwrap(), 1);
}
