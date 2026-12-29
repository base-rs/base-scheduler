// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::super::tests::set_option;
use super::*;
use base_scheduler_selector::{SelectorDriver, SelectorWorker};
use futures_lite::future::{block_on, poll_once};
use std::{
    io::Write,
    net::{TcpListener, TcpStream},
    pin::Pin,
    sync::atomic::AtomicUsize,
    task::Context,
    time::Instant,
};

thread_local! {
    /// Whether this thread's ring receives complete with `EAGAIN` when nothing is queued, as Linux 7.0 completes them in some states, rather than as the running kernel does.
    static WOULD_BLOCK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Ring receives on this thread that completed with `EAGAIN`.
    static WOULD_BLOCK_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// A ring receive's flags: one that stands in for Linux 7.0 never waits, so that it completes with `EAGAIN` when nothing is queued.
pub(super) fn ring_receive_flags() -> libc::c_int {
    if WOULD_BLOCK.get() {
        libc::MSG_DONTWAIT
    } else {
        0
    }
}

/// Count a ring receive's `EAGAIN` completion.
pub(super) fn ring_completion(result: &io::Result<usize>) {
    if matches!(result, Err(error) if error.kind() == io::ErrorKind::WouldBlock) {
        WOULD_BLOCK_COUNT.set(WOULD_BLOCK_COUNT.get() + 1);
    }
}

fn sockets(selector: &IoUringSelector) -> (NativeSocket, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    (
        selector
            .register_socket(listener.accept().unwrap().0)
            .unwrap(),
        peer,
    )
}

fn drive<F: Future>(
    worker: &mut impl SelectorWorker,
    context: &mut Context<'_>,
    mut future: Pin<&mut F>,
) -> F::Output {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Poll::Ready(result) = future.as_mut().poll(context) {
            return result;
        }
        assert!(Instant::now() < deadline);
        worker.turn(Some(Duration::ZERO)).unwrap();
    }
}

#[test]
fn repeated_owned_reads_reuse_request_and_completion_storage_without_allocations() {
    let (selector, driver) = IoUringSelector::new(IoUringOptions {
        entries: 8,
        request_count_limit: 8,
        ..Default::default()
    })
    .unwrap();
    let (socket, mut peer) = sockets(&selector);
    let mut worker = driver.enter();
    let wake = worker.waker();
    let mut context = Context::from_waker(&wake);
    let never = Cancellation::never();
    let mut reader = selector.socket_stream_reader(&socket).unwrap();
    let mut buffer = Some(vec![0; 64]);
    for iteration in 0..34 {
        let counts = allocation_counter::measure(|| {
            peer.write_all(b"x").unwrap();
            let mut reading = pin!(reader.read_owned(buffer.take().unwrap(), &never));
            let (result, returned) = drive(&mut worker, &mut context, reading.as_mut());
            assert_eq!(result.unwrap(), 1);
            assert_eq!(returned[0], b'x');
            buffer = Some(returned);
        });
        if iteration >= 2 {
            assert_eq!(counts.count_total, 0);
        }
    }
    drive(&mut worker, &mut context, pin!(reader.close())).unwrap();
}

#[test]
fn cached_reads_release_replaced_sockets_and_the_final_socket_on_drop() {
    let (selector, driver) = IoUringSelector::new(Default::default()).unwrap();
    let mut worker = driver.enter();
    let wake = worker.waker();
    let mut context = Context::from_waker(&wake);
    let never = Cancellation::never();
    let mut state = State::default();
    let mut previous = None;
    for byte in [1, 2] {
        let (native, mut peer) = sockets(&selector);
        let socket = native.retain_socket();
        let weak = Arc::downgrade(&socket);
        drop(native);
        peer.write_all(&[byte]).unwrap();
        let (result, buffer) = drive(
            &mut worker,
            &mut context,
            pin!(state.read(&selector, &socket, vec![0; 16], &never)),
        );
        assert_eq!(result.unwrap(), 1);
        assert_eq!(buffer[0], byte);
        drop(socket);
        assert!(weak.upgrade().is_some());
        if let Some(previous) = previous {
            assert!(std::sync::Weak::upgrade(&previous).is_none());
        }
        previous = Some(weak);
    }
    drop(state);
    assert!(previous.unwrap().upgrade().is_none());
}

#[test]
fn abandoned_cached_reads_retain_the_socket_until_request_retirement() {
    let (selector, driver) = IoUringSelector::new(Default::default()).unwrap();
    let (native, mut peer) = sockets(&selector);
    let socket = native.retain_socket();
    let weak = Arc::downgrade(&socket);
    drop(native);
    let mut worker = driver.enter();
    let wake = worker.waker();
    let mut context = Context::from_waker(&wake);
    let never = Cancellation::never();
    let mut state = State::default();
    peer.write_all(b"x").unwrap();
    let (result, buffer) = drive(
        &mut worker,
        &mut context,
        pin!(state.read(&selector, &socket, vec![0; 16], &never)),
    );
    assert_eq!(result.unwrap(), 1);
    {
        let mut reading = pin!(state.read(&selector, &socket, buffer, &never));
        assert!(reading.as_mut().poll(&mut context).is_pending());
    }
    drop(state);
    drop(socket);
    assert!(weak.upgrade().is_some());
    let deadline = Instant::now() + Duration::from_secs(10);
    while selector.controllers[0]
        .capacity
        .state
        .load(Ordering::Acquire)
        != 0
    {
        assert!(Instant::now() < deadline);
        worker.turn(Some(Duration::ZERO)).unwrap();
    }
    assert!(weak.upgrade().is_none());
}

#[test]
fn prepared_receives_do_not_invoke_buffer_callbacks_on_the_ring_owner() {
    struct ObservedBuffer {
        bytes: Box<[u8]>,
        accesses: Arc<AtomicUsize>,
    }
    impl AsRef<[u8]> for ObservedBuffer {
        fn as_ref(&self) -> &[u8] {
            self.accesses.fetch_add(1, Ordering::Relaxed);
            &self.bytes
        }
    }
    impl AsMut<[u8]> for ObservedBuffer {
        fn as_mut(&mut self) -> &mut [u8] {
            self.accesses.fetch_add(1, Ordering::Relaxed);
            &mut self.bytes
        }
    }
    // SAFETY: The exclusive Box owner retains one initialized allocation and range across moves.
    unsafe impl IoBuf for ObservedBuffer {}
    unsafe impl IoBufMut for ObservedBuffer {}

    let (selector, driver) = IoUringSelector::new(Default::default()).unwrap();
    let (socket, mut peer) = sockets(&selector);
    let mut worker = driver.enter();
    let wake = worker.waker();
    let mut context = Context::from_waker(&wake);
    let never = Cancellation::never();
    let mut reader = selector.socket_stream_reader(&socket).unwrap();
    let accesses = Arc::new(AtomicUsize::new(0));
    let mut returned = Vec::new();
    for byte in [5, 7] {
        let buffer = ObservedBuffer {
            bytes: vec![0; 16].into_boxed_slice(),
            accesses: Arc::clone(&accesses),
        };
        let pointer = buffer.bytes.as_ptr();
        let (result, buffer) = {
            let mut reading = pin!(reader.read_owned(buffer, &never));
            assert!(reading.as_mut().poll(&mut context).is_pending());
            let before_entry = accesses.load(Ordering::Relaxed);
            peer.write_all(&[byte]).unwrap();
            let result = drive(&mut worker, &mut context, reading.as_mut());
            assert_eq!(accesses.load(Ordering::Relaxed), before_entry);
            result
        };
        assert_eq!(result.unwrap(), 1);
        assert_eq!(buffer.bytes.as_ptr(), pointer);
        assert_eq!(buffer.bytes[0], byte);
        assert_eq!(buffer.bytes[1..], [0; 15]);
        // Retain the first buffer so the cached request must target a distinct allocation on its next use.
        returned.push(buffer);
    }
    drive(&mut worker, &mut context, pin!(reader.close())).unwrap();
}

#[test]
fn abandoning_receive_retires_its_owner_and_allows_a_different_buffer_type() {
    let (selector, driver) = IoUringSelector::new(Default::default()).unwrap();
    let (socket, mut peer) = sockets(&selector);
    let mut worker = driver.enter();
    let wake = worker.waker();
    let mut context = Context::from_waker(&wake);
    let never = Cancellation::never();
    let mut reader = selector.socket_stream_reader(&socket).unwrap();
    {
        let mut reading = pin!(reader.read_owned(vec![0; 16], &never));
        assert!(reading.as_mut().poll(&mut context).is_pending());
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while selector.controllers[0]
        .capacity
        .state
        .load(Ordering::Acquire)
        != 0
    {
        assert!(Instant::now() < deadline);
        worker.turn(Some(Duration::ZERO)).unwrap();
    }
    peer.write_all(b"ready").unwrap();
    let (result, buffer) = drive(
        &mut worker,
        &mut context,
        pin!(reader.read_owned(vec![0; 16].into_boxed_slice(), &never)),
    );
    assert_eq!(result.unwrap(), 5);
    assert_eq!(&buffer[..5], b"ready");
    peer.write_all(b"again").unwrap();
    let (result, buffer) = drive(
        &mut worker,
        &mut context,
        pin!(reader.read_owned(vec![0; 16], &never)),
    );
    assert_eq!(result.unwrap(), 5);
    assert_eq!(&buffer[..5], b"again");
    drive(&mut worker, &mut context, pin!(reader.close())).unwrap();
}

#[test]
fn cancellation_retires_the_original_receive_and_returns_its_buffer() {
    let (selector, driver) = IoUringSelector::new(Default::default()).unwrap();
    let (socket, mut peer) = sockets(&selector);
    let mut worker = driver.enter();
    let wake = worker.waker();
    let mut context = Context::from_waker(&wake);
    let cancellation = Cancellation::new();
    let mut reader = selector.socket_stream_reader(&socket).unwrap();
    {
        let mut reading = pin!(reader.read_owned(vec![7; 16], &cancellation));
        assert!(reading.as_mut().poll(&mut context).is_pending());
        worker.turn(Some(Duration::ZERO)).unwrap();
        cancellation.cancel();
        let (result, buffer) = drive(&mut worker, &mut context, reading.as_mut());
        assert!(matches!(result, Err(OperationError::Cancelled(_))));
        assert_eq!(buffer, [7; 16]);
    }
    peer.write_all(b"next").unwrap();
    let (result, buffer) = drive(
        &mut worker,
        &mut context,
        pin!(reader.read_owned(vec![0; 16], &Cancellation::never())),
    );
    assert_eq!(result.unwrap(), 4);
    assert_eq!(&buffer[..4], b"next");
    drive(&mut worker, &mut context, pin!(reader.close())).unwrap();
}

#[test]
fn unpublished_receive_is_rejected_when_its_driver_disappears() {
    let (selector, driver) = IoUringSelector::new(Default::default()).unwrap();
    let (socket, _peer) = sockets(&selector);
    let never = Cancellation::never();
    let mut reader = selector.socket_stream_reader(&socket).unwrap();
    let mut reading = Box::pin(reader.read_owned(vec![7; 16], &never));
    assert!(block_on(poll_once(&mut reading)).is_none());
    drop(driver);
    let (result, buffer) = block_on(reading);
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    assert_eq!(buffer, [7; 16]);
    block_on(reader.close()).unwrap();
    block_on(selector.shutdown());
}

#[test]
fn cached_reads_keep_active_ring_ownership_and_rebind_after_retirement() {
    let (selector, mut drivers) = IoUringSelector::with_workers(Default::default(), 2).unwrap();
    let (socket, mut peer) = sockets(&selector);
    let mut first = drivers.remove(0).enter();
    let wake = first.waker();
    let mut context = Context::from_waker(&wake);
    let never = Cancellation::never();
    let cancellation = Cancellation::new();
    let mut reader = selector.socket_stream_reader(&socket).unwrap();
    peer.write_all(b"warm").unwrap();
    let (result, buffer) = drive(
        &mut first,
        &mut context,
        pin!(reader.read_owned(vec![0; 16], &never)),
    );
    assert_eq!(result.unwrap(), 4);

    let mut reading = Box::pin(reader.read_owned(buffer, &cancellation));
    assert!(reading.as_mut().poll(&mut context).is_pending());
    first.turn(Some(Duration::ZERO)).unwrap();
    // Installing another worker changes TLS routing without changing the accepted operation's ring. Its cancellation must still retire on the first ring.
    let mut second = drivers.pop().unwrap().enter();
    let wake = second.waker();
    let mut context = Context::from_waker(&wake);
    cancellation.cancel();
    assert!(reading.as_mut().poll(&mut context).is_pending());
    assert_eq!(
        selector.controllers[1]
            .capacity
            .state
            .load(Ordering::Acquire),
        0
    );
    let (result, buffer) = drive(&mut first, &mut context, reading.as_mut());
    assert!(matches!(result, Err(OperationError::Cancelled(_))));
    drop(reading);

    peer.write_all(b"next").unwrap();
    let mut reading = Box::pin(reader.read_owned(buffer, &never));
    assert!(reading.as_mut().poll(&mut context).is_pending());
    assert_eq!(
        selector.controllers[0]
            .capacity
            .state
            .load(Ordering::Acquire),
        0
    );
    assert_eq!(
        selector.controllers[1]
            .capacity
            .state
            .load(Ordering::Acquire),
        1
    );
    let (result, buffer) = drive(&mut second, &mut context, reading.as_mut());
    assert_eq!(result.unwrap(), 4);
    assert_eq!(&buffer[..4], b"next");
    drop(reading);
    drive(&mut second, &mut context, pin!(reader.close())).unwrap();
}

#[test]
fn completion_during_waker_registration_is_collected_without_another_poll() {
    use std::task::{RawWaker, RawWakerVTable, Waker};

    struct CompletionOnClone {
        controller: Arc<Controller>,
        completed: AtomicBool,
    }
    unsafe fn clone(pointer: *const ()) -> RawWaker {
        let pointer = pointer.cast::<CompletionOnClone>();
        // SAFETY: Every raw waker owns one Arc reference, retained while this callback runs. The clone receives its own reference.
        unsafe { Arc::increment_strong_count(pointer) };
        // SAFETY: The original reference keeps this allocation alive throughout the callback.
        let completion = unsafe { &*pointer };
        if !completion.completed.swap(true, Ordering::SeqCst) {
            let Some(Command::Submit(request)) =
                crate::io_uring_worker::pop(&completion.controller)
            else {
                panic!("expected accepted receive before registering its waiter");
            };
            // The request has not reached the kernel. Complete it while AtomicWaker holds its registration lock to exercise the readiness recheck deterministically.
            request.finish(Err(io::ErrorKind::BrokenPipe.into()));
        }
        RawWaker::new(pointer.cast(), &VTABLE)
    }
    unsafe fn drop_reference(pointer: *const ()) {
        // SAFETY: Wake and drop each consume exactly the reference owned by their raw waker.
        drop(unsafe { Arc::from_raw(pointer.cast::<CompletionOnClone>()) });
    }
    unsafe fn wake_by_ref(_: *const ()) {}
    static VTABLE: RawWakerVTable =
        RawWakerVTable::new(clone, drop_reference, wake_by_ref, drop_reference);

    let (selector, driver) = IoUringSelector::new(Default::default()).unwrap();
    let (socket, _peer) = sockets(&selector);
    let mut worker = driver.enter();
    let completion = Arc::new(CompletionOnClone {
        controller: Arc::clone(&selector.controllers[0]),
        completed: AtomicBool::new(false),
    });
    let pointer = Arc::into_raw(Arc::clone(&completion));
    // SAFETY: The vtable maintains one Arc reference per raw waker and all shared state is thread-safe.
    let wake = unsafe { Waker::from_raw(RawWaker::new(pointer.cast(), &VTABLE)) };
    let mut context = Context::from_waker(&wake);
    let never = Cancellation::never();
    let mut reader = selector.socket_stream_reader(&socket).unwrap();
    {
        let mut reading = pin!(reader.read_owned(vec![7; 16], &never));
        let Poll::Ready((result, buffer)) = reading.as_mut().poll(&mut context) else {
            panic!("completion during registration must be ready immediately");
        };
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        assert_eq!(buffer, [7; 16]);
        assert!(completion.completed.load(Ordering::SeqCst));
    }
    let wake = worker.waker();
    drive(
        &mut worker,
        &mut Context::from_waker(&wake),
        pin!(reader.close()),
    )
    .unwrap();
}

struct ObservedBuffer {
    bytes: Vec<u8>,
    drops: Arc<AtomicUsize>,
}
impl AsRef<[u8]> for ObservedBuffer {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
impl AsMut<[u8]> for ObservedBuffer {
    fn as_mut(&mut self) -> &mut [u8] {
        &mut self.bytes
    }
}
// SAFETY: Moving this owner retains the same exclusive Vec allocation and initialized range.
unsafe impl IoBuf for ObservedBuffer {}
// SAFETY: Only this owner exposes mutable access to its initialized range.
unsafe impl IoBufMut for ObservedBuffer {}
impl Drop for ObservedBuffer {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn unknown_retirement_retains_the_buffer_and_panics_instead_of_returning_it() {
    let (selector, mut driver) = IoUringSelector::new(Default::default()).unwrap();
    let (socket, _peer) = sockets(&selector);
    let drops = Arc::new(AtomicUsize::new(0));
    let never = Cancellation::never();
    let mut reader = selector.socket_stream_reader(&socket).unwrap();
    let mut reading = Box::pin(reader.read_owned(
        ObservedBuffer {
            bytes: vec![0; 16],
            drops: Arc::clone(&drops),
        },
        &never,
    ));
    assert!(block_on(poll_once(&mut reading)).is_none());
    driver.turn(Some(Duration::ZERO)).unwrap();
    assert_eq!(driver.reactor.as_ref().unwrap().in_flight.0.len(), 1);
    drop(driver);
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| block_on(reading))).is_err());
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    block_on(selector.shutdown());
}

#[test]
fn forgetting_a_receive_and_dropping_its_reader_still_retains_the_owner_until_completion() {
    let (selector, driver) = IoUringSelector::new(Default::default()).unwrap();
    let (socket, mut peer) = sockets(&selector);
    let mut worker = driver.enter();
    let wake = worker.waker();
    let mut context = Context::from_waker(&wake);
    let drops = Arc::new(AtomicUsize::new(0));
    let never = Cancellation::never();
    let mut reader = selector.socket_stream_reader(&socket).unwrap();
    let mut reading = Box::pin(reader.read_owned(
        ObservedBuffer {
            bytes: vec![0; 16],
            drops: Arc::clone(&drops),
        },
        &never,
    ));
    assert!(reading.as_mut().poll(&mut context).is_pending());
    std::mem::forget(reading);
    drop(reader);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    peer.write_all(b"retire").unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while drops.load(Ordering::SeqCst) == 0 {
        assert!(Instant::now() < deadline);
        worker.turn(Some(Duration::ZERO)).unwrap();
    }
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn cancellation_while_waiting_for_capacity_returns_the_unsubmitted_buffer() {
    for cancel in [false, true] {
        let (selector, driver) = super::super::tests::pair(1);
        let (first, mut first_peer) = sockets(&selector);
        let (second, mut second_peer) = sockets(&selector);
        let mut worker = driver.enter();
        let wake = worker.waker();
        let mut context = Context::from_waker(&wake);
        let never = Cancellation::never();
        let cancellation = Cancellation::new();
        let mut first_reader = selector.socket_stream_reader(&first).unwrap();
        let mut second_reader = selector.socket_stream_reader(&second).unwrap();
        {
            let mut first_read = pin!(first_reader.read_owned(vec![0; 16], &never));
            assert!(first_read.as_mut().poll(&mut context).is_pending());
            let mut second_read = pin!(second_reader.read_owned(vec![7; 16], &cancellation));
            assert!(second_read.as_mut().poll(&mut context).is_pending());
            if cancel {
                cancellation.cancel();
            } else {
                first_peer.write_all(b"first").unwrap();
                assert_eq!(
                    drive(&mut worker, &mut context, first_read.as_mut())
                        .0
                        .unwrap(),
                    5
                );
                second_peer.write_all(b"second").unwrap();
            }
            let (result, buffer) = drive(&mut worker, &mut context, second_read.as_mut());
            if cancel {
                assert!(matches!(result, Err(OperationError::Cancelled(_))));
                assert_eq!(buffer, [7; 16]);
            } else {
                assert_eq!(result.unwrap(), 6);
                assert_eq!(&buffer[..6], b"second");
            }
        }
        drive(&mut worker, &mut context, pin!(first_reader.close())).unwrap();
        drive(&mut worker, &mut context, pin!(second_reader.close())).unwrap();
    }
}

#[test]
fn early_failures_return_the_original_owner_without_publishing_a_request() {
    for failure in ["cancelled", "closed", "controller", "identifier"] {
        let (selector, driver) = IoUringSelector::new(Default::default()).unwrap();
        let (socket, _peer) = sockets(&selector);
        let mut worker = driver.enter();
        let wake = worker.waker();
        let mut context = Context::from_waker(&wake);
        let cancellation = Cancellation::new();
        let mut reader = selector.socket_stream_reader(&socket).unwrap();
        let expected = match failure {
            "cancelled" => {
                cancellation.cancel();
                io::ErrorKind::Interrupted
            }
            "closed" => {
                selector.close();
                io::ErrorKind::BrokenPipe
            }
            "controller" => {
                selector.controllers[0].close();
                io::ErrorKind::BrokenPipe
            }
            "identifier" => {
                selector.controllers[0]
                    .next_identifier
                    .store(CANCEL_TAG - 2, Ordering::Relaxed);
                io::ErrorKind::Other
            }
            _ => unreachable!("the test enumerates known failure cases"),
        };
        let buffer = vec![7; 16];
        let pointer = buffer.as_ptr();
        let (result, buffer) = drive(
            &mut worker,
            &mut context,
            pin!(reader.read_owned(buffer, &cancellation)),
        );
        assert_eq!(result.unwrap_err().kind(), expected);
        assert_eq!(buffer.as_ptr(), pointer);
        assert_eq!(
            selector.controllers[0]
                .capacity
                .state
                .load(Ordering::Acquire)
                & !CAPACITY_CLOSED,
            0
        );
        drive(&mut worker, &mut context, pin!(reader.close())).unwrap();
    }
}

#[test]
fn cancellation_during_receive_retry_returns_the_original_owner() {
    for error in [io::ErrorKind::Interrupted, io::ErrorKind::WouldBlock] {
        let (selector, driver) = IoUringSelector::new(Default::default()).unwrap();
        let (socket, _peer) = sockets(&selector);
        let mut worker = driver.enter();
        let wake = worker.waker();
        let mut context = Context::from_waker(&wake);
        let cancellation = Cancellation::new();
        let mut reader = selector.socket_stream_reader(&socket).unwrap();
        {
            let mut reading = pin!(reader.read_owned(vec![7; 16], &cancellation));
            assert!(reading.as_mut().poll(&mut context).is_pending());
            let Some(Command::Submit(request)) =
                crate::io_uring_worker::pop(&selector.controllers[0])
            else {
                panic!("expected accepted receive");
            };
            request.finish(Err(error.into()));
            if error == io::ErrorKind::WouldBlock {
                // Enter the readiness retry before cancellation to exercise its separate retirement path.
                assert!(reading.as_mut().poll(&mut context).is_pending());
            }
            cancellation.cancel();
            let (result, buffer) = drive(&mut worker, &mut context, reading.as_mut());
            assert!(matches!(result, Err(OperationError::Cancelled(_))));
            assert_eq!(buffer, [7; 16]);
        }
        drive(&mut worker, &mut context, pin!(reader.close())).unwrap();
    }
}

#[test]
fn scalar_dispatch_retains_capacity_waiting_closure_and_cancellation_semantics() {
    let (selector, driver) = super::super::tests::pair(1);
    let (socket, mut peer) = sockets(&selector);
    let mut worker = driver.enter();
    let wake = worker.waker();
    let mut context = Context::from_waker(&wake);
    let never = Cancellation::never();
    {
        peer.write_all(b"a").unwrap();
        let mut first = pin!(selector.socket_read(&socket, vec![0; 16], &never));
        let mut second = pin!(selector.socket_read(&socket, vec![0; 16], &never));
        assert!(first.as_mut().poll(&mut context).is_pending());
        assert!(second.as_mut().poll(&mut context).is_pending());
        assert_eq!(
            drive(&mut worker, &mut context, first.as_mut()).0.unwrap(),
            1
        );
        peer.write_all(b"b").unwrap();
        assert_eq!(
            drive(&mut worker, &mut context, second.as_mut()).0.unwrap(),
            1
        );
    }
    {
        let cancellation = Cancellation::new();
        let mut read = pin!(selector.socket_read(&socket, vec![0; 16], &cancellation));
        assert!(read.as_mut().poll(&mut context).is_pending());
        worker.turn(Some(Duration::ZERO)).unwrap();
        cancellation.cancel();
        assert!(read.as_mut().poll(&mut context).is_pending());
        assert!(matches!(
            drive(&mut worker, &mut context, read.as_mut()).0,
            Err(OperationError::Cancelled(_))
        ));
    }
    selector.controllers[0].close();
    assert_eq!(
        block_on(selector.socket_read(&socket, vec![0; 16], &never))
            .0
            .unwrap_err()
            .kind(),
        io::ErrorKind::BrokenPipe
    );
}

#[test]
fn interrupted_and_would_block_receives_retry_without_losing_the_owner() {
    for error in [io::ErrorKind::Interrupted, io::ErrorKind::WouldBlock] {
        let (selector, driver) = IoUringSelector::new(Default::default()).unwrap();
        let (socket, mut peer) = sockets(&selector);
        let mut worker = driver.enter();
        let wake = worker.waker();
        let mut context = Context::from_waker(&wake);
        let never = Cancellation::never();
        let mut reader = selector.socket_stream_reader(&socket).unwrap();
        {
            let mut reading = pin!(reader.read_owned(vec![7; 16], &never));
            assert!(reading.as_mut().poll(&mut context).is_pending());
            // An original completion can report either retryable OS error. Retire this unsubmitted request directly to make those otherwise kernel-dependent paths deterministic.
            let Some(Command::Submit(request)) =
                crate::io_uring_worker::pop(&selector.controllers[0])
            else {
                panic!("expected accepted receive");
            };
            request.finish(Err(error.into()));
            assert!(reading.as_mut().poll(&mut context).is_pending());
            peer.write_all(b"retry").unwrap();
            let (result, buffer) = drive(&mut worker, &mut context, reading.as_mut());
            assert_eq!(result.unwrap(), 5);
            assert_eq!(&buffer[..5], b"retry");
            assert_eq!(&buffer[5..], [7; 11]);
        }
        drive(&mut worker, &mut context, pin!(reader.close())).unwrap();
    }
}

/// With Linux 7.0's `EAGAIN` completions, an owned stream read waiting while the socket's error queue holds a transmit timestamp, which keeps `POLLERR` reported, parks on its reader's monitor until data arrives rather than retrying at every poll.
#[test]
fn an_owned_read_waiting_while_the_error_queue_holds_a_message_parks_on_its_reader_s_monitor_until_data_arrives()
 {
    let (selector, driver) = IoUringSelector::new(IoUringOptions::default()).unwrap();
    let (socket, mut peer) = sockets(&selector);
    let mut worker = driver.enter();
    let wake = worker.waker();
    let mut context = Context::from_waker(&wake);
    let never = Cancellation::never();
    stamp(&socket, &mut peer);
    let mut reader = selector.socket_stream_reader(&socket).unwrap();
    {
        let mut reading = pin!(reader.read_owned(vec![0; 4], &never));
        for _ in 0..64 {
            assert!(reading.as_mut().poll(&mut context).is_pending());
            worker.turn(Some(Duration::ZERO)).unwrap();
        }
        // The first attempt, the one after the one-shot poll that found only `POLLERR`, and the one after the persistent poll's first report.
        assert_eq!(WOULD_BLOCK_COUNT.get(), 3);
        peer.write_all(b"y").unwrap();
        let (result, returned) = drive(&mut worker, &mut context, reading.as_mut());
        assert_eq!(result.unwrap(), 1);
        assert_eq!(returned[0], b'y');
    }
    WOULD_BLOCK.set(false);
    drive(&mut worker, &mut context, pin!(reader.close())).unwrap();
}

/// Give `socket` a transmit timestamp in its error queue, which keeps `POLLERR` reported, and make this thread's ring receives complete with `EAGAIN` as Linux 7.0's do.
fn stamp(socket: &NativeSocket, peer: &mut TcpStream) {
    let stamps = libc::SOF_TIMESTAMPING_TX_SOFTWARE
        | libc::SOF_TIMESTAMPING_SOFTWARE
        | libc::SOF_TIMESTAMPING_OPT_TSONLY;
    set_option(
        socket,
        libc::SOL_SOCKET,
        libc::SO_TIMESTAMPING,
        stamps as libc::c_int,
    );
    assert_eq!(socket2::SockRef::from(socket).send(b"x").unwrap(), 1);
    let mut stamped = [0; 1];
    std::io::Read::read_exact(peer, &mut stamped).unwrap();
    WOULD_BLOCK.set(true);
    WOULD_BLOCK_COUNT.set(0);
}

/// Closing a stream reader after an owned read that waited on its monitor, then dropping it, releases the socket, which then closes.
#[test]
fn closing_a_stream_reader_after_an_owned_read_on_its_monitor_releases_the_socket() {
    let (selector, driver) = IoUringSelector::new(IoUringOptions::default()).unwrap();
    let (socket, mut peer) = sockets(&selector);
    let mut worker = driver.enter();
    let wake = worker.waker();
    let mut context = Context::from_waker(&wake);
    let never = Cancellation::never();
    stamp(&socket, &mut peer);
    let mut reader = selector.socket_stream_reader(&socket).unwrap();
    {
        let mut reading = pin!(reader.read_owned(vec![0; 4], &never));
        for _ in 0..64 {
            assert!(reading.as_mut().poll(&mut context).is_pending());
            worker.turn(Some(Duration::ZERO)).unwrap();
        }
        peer.write_all(b"y").unwrap();
        let (result, _) = drive(&mut worker, &mut context, reading.as_mut());
        assert_eq!(result.unwrap(), 1);
    }
    WOULD_BLOCK.set(false);
    drive(&mut worker, &mut context, pin!(reader.close())).unwrap();
    drop(reader);
    futures_lite::future::block_on(selector.socket_close(socket)).unwrap();
}

/// A borrowed read after an owned read that waited on the reader's monitor, and so consumed its reports, receives the input that the owned read left queued at once, rather than waiting for a report.
#[test]
fn a_borrowed_read_after_an_owned_read_on_its_reader_s_monitor_receives_the_input_left_queued() {
    let (selector, driver) = IoUringSelector::new(IoUringOptions::default()).unwrap();
    let (socket, mut peer) = sockets(&selector);
    let mut worker = driver.enter();
    let wake = worker.waker();
    let mut context = Context::from_waker(&wake);
    let never = Cancellation::never();
    stamp(&socket, &mut peer);
    let mut reader = selector.socket_stream_reader(&socket).unwrap();
    let mut bytes = [0; 8];
    // A short borrowed read drains the stream, so the next borrowed read trusts readiness.
    peer.write_all(b"a").unwrap();
    assert_eq!(
        drive(
            &mut worker,
            &mut context,
            pin!(reader.read_into(&mut bytes, &never))
        )
        .unwrap(),
        1
    );
    {
        let mut reading = pin!(reader.read_owned(vec![0; 1], &never));
        for _ in 0..64 {
            assert!(reading.as_mut().poll(&mut context).is_pending());
            worker.turn(Some(Duration::ZERO)).unwrap();
        }
        peer.write_all(b"yz").unwrap();
        let (result, returned) = drive(&mut worker, &mut context, reading.as_mut());
        assert_eq!((result.unwrap(), returned[0]), (1, b'y'));
    }
    let reading = pin!(reader.read_into(&mut bytes, &never)).poll(&mut context);
    assert!(matches!(reading, Poll::Ready(Ok(1))));
    assert_eq!(bytes[0], b'z');
    WOULD_BLOCK.set(false);
    drive(&mut worker, &mut context, pin!(reader.close())).unwrap();
}

/// Read once from `socket` with `state`, polling the read 64 times with nothing to receive before `peer` writes one byte, and return the `EAGAIN` attempts made before that byte arrived.
fn read_after_waiting(
    worker: &mut impl SelectorWorker,
    context: &mut Context<'_>,
    selector: &IoUringSelector,
    state: &mut State,
    socket: &impl crate::retained_socket::RegisteredSource,
    peer: &mut TcpStream,
    byte: u8,
) -> usize {
    let never = Cancellation::never();
    WOULD_BLOCK_COUNT.set(0);
    let mut reading = pin!(state.read(selector, socket, vec![0; 4], &never));
    for _ in 0..64 {
        assert!(reading.as_mut().poll(context).is_pending());
        worker.turn(Some(Duration::ZERO)).unwrap();
    }
    let attempts = WOULD_BLOCK_COUNT.get();
    peer.write_all(&[byte]).unwrap();
    let (result, returned) = drive(worker, context, reading.as_mut());
    assert_eq!(result.unwrap(), 1);
    assert_eq!(returned[0], byte);
    attempts
}

/// Once a reader's monitor serves its owned reads' waits, a later owned read makes one attempt before it parks on the monitor rather than finding the condition again with one-shot polls.
#[test]
fn later_owned_reads_on_a_reader_s_monitor_park_after_one_attempt() {
    let (selector, driver) = IoUringSelector::new(IoUringOptions::default()).unwrap();
    let (native, mut peer) = sockets(&selector);
    let mut worker = driver.enter();
    let wake = worker.waker();
    let mut context = Context::from_waker(&wake);
    stamp(&native, &mut peer);
    let mut monitor = selector.socket_monitor(&native, crate::Interest::Readable);
    let mut state = State::default();
    let first = read_after_waiting(
        &mut worker,
        &mut context,
        &selector,
        &mut state,
        &monitor,
        &mut peer,
        b'a',
    );
    let later = read_after_waiting(
        &mut worker,
        &mut context,
        &selector,
        &mut state,
        &monitor,
        &mut peer,
        b'b',
    );
    WOULD_BLOCK.set(false);
    assert_eq!((first, later), (3, 1));
    drop(state);
    drive(
        &mut worker,
        &mut context,
        pin!(selector.socket_monitor_close(&mut monitor)),
    )
    .unwrap();
}

/// A suspect record that an earlier operation's one-shot poll left on a reader's monitor doesn't switch an owned read whose first attempt would block: only an attempt after the read's own poll reads the record, and that poll replaces it.
#[test]
fn an_owned_read_s_first_would_block_leaves_a_suspect_record_from_an_earlier_poll_unconfirmed() {
    let (selector, driver) = IoUringSelector::new(IoUringOptions::default()).unwrap();
    let (native, mut peer) = sockets(&selector);
    let mut worker = driver.enter();
    let wake = worker.waker();
    let mut context = Context::from_waker(&wake);
    let mut monitor = selector.socket_monitor(&native, crate::Interest::Readable);
    selector.socket_monitor_suspect(&monitor, true);
    WOULD_BLOCK.set(true);
    let mut state = State::default();
    let attempts = read_after_waiting(
        &mut worker,
        &mut context,
        &selector,
        &mut state,
        &monitor,
        &mut peer,
        b'a',
    );
    WOULD_BLOCK.set(false);
    assert_eq!(attempts, 1);
    assert!(!selector.socket_monitor_persists(&monitor));
    drop(state);
    drive(
        &mut worker,
        &mut context,
        pin!(selector.socket_monitor_close(&mut monitor)),
    )
    .unwrap();
}
