// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Blocking-work assertions. The caller drives futures on its own executor; synchronous closures run on the backend's blocking workers.
pub use crate::BlockingFixture;
use base_scheduler::{Blocking, BlockingError, Cancellation, TaskError};
use futures_lite::future::poll_once;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

/// Counts drops of the capture it is part of, adding a thousand for a drop during unwinding, as when a closure holding it ran and panicked, so that a count of one shows the closure was dropped without running.
struct CountDrop(Arc<AtomicUsize>);
impl Drop for CountDrop {
    fn drop(&mut self) {
        let unwinding = usize::from(std::thread::panicking());
        self.0.fetch_add(1 + 1000 * unwinding, Ordering::SeqCst);
    }
}

/// Check lazy and cancelled admission, successful output, and preservation of panic payloads.
pub async fn lifecycle<S: Blocking>(scheduler: &S) {
    lazy(scheduler).await;
    pre_cancelled(scheduler).await;
    output(scheduler).await;
    panic_payload(scheduler).await;
}

/// An unpolled blocking submission drops its captures without executing the closure.
pub async fn lazy<S: Blocking>(scheduler: &S) {
    let drops = Arc::new(AtomicUsize::new(0));
    let capture = CountDrop(Arc::clone(&drops));
    let calls = Arc::new(AtomicUsize::new(0));
    let called = Arc::clone(&calls);
    let never = Cancellation::never();
    drop(scheduler.spawn_blocking(
        move || {
            called.fetch_add(1, Ordering::SeqCst);
            drop(capture);
            1
        },
        &never,
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

/// Pre-cancelled blocking submission rejects execution and releases captures.
pub async fn pre_cancelled<S: Blocking>(scheduler: &S) {
    let drops = Arc::new(AtomicUsize::new(0));
    let token = Cancellation::new();
    token.cancel();
    let capture = CountDrop(Arc::clone(&drops));
    let result = scheduler
        .spawn_blocking(
            move || {
                drop(capture);
                2
            },
            &token,
        )
        .await;
    assert!(matches!(result, Err(BlockingError::Cancelled)));
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

/// Blocking handles return the closure's output.
pub async fn output<S: Blocking>(scheduler: &S) {
    let never = Cancellation::never();
    assert_eq!(
        scheduler
            .spawn_blocking(|| 42, &never)
            .await
            .unwrap()
            .await
            .unwrap(),
        42
    );
}

/// Blocking handles preserve the original panic payload.
pub async fn panic_payload<S: Blocking>(scheduler: &S) {
    let never = Cancellation::never();
    let result = scheduler
        .spawn_blocking(
            || std::panic::panic_any(String::from("conformance panic")),
            &never,
        )
        .await
        .unwrap()
        .await;
    let TaskError::Panicked(payload) = result.unwrap_err() else {
        panic!("expected retained panic payload");
    };
    assert_eq!(*payload.downcast::<String>().unwrap(), "conformance panic");
}

/// Check that admission waits at the bound, can be cancelled while it waits, admits a waiting operation once a held one finishes, admits waiting operations in order, admits none that was cancelled or dropped, never interrupts an operation once it has started, and returns the handle of a waiting operation when it is admitted, before it starts.
pub async fn admission<F: BlockingFixture>(fixture: &F) {
    waiting_admission_is_cancellable(fixture).await;
    waiting_admission_starts_after_an_operation_finishes(fixture).await;
    waiting_admissions_start_in_order(fixture).await;
    cancelled_and_dropped_waiters_leave_the_line(fixture).await;
    cancelling_after_the_start_returns_the_handle(fixture).await;
    dropping_the_admission_after_the_start_never_interrupts(fixture).await;
    a_waiting_operation_can_wait_for_its_caller(fixture).await;
}

/// With every operation the backend admits running, a further submission waits; cancelling it returns `BlockingError::Cancelled` and never runs its closure.
pub async fn waiting_admission_is_cancellable<F: BlockingFixture>(fixture: &F) {
    let scheduler = fixture.scheduler();
    let guard = fixture.hold_workers().await;
    let token = Cancellation::new();
    let drops = Arc::new(AtomicUsize::new(0));
    let capture = CountDrop(Arc::clone(&drops));
    let operation = move || unreachable!("an unadmitted operation ran: {:p}", &capture);
    let mut waiting = std::pin::pin!(scheduler.spawn_blocking(operation, &token));
    assert!(poll_once(waiting.as_mut()).await.is_none());
    token.cancel();
    assert!(matches!(waiting.await, Err(BlockingError::Cancelled)));
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    drop(guard);
}

/// A submission waiting at the bound is admitted and runs once a held operation finishes.
pub async fn waiting_admission_starts_after_an_operation_finishes<F: BlockingFixture>(fixture: &F) {
    let scheduler = fixture.scheduler();
    let guard = fixture.hold_workers().await;
    let never = Cancellation::never();
    let mut waiting = std::pin::pin!(scheduler.spawn_blocking(|| 7, &never));
    assert!(poll_once(waiting.as_mut()).await.is_none());
    drop(guard);
    let handle = waiting.await.unwrap();
    assert_eq!(handle.await.unwrap(), 7);
}

/// Operations waiting at the bound run in the order they began waiting.
pub async fn waiting_admissions_start_in_order<F: BlockingFixture>(fixture: &F) {
    let scheduler = fixture.scheduler();
    let guard = fixture.hold_workers().await;
    let never = Cancellation::never();
    let order = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (first_order, second_order) = (Arc::clone(&order), Arc::clone(&order));
    let mut first = std::pin::pin!(
        scheduler.spawn_blocking(move || first_order.lock().unwrap().push(1), &never)
    );
    let mut second = std::pin::pin!(
        scheduler.spawn_blocking(move || second_order.lock().unwrap().push(2), &never)
    );
    assert!(poll_once(first.as_mut()).await.is_none());
    assert!(poll_once(second.as_mut()).await.is_none());
    drop(guard);
    let second = second.await.unwrap();
    let first = first.await.unwrap();
    first.await.unwrap();
    second.await.unwrap();
    assert_eq!(*order.lock().unwrap(), [1, 2]);
}

/// A waiting operation that is cancelled or whose admission future is dropped leaves the line: its closure never runs and is dropped, and the next waiting operation is admitted in its place.
pub async fn cancelled_and_dropped_waiters_leave_the_line<F: BlockingFixture>(fixture: &F) {
    let scheduler = fixture.scheduler();
    let guard = fixture.hold_workers().await;
    let never = Cancellation::never();
    let token = Cancellation::new();
    let drops = Arc::new(AtomicUsize::new(0));
    let (cancelled_capture, dropped_capture) =
        (CountDrop(Arc::clone(&drops)), CountDrop(Arc::clone(&drops)));
    let mut cancelled = std::pin::pin!(scheduler.spawn_blocking(
        move || unreachable!(
            "a cancelled waiting operation never runs, but ran holding {:p}",
            &cancelled_capture
        ),
        &token
    ));
    let dropped_operation = move || unreachable!("a dropped waiter ran: {:p}", &dropped_capture);
    let mut dropped = Box::pin(scheduler.spawn_blocking(dropped_operation, &never));
    let mut last = std::pin::pin!(scheduler.spawn_blocking(|| 7, &never));
    assert!(poll_once(cancelled.as_mut()).await.is_none());
    assert!(poll_once(dropped.as_mut()).await.is_none());
    assert!(poll_once(last.as_mut()).await.is_none());
    token.cancel();
    assert!(matches!(cancelled.await, Err(BlockingError::Cancelled)));
    drop(dropped);
    assert_eq!(drops.load(Ordering::SeqCst), 2);
    drop(guard);
    assert_eq!(last.await.unwrap().await.unwrap(), 7);
}

/// A waiting operation that will block on the returned sender, with a receiver that resolves once it starts and one that resolves once it finishes.
fn gated(
    value: usize,
) -> (
    impl FnOnce() -> usize + Send + 'static,
    futures_channel::oneshot::Receiver<()>,
    std::sync::mpsc::Sender<()>,
    futures_channel::oneshot::Receiver<()>,
) {
    let (started, start) = futures_channel::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let (finished, finish) = futures_channel::oneshot::channel();
    let operation = move || {
        started.send(()).unwrap();
        released
            .recv_timeout(std::time::Duration::from_secs(10))
            .unwrap();
        finished.send(()).unwrap();
        value
    };
    (operation, start, release, finish)
}

/// Cancelling a call after its operation has started returns the handle, which reports the operation's own result.
pub async fn cancelling_after_the_start_returns_the_handle<F: BlockingFixture>(fixture: &F) {
    let scheduler = fixture.scheduler();
    let guard = fixture.hold_workers().await;
    let token = Cancellation::new();
    let (operation, start, release, _finish) = gated(7);
    let mut waiting = std::pin::pin!(scheduler.spawn_blocking(operation, &token));
    assert!(poll_once(waiting.as_mut()).await.is_none());
    drop(guard);
    start.await.unwrap();
    token.cancel();
    release.send(()).unwrap();
    assert_eq!(waiting.await.unwrap().await.unwrap(), 7);
}

/// Dropping a call's future after its operation has started discards the result, and the operation runs to its end.
pub async fn dropping_the_admission_after_the_start_never_interrupts<F: BlockingFixture>(
    fixture: &F,
) {
    let scheduler = fixture.scheduler();
    let guard = fixture.hold_workers().await;
    let never = Cancellation::never();
    let (operation, start, release, finish) = gated(7);
    let mut waiting = Box::pin(scheduler.spawn_blocking(operation, &never));
    assert!(poll_once(waiting.as_mut()).await.is_none());
    drop(guard);
    start.await.unwrap();
    drop(waiting);
    release.send(()).unwrap();
    finish.await.unwrap();
}

/// A call that waited in line is admitted, and its handle returned, before its operation starts, so an operation that waits for its caller, here on a channel the caller sends to once it has the handle, completes.
pub async fn a_waiting_operation_can_wait_for_its_caller<F: BlockingFixture>(fixture: &F) {
    let scheduler = fixture.scheduler();
    let guard = fixture.hold_workers().await;
    let never = Cancellation::never();
    let (sender, receiver) = std::sync::mpsc::channel();
    let mut waiting = std::pin::pin!(scheduler.spawn_blocking(
        move || receiver.recv_timeout(std::time::Duration::from_secs(10)),
        &never
    ));
    assert!(poll_once(waiting.as_mut()).await.is_none());
    drop(guard);
    let handle = waiting.await.unwrap();
    sender.send(7).unwrap();
    assert_eq!(handle.await.unwrap(), Ok(7));
}
