// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::*;
use crate::SelectorOptions;
use futures_lite::future::{block_on, poll_once};
use std::pin::Pin;
use std::sync::mpsc;
use std::time::Duration;

static NEVER: Cancellation = Cancellation::never();
const TIMEOUT: Duration = Duration::from_secs(10);

#[test]
fn prepared_work_allocates_only_jobs_and_completion_channels() {
    use crate::{NativeFile, ReadinessSelector};
    use base_scheduler::Blocking;
    use std::task::{Context, Waker};
    use std::time::Instant;

    // Avoid measuring lazy executor parking state or executor-specific wakers.
    fn wait<T>(future: impl Future<Output = T>) -> T {
        let mut future = pin!(future);
        let started = Instant::now();
        loop {
            if let Poll::Ready(output) = future
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
            {
                return output;
            }
            assert!(started.elapsed() < TIMEOUT, "operation timed out");
            thread::yield_now();
        }
    }

    let scheduler = ReadinessSelector::with_options(SelectorOptions {
        blocking_operation_thread_count: 1,
        ..Default::default()
    })
    .unwrap();
    let mut worker = None;
    // Measure the entire worker loop, including dispatch, completion delivery, and retirement. Thread creation and reporting remain outside measurement.
    scheduler
        .work
        .start_with(|shared, _| {
            worker = Some(thread::spawn(move || {
                // Some platforms allocate native synchronization storage lazily.
                drop(
                    shared
                        .work
                        .wait_timeout(shared.state.lock().unwrap(), Duration::ZERO)
                        .unwrap(),
                );
                allocation_counter::measure(|| work(shared))
            }));
            Ok(())
        })
        .unwrap();
    let token = Cancellation::new();
    let file = NativeFile::from_std(tempfile::tempfile().unwrap());
    let buffer = vec![7; 8];
    let pointer = buffer.as_ptr();

    // Warm queue capacity. This operation is also included in the worker's allocation measurement.
    wait(wait(scheduler.spawn_blocking(|| (), &token)).unwrap()).unwrap();
    wait(scheduler.work.drain());

    const REPETITIONS: u64 = 16;
    let allocations = allocation_counter::measure(|| {
        let mut buffer = buffer;
        for _ in 0..REPETITIONS {
            let task = wait(scheduler.spawn_blocking(|| 42, &token)).unwrap();
            assert_eq!(wait(task).unwrap(), 42);
            wait(scheduler.work.drain());

            let (result, returned) = wait(scheduler.buffer_operation(
                &file,
                buffer,
                &token,
                |file, buffer| crate::file_io::write_at(file, buffer.as_ref(), 0),
            ));
            assert_eq!(result.unwrap(), 8);
            buffer = returned;
            wait(scheduler.work.drain());

            buffer.fill(0);
            let (result, returned) = wait(scheduler.buffer_operation(
                &file,
                buffer,
                &token,
                |file, buffer| crate::file_io::read_at(file, buffer.as_mut(), 0),
            ));
            assert_eq!(result.unwrap(), 8);
            buffer = returned;
            assert_eq!(buffer, [7; 8]);
            assert_eq!(buffer.as_ptr(), pointer);
            wait(scheduler.work.drain());
        }
    });
    wait(scheduler.shutdown());
    let worker_allocations = worker.unwrap().join().unwrap();

    // Native deliberately keeps a boxed operation and one completion channel for each operation. Prevent additional allocations, including a separate shared abandonment flag, without requiring native to eliminate these two.
    assert!(
        allocations.count_total <= REPETITIONS * 3 * 2,
        "{allocations:?}"
    );
    assert_eq!(worker_allocations.count_total, 0, "{worker_allocations:?}");
}

/// Hold a pool of one thread with one running operation until the returned sender releases it.
fn hold(pool: &BlockingPool) -> (mpsc::Sender<()>, BlockingTask<()>) {
    let (started, start) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let running = block_on(pool.spawn(
        move || {
            started.send(()).unwrap();
            released.recv_timeout(TIMEOUT).unwrap();
        },
        &NEVER,
    ))
    .unwrap();
    start.recv_timeout(TIMEOUT).unwrap();
    (release, running)
}

#[test]
fn waiting_admissions_start_in_order_and_cancelled_or_dropped_waiters_leave_the_line() {
    let pool = BlockingPool::new(1, 1);
    let (release, running) = hold(&pool);
    let (ran, order) = mpsc::channel();
    let cancellation = Cancellation::new();
    let first_ran = ran.clone();
    let mut first = Box::pin(pool.spawn(move || first_ran.send(1).unwrap(), &NEVER));
    let mut cancelled = Box::pin(pool.spawn(|| panic!("cancelled waiter ran"), &cancellation));
    let mut dropped = Box::pin(pool.spawn(|| panic!("dropped waiter ran"), &NEVER));
    let mut last = Box::pin(pool.spawn(move || ran.send(2).unwrap(), &NEVER));
    // Join the line in this order.
    assert!(block_on(poll_once(&mut first)).is_none());
    assert!(block_on(poll_once(&mut cancelled)).is_none());
    assert!(block_on(poll_once(&mut dropped)).is_none());
    assert!(block_on(poll_once(&mut last)).is_none());
    assert_eq!(pool.shared.state.lock().unwrap().waiters.len(), 4);
    cancellation.cancel();
    assert!(matches!(block_on(cancelled), Err(BlockingError::Cancelled)));
    drop(dropped);
    assert_eq!(pool.shared.state.lock().unwrap().waiters.len(), 2);
    // Each finishing operation admits the oldest remaining waiter, and the count stays at the limit.
    release.send(()).unwrap();
    block_on(running).unwrap();
    let first = block_on(first).unwrap();
    let last = block_on(last).unwrap();
    block_on(first).unwrap();
    block_on(last).unwrap();
    assert_eq!(order.try_iter().collect::<Vec<_>>(), [1, 2]);
    block_on(pool.drain());
    let state = pool.shared.state.lock().unwrap();
    assert!(state.waiters.is_empty());
    assert_eq!(state.outstanding, 0);
}

/// A waker that counts its wakes.
struct CountWakes(std::sync::atomic::AtomicUsize);

impl std::task::Wake for CountWakes {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

impl CountWakes {
    fn new() -> (Arc<Self>, Waker) {
        let count = Arc::new(Self(std::sync::atomic::AtomicUsize::new(0)));
        (Arc::clone(&count), Waker::from(count))
    }
    fn count(&self) -> usize {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
    fn wait_for(&self, count: usize) {
        let started = std::time::Instant::now();
        while self.count() < count {
            assert!(started.elapsed() < TIMEOUT, "waker was not woken");
            thread::yield_now();
        }
    }
}

/// Counts drops of the capture it is part of, adding a thousand for a drop during unwinding, as when a closure holding it ran and panicked, so that a count of one shows the closure was dropped without running.
struct CountDrop(Arc<std::sync::atomic::AtomicUsize>);

impl Drop for CountDrop {
    fn drop(&mut self) {
        let unwinding = usize::from(std::thread::panicking());
        self.0
            .fetch_add(1 + 1000 * unwinding, std::sync::atomic::Ordering::SeqCst);
    }
}

#[test]
fn a_handed_off_waiter_is_woken_with_its_handle_as_its_operation_is_queued() {
    use std::task::Context;

    let pool = BlockingPool::new(1, 1);
    let (release, running) = hold(&pool);
    let (started, start) = mpsc::channel();
    let (finish, finished) = mpsc::channel::<()>();
    let mut admission = std::pin::pin!(pool.spawn(
        move || {
            started.send(()).unwrap();
            finished.recv_timeout(TIMEOUT).unwrap();
            42
        },
        &NEVER,
    ));
    let (wakes, waker) = CountWakes::new();
    let mut context = Context::from_waker(&waker);
    assert!(admission.as_mut().poll(&mut context).is_pending());
    assert_eq!(wakes.count(), 0);
    release.send(()).unwrap();
    // The hand-off wakes the waiter once, as its operation is queued; with no queue ahead of it, the operation starts at once and is still running.
    start.recv_timeout(TIMEOUT).unwrap();
    wakes.wait_for(1);
    let Poll::Ready(Ok(mut handle)) = admission.as_mut().poll(&mut context) else {
        panic!("a woken waiter takes its handle");
    };
    assert!(
        Pin::new(&mut handle)
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    finish.send(()).unwrap();
    assert_eq!(block_on(handle).unwrap(), 42);
    assert_eq!(wakes.count(), 1);
    block_on(running).unwrap();
}

#[test]
fn a_handed_off_operation_reports_its_panic_through_the_handle() {
    let pool = BlockingPool::new(1, 1);
    let (release, running) = hold(&pool);
    let mut admission = Box::pin(pool.spawn(
        || std::panic::panic_any(String::from("handed-off panic")),
        &NEVER,
    ));
    assert!(block_on(poll_once(&mut admission)).is_none());
    release.send(()).unwrap();
    let Err(TaskError::Panicked(payload)) = block_on(block_on(admission).unwrap()) else {
        panic!("expected the operation's panic");
    };
    assert_eq!(*payload.downcast::<String>().unwrap(), "handed-off panic");
    block_on(running).unwrap();
}

#[test]
fn cancelling_after_the_hand_off_takes_the_handle_and_never_interrupts() {
    let pool = BlockingPool::new(1, 1);
    let (release, running) = hold(&pool);
    let cancellation = Cancellation::new();
    let (started, start) = mpsc::channel();
    let (finish, finished) = mpsc::channel::<()>();
    let (completed, completion) = mpsc::channel();
    let mut admission = Box::pin(pool.spawn(
        move || {
            started.send(()).unwrap();
            finished.recv_timeout(TIMEOUT).unwrap();
            completed.send(()).unwrap();
            7
        },
        &cancellation,
    ));
    assert!(block_on(poll_once(&mut admission)).is_none());
    release.send(()).unwrap();
    start.recv_timeout(TIMEOUT).unwrap();
    cancellation.cancel();
    // Admission happened at the hand-off, before the operation started, so cancellation yields the handle rather than an error.
    let handle = block_on(admission).unwrap();
    // Dropping the handle discards the result, and the operation still runs to its end.
    drop(handle);
    finish.send(()).unwrap();
    completion.recv_timeout(TIMEOUT).unwrap();
    block_on(running).unwrap();
    block_on(pool.drain());
}

#[test]
fn cancellation_the_hand_off_sees_first_skips_the_operation_and_drops_its_closure() {
    let pool = BlockingPool::new(1, 1);
    let (release, running) = hold(&pool);
    let cancellation = Cancellation::new();
    let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let capture = CountDrop(Arc::clone(&drops));
    let mut admission = Box::pin(pool.spawn(
        move || unreachable!("a cancelled operation ran: {:p}", &capture),
        &cancellation,
    ));
    assert!(block_on(poll_once(&mut admission)).is_none());
    // Cancel without polling, so the waiter is still in line when the held operation finishes.
    cancellation.cancel();
    release.send(()).unwrap();
    block_on(running).unwrap();
    block_on(pool.drain());
    assert_eq!(drops.load(std::sync::atomic::Ordering::SeqCst), 1);
    let handle = block_on(admission).unwrap();
    assert!(matches!(block_on(handle), Err(TaskError::Cancelled)));
}

#[test]
fn cancellation_racing_the_hand_off_either_withdraws_or_starts_the_operation() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let pool = BlockingPool::new(1, 1);
    let mut outcomes = [0; 3];
    for _ in 0..200 {
        let (release, running) = hold(&pool);
        let cancellation = Cancellation::new();
        let drops = Arc::new(AtomicUsize::new(0));
        let ran = Arc::new(AtomicBool::new(false));
        let (capture, ran_flag) = (CountDrop(Arc::clone(&drops)), Arc::clone(&ran));
        let mut admission = Box::pin(pool.spawn(
            move || {
                let _capture = capture;
                ran_flag.store(true, Ordering::SeqCst);
            },
            &cancellation,
        ));
        assert!(block_on(poll_once(&mut admission)).is_none());
        thread::scope(|scope| {
            scope.spawn(|| cancellation.cancel());
            release.send(()).unwrap();
        });
        let outcome = match block_on(admission) {
            // Withdrawn from the line with its closure.
            Err(BlockingError::Cancelled) => 0,
            Ok(handle) => match block_on(handle) {
                Ok(()) => 1,
                // Taken by the hand-off after cancellation, which skips it.
                Err(TaskError::Cancelled) => 2,
                Err(error) => panic!("unexpected task error: {error:?}"),
            },
            Err(error) => panic!("unexpected admission error: {error:?}"),
        };
        outcomes[outcome] += 1;
        block_on(running).unwrap();
        block_on(pool.drain());
        assert_eq!(ran.load(Ordering::SeqCst), outcome == 1);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert!(pool.shared.state.lock().unwrap().waiters.is_empty());
    }
    assert_eq!(outcomes.iter().sum::<usize>(), 200);
}

#[test]
fn closing_wakes_a_parked_waiter_and_withdraws_it_without_running_its_closure() {
    use std::task::Context;

    let pool = BlockingPool::new(1, 1);
    let (release, running) = hold(&pool);
    let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let capture = CountDrop(Arc::clone(&drops));
    let mut waiting = std::pin::pin!(pool.spawn(
        move || unreachable!("a waiter withdrawn by closure ran: {:p}", &capture),
        &NEVER,
    ));
    let (wakes, waker) = CountWakes::new();
    let mut context = Context::from_waker(&waker);
    assert!(waiting.as_mut().poll(&mut context).is_pending());
    pool.close();
    // Closure wakes the parked waiter itself, which then withdraws and drops its closure unrun.
    wakes.wait_for(1);
    assert!(matches!(
        waiting.as_mut().poll(&mut context),
        Poll::Ready(Err(BlockingError::SchedulerClosed))
    ));
    assert_eq!(drops.load(std::sync::atomic::Ordering::SeqCst), 1);
    release.send(()).unwrap();
    block_on(running).unwrap();
}

#[test]
fn the_bound_holds_after_a_hand_off() {
    // One thread and room for one queued operation.
    let pool = BlockingPool::new(1, 2);
    let (release, running) = hold(&pool);
    let (started, start) = mpsc::channel();
    let (finish, finished) = mpsc::channel::<()>();
    let queued = block_on(pool.spawn(
        move || {
            started.send(()).unwrap();
            finished.recv_timeout(TIMEOUT).unwrap();
        },
        &NEVER,
    ))
    .unwrap();
    let mut handed_off = Box::pin(pool.spawn(|| 1, &NEVER));
    assert!(block_on(poll_once(&mut handed_off)).is_none());
    // The held operation's place passes to the waiter as the queued one starts, so both places stay taken.
    release.send(()).unwrap();
    block_on(running).unwrap();
    start.recv_timeout(TIMEOUT).unwrap();
    let handed_off = block_on(handed_off).unwrap();
    assert_eq!(pool.shared.state.lock().unwrap().outstanding, 2);
    let mut beyond = Box::pin(pool.spawn(|| 2, &NEVER));
    assert!(block_on(poll_once(&mut beyond)).is_none());
    finish.send(()).unwrap();
    block_on(queued).unwrap();
    assert_eq!(block_on(handed_off).unwrap(), 1);
    assert_eq!(block_on(block_on(beyond).unwrap()).unwrap(), 2);
    block_on(pool.drain());
    assert_eq!(pool.shared.state.lock().unwrap().outstanding, 0);
}

type Admission = Pin<Box<dyn Future<Output = Result<BlockingTask<()>, BlockingError>> + Send>>;

/// A waker whose last reference owns another task's pending admission of the same pool, as a task's waker owns its future.
struct OwnsAdmission {
    _admission: std::sync::Mutex<Admission>,
    wakes: std::sync::atomic::AtomicUsize,
}

impl std::task::Wake for OwnsAdmission {
    fn wake(self: Arc<Self>) {
        self.wakes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

#[test]
fn replacing_or_dropping_a_waker_that_owns_another_admission_does_not_deadlock() {
    use std::task::Context;

    // Re-poll to replace the waker, cancel to withdraw it, or drop the waiting future.
    for case in ["replace", "withdraw", "drop"] {
        let pool = Arc::new(BlockingPool::new(1, 1));
        let (release, running) = hold(&pool);
        let other = Arc::clone(&pool);
        let mut owned: Admission = Box::pin(async move { other.spawn(|| (), &NEVER).await });
        assert!(
            owned
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        let owner = Arc::new(OwnsAdmission {
            _admission: std::sync::Mutex::new(owned),
            wakes: std::sync::atomic::AtomicUsize::new(0),
        });
        let waker = Waker::from(Arc::clone(&owner));
        waker.wake_by_ref();
        assert_eq!(owner.wakes.load(std::sync::atomic::Ordering::SeqCst), 1);
        drop(owner);
        let token = Cancellation::new();
        let (waiting_pool, waiting_token) = (Arc::clone(&pool), token.clone());
        let mut waiting = Box::pin(async move { waiting_pool.spawn(|| 7, &waiting_token).await });
        assert!(
            waiting
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        // Only the line now holds the waker, and through it the other admission.
        drop(waker);
        if case == "withdraw" {
            token.cancel();
        }
        // Each releases the stored waker, whose drop drops the other admission, which locks the pool to leave the line.
        let (polled, poll) = mpsc::channel();
        thread::spawn(move || {
            let remaining = (case != "drop").then(|| {
                let pending = waiting
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending();
                (pending, waiting)
            });
            polled.send(remaining).unwrap();
        });
        let remaining = poll
            .recv_timeout(TIMEOUT)
            .expect("dropping a waker under the pool lock deadlocked");
        // Only a re-polled waiter stays in the line.
        assert_eq!(
            pool.shared.state.lock().unwrap().waiters.len(),
            usize::from(case == "replace")
        );
        release.send(()).unwrap();
        block_on(running).unwrap();
        if let Some((pending, waiting)) = remaining {
            assert_eq!(pending, case == "replace");
            if pending {
                assert_eq!(block_on(block_on(waiting).unwrap()).unwrap(), 7);
            }
        }
        block_on(pool.drain());
    }
}

#[test]
fn an_operation_finishing_after_closure_hands_its_place_to_no_waiter() {
    let pool = BlockingPool::new(1, 1);
    let (release, running) = hold(&pool);
    let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let capture = CountDrop(Arc::clone(&drops));
    let mut waiting = Box::pin(pool.spawn(
        move || unreachable!("a waiter behind a closed pool ran: {:p}", &capture),
        &NEVER,
    ));
    assert!(block_on(poll_once(&mut waiting)).is_none());
    pool.close();
    // The held operation finishes after closure, before the waiter polls again.
    release.send(()).unwrap();
    block_on(running).unwrap();
    block_on(pool.drain());
    assert!(matches!(
        block_on(waiting),
        Err(BlockingError::SchedulerClosed)
    ));
    assert_eq!(drops.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[test]
fn withdrawn_io_returns_its_input_with_the_admission_error() {
    for closed in [false, true] {
        let pool = BlockingPool::new(1, 1);
        let (release, running) = hold(&pool);
        let token = Cancellation::new();
        let buffer = vec![7; 8];
        let pointer = buffer.as_ptr();
        let mut waiting = Box::pin(pool.execute(buffer, &token, |_| -> io::Result<()> {
            panic!("withdrawn I/O ran");
        }));
        assert!(block_on(poll_once(&mut waiting)).is_none());
        if closed {
            pool.close();
        } else {
            token.cancel();
        }
        let (result, buffer) = block_on(waiting);
        match result {
            Err(OperationError::Io(error)) if closed => {
                assert_eq!(error.kind(), io::ErrorKind::BrokenPipe)
            }
            Err(OperationError::Cancelled(_)) if !closed => {}
            other => panic!("unexpected admission result: {:?}", other.err()),
        }
        assert_eq!(buffer.as_ptr(), pointer);
        assert!(pool.shared.state.lock().unwrap().waiters.is_empty());
        release.send(()).unwrap();
        block_on(running).unwrap();
    }
}

#[test]
fn immediate_admission_and_empty_drain_need_no_listeners_or_allocations() {
    use std::task::{Context, Waker};

    let pool = BlockingPool::new(1, 1);
    // Initialize worker synchronization and queue storage before measuring reuse.
    block_on(block_on(pool.submit(|| ())).unwrap())
        .unwrap()
        .unwrap();
    block_on(pool.drain());
    pool.shared.state.lock().unwrap().queue.reserve(1);
    let cancellation = Cancellation::new();
    let mut admission = pin!(pool.admit(&cancellation, false, || {
        assert_eq!(pool.shared.capacity.total_listeners(), 0);
        (
            Job {
                run: Box::new(|_| {}),
                submitted: false,
            },
            (),
        )
    }));
    let allocations = allocation_counter::measure(|| {
        assert!(matches!(
            admission
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Ok(()))
        ));
    });
    assert_eq!(allocations.count_total, 0);
    block_on(pool.drain());

    let allocations = allocation_counter::measure(|| {
        let mut drain = pin!(pool.drain());
        assert!(
            drain
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_ready()
        );
    });
    assert_eq!(allocations.count_total, 0);
}

#[test]
fn pending_admission_allocates_only_its_job_and_both_waits_unregister_on_drop() {
    use std::task::{Context, Waker};

    let pool = BlockingPool::new(1, 1);
    let (release, released) = mpsc::channel();
    let running =
        block_on(pool.spawn(move || released.recv_timeout(TIMEOUT).unwrap(), &NEVER)).unwrap();
    let cancellation = Cancellation::new();
    pool.shared.state.lock().unwrap().waiters.reserve(1);

    // Measure only waiter polling and destruction on this thread, not worker operations. A waiting admission holds its job, which it would otherwise make on admission: a boxed operation and one completion channel.
    let allocations = allocation_counter::measure(|| {
        for _ in 0..16 {
            let mut admission =
                pin!(pool.spawn(|| panic!("unadmitted operation ran"), &cancellation));
            let mut drain = pin!(pool.drain());
            for _ in 0..2 {
                assert!(
                    admission
                        .as_mut()
                        .poll(&mut Context::from_waker(Waker::noop()))
                        .is_pending()
                );
                assert!(
                    drain
                        .as_mut()
                        .poll(&mut Context::from_waker(Waker::noop()))
                        .is_pending()
                );
            }
            assert_eq!(pool.shared.state.lock().unwrap().waiters.len(), 1);
            assert_eq!(pool.shared.capacity.total_listeners(), 1);
        }
    });
    assert!(allocations.count_total <= 16 * 2, "{allocations:?}");
    assert!(pool.shared.state.lock().unwrap().waiters.is_empty());
    assert_eq!(pool.shared.capacity.total_listeners(), 0);
    release.send(()).unwrap();
    block_on(running).unwrap();
    block_on(pool.drain());
}

#[test]
fn submitted_jobs_survive_abandonment_and_shutdown_with_bounded_admission() {
    let pool = BlockingPool::new(1, 2);
    let (started, start) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let running = block_on(pool.spawn(
        move || {
            started.send(()).unwrap();
            released.recv_timeout(TIMEOUT).unwrap();
        },
        &NEVER,
    ))
    .unwrap();
    start.recv_timeout(TIMEOUT).unwrap();
    let (completed, completion) = mpsc::channel();
    let submitted = block_on(pool.submit(move || completed.send(()).unwrap())).unwrap();
    // Dropping a cleanup result cannot abandon execution, even while it remains queued.
    drop(submitted);
    let mut waiting = Box::pin(pool.submit(|| panic!("unadmitted operation must not run")));
    assert!(block_on(poll_once(&mut waiting)).is_none());
    let mut drained = Box::pin(pool.drain());
    assert!(block_on(poll_once(&mut drained)).is_none());
    pool.close();
    assert!(matches!(
        block_on(waiting),
        Err(BlockingError::SchedulerClosed)
    ));
    assert!(completion.try_recv().is_err());
    release.send(()).unwrap();
    block_on(running).unwrap();
    block_on(drained);
    completion.recv_timeout(TIMEOUT).unwrap();
}

#[test]
fn draining_waits_for_running_work_and_releases_capacity() {
    let pool = BlockingPool::new(1, 1);
    let (started, start) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let first = block_on(pool.submit(move || {
        started.send(()).unwrap();
        released.recv_timeout(TIMEOUT).unwrap();
    }))
    .unwrap();
    start.recv_timeout(TIMEOUT).unwrap();
    let mut waiting = Box::pin(pool.submit(|| 42));
    assert!(block_on(poll_once(&mut waiting)).is_none());
    let mut drain = Box::pin(pool.drain());
    assert!(block_on(poll_once(&mut drain)).is_none());
    release.send(()).unwrap();
    assert_eq!(block_on(block_on(waiting).unwrap()).unwrap().unwrap(), 42);
    block_on(first).unwrap().unwrap();
    block_on(drain);
}

struct DropGate {
    started: mpsc::Sender<()>,
    released: mpsc::Receiver<()>,
}

impl Drop for DropGate {
    fn drop(&mut self) {
        self.started.send(()).unwrap();
        self.released.recv_timeout(TIMEOUT).unwrap();
    }
}

#[test]
fn skipped_jobs_release_captures_before_reporting_completion() {
    for shutdown in [false, true] {
        let pool = BlockingPool::new(1, 2);
        let (release_worker, worker_released) = mpsc::channel();
        let (started, start) = mpsc::channel();
        let running = block_on(pool.spawn(
            move || {
                started.send(()).unwrap();
                worker_released.recv_timeout(TIMEOUT).unwrap();
            },
            &NEVER,
        ))
        .unwrap();
        start.recv_timeout(TIMEOUT).unwrap();

        let (started, start) = mpsc::channel();
        let (release_drop, released) = mpsc::channel();
        let captured = DropGate { started, released };
        let cancellation = Cancellation::new();
        let mut queued =
            Box::pin(block_on(pool.spawn(move || drop(captured), &cancellation)).unwrap());
        thread::scope(|scope| {
            let closing = if shutdown {
                Some(scope.spawn(|| pool.close()))
            } else {
                cancellation.cancel();
                release_worker.send(()).unwrap();
                None
            };
            start.recv_timeout(TIMEOUT).unwrap();
            assert!(block_on(poll_once(queued.as_mut())).is_none());
            release_drop.send(()).unwrap();
            assert!(matches!(block_on(queued), Err(TaskError::Cancelled)));
            if let Some(closing) = closing {
                closing.join().unwrap();
                release_worker.send(()).unwrap();
            }
        });
        block_on(running).unwrap();
    }
}

#[test]
fn admission_reports_worker_startup_failure() {
    let mut pool = BlockingPool::new(2, 2);
    pool.fail_start_at = Some(1);
    assert!(
        matches!(block_on(pool.spawn(|| (), &NEVER)), Err(BlockingError::Io(error)) if error.to_string() == "injected thread startup failure")
    );
    assert!(matches!(
        block_on(pool.spawn(|| (), &NEVER)),
        Err(BlockingError::SchedulerClosed)
    ));
}

#[test]
fn partial_startup_failure_closes_admission_and_releases_started_workers() {
    let pool = BlockingPool::new(2, 2);
    let (exited, exit) = mpsc::channel();
    let result = pool.start_with(|shared, identifier| {
        if identifier == 1 {
            return Err(io::Error::other("injected thread startup failure"));
        }
        let exited = exited.clone();
        thread::spawn(move || {
            work(shared);
            exited.send(()).unwrap();
        });
        Ok(())
    });
    assert!(
        matches!(result, Err(BlockingError::Io(error)) if error.to_string() == "injected thread startup failure")
    );
    exit.recv_timeout(TIMEOUT).unwrap();
    assert!(matches!(
        block_on(pool.spawn(|| (), &NEVER)),
        Err(BlockingError::SchedulerClosed)
    ));
    assert!(matches!(
        pool.start_with(|_, _| panic!("startup must not retry")),
        Err(BlockingError::Io(_))
    ));
}

#[test]
fn shutdown_during_startup_cannot_admit_work() {
    let pool = BlockingPool::new(1, 1);
    pool.start_with(|shared, _| {
        pool.close();
        thread::spawn(move || work(shared));
        Ok(())
    })
    .unwrap();
    assert!(matches!(
        block_on(pool.spawn(|| (), &NEVER)),
        Err(BlockingError::SchedulerClosed)
    ));
}

struct Destructor {
    shared: Arc<Shared>,
    dropped: mpsc::Sender<()>,
}

#[test]
fn dropping_a_queued_handle_on_another_thread_skips_execution_and_preserves_the_worker() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let pool = BlockingPool::new(1, 2);
    let (started, start) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let running = block_on(pool.spawn(
        move || {
            started.send(()).unwrap();
            released.recv_timeout(TIMEOUT).unwrap();
        },
        &NEVER,
    ))
    .unwrap();
    start.recv_timeout(TIMEOUT).unwrap();

    let (dropped, drops) = mpsc::channel();
    let captured = Destructor {
        shared: Arc::clone(&pool.shared),
        dropped,
    };
    let executed = Arc::new(AtomicBool::new(false));
    let observed = Arc::clone(&executed);
    let queued = block_on(pool.spawn(
        move || {
            observed.store(true, Ordering::SeqCst);
            drop(captured);
        },
        &NEVER,
    ))
    .unwrap();
    thread::spawn(move || drop(queued)).join().unwrap();
    assert!(drops.try_recv().is_err());
    release.send(()).unwrap();
    block_on(running).unwrap();
    drops.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(
        block_on(block_on(pool.spawn(|| 7, &NEVER)).unwrap()).unwrap(),
        7
    );
    assert!(!executed.load(Ordering::SeqCst));
    block_on(pool.drain());
}

impl Drop for Destructor {
    fn drop(&mut self) {
        // Taking the lock proves user destructors run outside it.
        drop(self.shared.state.lock().unwrap());
        self.dropped.send(()).unwrap();
        panic!("user destructor panic");
    }
}

#[test]
fn abandoned_result_panics_release_capacity_and_preserve_the_worker() {
    let pool = BlockingPool::new(1, 1);
    let (release, released) = mpsc::channel();
    let (started, start) = mpsc::channel();
    let (dropped, drops) = mpsc::channel();
    let output = Destructor {
        shared: pool.shared.clone(),
        dropped,
    };
    let job = block_on(pool.spawn(
        move || {
            started.send(()).unwrap();
            released.recv_timeout(TIMEOUT).unwrap();
            output
        },
        &NEVER,
    ))
    .unwrap();
    start.recv_timeout(TIMEOUT).unwrap();
    drop(job);
    release.send(()).unwrap();
    drops.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(
        block_on(block_on(pool.spawn(|| 7, &NEVER)).unwrap()).unwrap(),
        7
    );
}

#[test]
fn shutdown_catches_capture_destructor_panics_and_cancels_other_queued_jobs() {
    let pool = BlockingPool::new(1, 3);
    let (release, released) = mpsc::channel();
    let (started, start) = mpsc::channel();
    let first = block_on(pool.spawn(
        move || {
            started.send(()).unwrap();
            released.recv_timeout(TIMEOUT).unwrap();
        },
        &NEVER,
    ))
    .unwrap();
    start.recv_timeout(TIMEOUT).unwrap();
    let (dropped, drops) = mpsc::channel();
    let captured = Destructor {
        shared: pool.shared.clone(),
        dropped,
    };
    let second = block_on(pool.spawn(move || drop(captured), &NEVER)).unwrap();
    let third =
        block_on(pool.spawn(|| panic!("queued operation ran after shutdown"), &NEVER)).unwrap();
    let mut waiting = pin!(pool.spawn(|| (), &NEVER));
    assert!(block_on(poll_once(waiting.as_mut())).is_none());
    pool.close();
    drops.recv_timeout(TIMEOUT).unwrap();
    assert!(matches!(block_on(second), Err(TaskError::Cancelled)));
    assert!(matches!(block_on(third), Err(TaskError::Cancelled)));
    assert!(matches!(
        block_on(waiting),
        Err(BlockingError::SchedulerClosed)
    ));
    release.send(()).unwrap();
    block_on(first).unwrap();
}

#[test]
fn concurrent_first_admissions_share_one_startup() {
    let pool = BlockingPool::new(2, 2);
    thread::scope(|scope| {
        for value in 0..8 {
            let pool = &pool;
            scope.spawn(move || {
                assert_eq!(
                    block_on(block_on(pool.spawn(move || value, &NEVER)).unwrap()).unwrap(),
                    value
                )
            });
        }
    });
}

#[test]
fn io_cancellation_returns_owned_input_and_worker_panics_resume_in_the_waiter() {
    let pool = BlockingPool::new(1, 2);
    let (started, start) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let running = block_on(pool.spawn(
        move || {
            started.send(()).unwrap();
            released.recv_timeout(TIMEOUT).unwrap();
        },
        &NEVER,
    ))
    .unwrap();
    start.recv_timeout(TIMEOUT).unwrap();
    let token = Cancellation::new();
    let mut waiting = Box::pin(pool.execute(vec![7], &token, |_| -> io::Result<()> {
        panic!("cancelled I/O ran");
    }));
    assert!(block_on(poll_once(&mut waiting)).is_none());
    token.cancel();
    release.send(()).unwrap();
    let (result, buffer) = block_on(waiting);
    assert!(matches!(result, Err(OperationError::Cancelled(_))));
    assert_eq!(buffer, vec![7]);
    block_on(running).unwrap();
    let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
        block_on(pool.execute((), &NEVER, |_| -> io::Result<()> {
            std::panic::panic_any(String::from("I/O panic"));
        }))
    }));
    assert_eq!(
        *result.unwrap_err().downcast::<String>().unwrap(),
        "I/O panic"
    );
    assert_eq!(
        block_on(block_on(pool.spawn(|| 42, &NEVER)).unwrap()).unwrap(),
        42
    );
}

#[test]
fn shutdown_drain_waits_until_discarded_capture_destructors_finish() {
    let pool = BlockingPool::new(1, 2);
    let (started, start) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let running = block_on(pool.spawn(
        move || {
            started.send(()).unwrap();
            released.recv_timeout(TIMEOUT).unwrap();
        },
        &NEVER,
    ))
    .unwrap();
    start.recv_timeout(TIMEOUT).unwrap();
    let (started, start) = mpsc::channel();
    let (release_drop, released) = mpsc::channel();
    let capture = DropGate { started, released };
    let queued = block_on(pool.spawn(move || drop(capture), &NEVER)).unwrap();
    thread::scope(|scope| {
        let closing = scope.spawn(|| pool.close());
        start.recv_timeout(TIMEOUT).unwrap();
        release.send(()).unwrap();
        block_on(running).unwrap();
        let mut drain = Box::pin(pool.drain());
        assert!(block_on(poll_once(&mut drain)).is_none());
        release_drop.send(()).unwrap();
        closing.join().unwrap();
        block_on(drain);
        assert!(matches!(block_on(queued), Err(TaskError::Cancelled)));
    });
}

#[test]
fn panicking_unobserved_payloads_preserve_native_capacity_and_shutdown() {
    const CHILD: &str = "PROTOCOL_SCHEDULER_POOL_PANIC_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "blocking_pool::tests::panicking_unobserved_payloads_preserve_native_capacity_and_shutdown", "--nocapture"])
            .env(CHILD, "1").status().unwrap();
        assert!(status.success());
        return;
    }
    struct Payload;
    impl Drop for Payload {
        fn drop(&mut self) {
            panic!("panic payload destructor");
        }
    }
    struct Capture;
    impl Drop for Capture {
        fn drop(&mut self) {
            std::panic::panic_any(Payload);
        }
    }
    crate::test_support::run(|| {
        // A queued capture is destroyed synchronously during admission close.
        let pool = BlockingPool::new(1, 2);
        let (started, start) = mpsc::channel();
        let (release, released) = mpsc::channel();
        let running = block_on(pool.spawn(
            move || {
                started.send(()).unwrap();
                released.recv_timeout(TIMEOUT).unwrap();
            },
            &NEVER,
        ))
        .unwrap();
        start.recv_timeout(TIMEOUT).unwrap();
        let capture = Capture;
        let queued = block_on(pool.spawn(move || drop(capture), &NEVER)).unwrap();
        pool.close();
        assert!(matches!(block_on(queued), Err(TaskError::Cancelled)));
        release.send(()).unwrap();
        block_on(running).unwrap();
        block_on(pool.drain());

        // Both an abandoned result and an abandoned execution panic can create a second panic payload when destroyed on the worker.
        for panics in [false, true] {
            let pool = BlockingPool::new(1, 1);
            let (started, start) = mpsc::channel();
            let (release, released) = mpsc::channel();
            let task = block_on(pool.spawn(
                move || {
                    started.send(()).unwrap();
                    released.recv_timeout(TIMEOUT).unwrap();
                    if panics {
                        std::panic::panic_any(Capture);
                    }
                    Capture
                },
                &NEVER,
            ))
            .unwrap();
            start.recv_timeout(TIMEOUT).unwrap();
            drop(task);
            release.send(()).unwrap();
            block_on(pool.drain());
            assert_eq!(
                block_on(block_on(pool.spawn(|| 42, &NEVER)).unwrap()).unwrap(),
                42
            );
            pool.close();
            block_on(pool.drain());
        }
    });
}

#[test]
fn submitted_io_retains_its_buffer_and_capacity_after_unpolled_completion_drop() {
    block_on(async {
        let pool = BlockingPool::new(1, 1);
        let buffers = base_scheduler::HeapBufferPool::new(1, 8).unwrap();
        let buffer = buffers.try_acquire().unwrap();
        let (started, running) = mpsc::channel();
        let (release, released) = mpsc::channel();
        let completion = pool
            .execute_submit(buffer, &NEVER, move |buffer| {
                started.send(()).unwrap();
                released.recv_timeout(TIMEOUT).unwrap();
                buffer.as_mut().fill(42);
                Ok(8)
            })
            .await
            .unwrap();
        running.recv_timeout(TIMEOUT).unwrap();
        assert!(buffers.try_acquire().is_none());
        drop(completion);
        assert!(buffers.try_acquire().is_none());
        let cancellation = Cancellation::new();
        let mut waiting = pin!(pool.execute_submit(
            vec![7; 3],
            &cancellation,
            |_| -> io::Result<usize> { panic!("cancelled admission must not execute") }
        ));
        assert!(poll_once(waiting.as_mut()).await.is_none());
        cancellation.cancel();
        let (error, input) = waiting.await.err().unwrap();
        assert!(matches!(error, OperationError::Cancelled(_)));
        assert_eq!(input, [7; 3]);
        release.send(()).unwrap();
        let returned = buffers.acquire(&NEVER).await.unwrap();
        assert_eq!(returned.as_ref(), [42; 8]);
        pool.drain().await;
    });
}

#[test]
fn forgetting_an_accepted_completion_can_leak_storage_but_does_not_block_retirement() {
    block_on(async {
        let pool = BlockingPool::new(1, 1);
        let buffers = base_scheduler::HeapBufferPool::new(1, 8).unwrap();
        let buffer = buffers.try_acquire().unwrap();
        let completion = pool
            .execute_submit(buffer, &NEVER, |buffer| {
                buffer.as_mut().fill(42);
                Ok(8)
            })
            .await
            .unwrap();
        std::mem::forget(completion);
        pool.drain().await;
        assert!(buffers.try_acquire().is_none());
        // The forgotten completion still owns the returned input. Capacity belongs to live operations, not result collection.
        assert_eq!(pool.execute((), &NEVER, |_| Ok(42)).await.0.unwrap(), 42);
    });
}

// A submission that kept a unit for an admission at once gets it back when admission waits for capacity, and keeps it
// when admission is at once.
#[test]
fn a_submission_whose_admission_waits_gives_its_unit_back() {
    use base_scheduler::budget::{BUDGET_COUNT, budget, poll_proceed};
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    let mut spend = |count: u32| (0..count).for_each(|_| match poll_proceed(&mut context) {
        std::task::Poll::Ready(progress) => progress.made_progress(),
        std::task::Poll::Pending => panic!("the budget ran out early"),
    });
    for waits in [true, false] {
        let pool = BlockingPool::new(1, 1);
        let held = waits.then(|| hold(&pool));
        let mut submitting = Box::pin(pool.execute_submit_retiring((), &NEVER, |_| Ok(()), |_| {}, true));
        let (polled, left) = budget(|| {
            // Every unit spent, the last by the submission itself, which kept it.
            spend(BUDGET_COUNT);
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            let polled = submitting.as_mut().poll(&mut context);
            let left = poll_proceed(&mut context).map(|progress| progress.made_progress()).is_ready();
            (polled, left)
        });
        assert_eq!(polled.is_pending(), waits);
        assert_eq!(left, waits, "a unit left after an admission that waited: {waits}");
        if let Some((release, running)) = held {
            release.send(()).unwrap();
            block_on(running).unwrap();
        }
        let admitted = match polled {
            std::task::Poll::Ready(admitted) => admitted,
            std::task::Poll::Pending => block_on(submitting),
        };
        match admitted {
            Ok(completion) => block_on(completion).0.unwrap(),
            Err((error, _)) => panic!("admission failed: {error:?}"),
        }
        block_on(pool.drain());
    }
}

// An admission that waits for a caller that kept no unit for it gives nothing back.
#[test]
fn an_admission_that_waits_refunds_only_when_asked() {
    use base_scheduler::budget::{BUDGET_COUNT, budget, poll_proceed};
    let pool = BlockingPool::new(1, 1);
    let (release, running) = hold(&pool);
    let mut submitting = Box::pin(pool.execute_submit_retiring((), &NEVER, |_| Ok(()), |_| {}, false));
    let (polled, left) = budget(|| {
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        for _ in 0..BUDGET_COUNT {
            match poll_proceed(&mut context) {
                std::task::Poll::Ready(progress) => progress.made_progress(),
                std::task::Poll::Pending => panic!("the budget ran out early"),
            }
        }
        let polled = submitting.as_mut().poll(&mut context).is_pending();
        let left = poll_proceed(&mut context).map(|progress| progress.made_progress()).is_ready();
        (polled, left)
    });
    assert!(polled, "admission was at once");
    assert!(!left, "an admission that waited gave back a unit its caller never kept");
    release.send(()).unwrap();
    block_on(running).unwrap();
    match block_on(submitting) {
        Ok(completion) => block_on(completion).0.unwrap(),
        Err((error, _)) => panic!("admission failed: {error:?}"),
    }
    block_on(pool.drain());
}
