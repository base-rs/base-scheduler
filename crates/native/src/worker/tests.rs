// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::{
    Stuck, WorkerState, finish_idle_search, retry_after_rescue, search_result, take_stolen,
    yield_on_retry,
};
use crate::task_service::{Runnable, TaskState};
use crossbeam_deque::{Steal, Worker};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

#[derive(Default)]
struct Interrupts(AtomicUsize);

impl std::task::Wake for Interrupts {
    fn wake(self: std::sync::Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn local_worker_wake_clears_sleeping_without_interrupting_its_driver() {
    use std::{sync::Arc, task::Waker};
    let worker = worker_state();
    worker.thread.set(std::thread::current()).unwrap();
    let interrupts = Arc::new(Interrupts::default());
    worker
        .driver_waker
        .set(Waker::from(Arc::clone(&interrupts)))
        .unwrap();
    worker.sleeping.store(true, Ordering::SeqCst);

    assert!(worker.wake());
    assert!(!worker.sleeping.load(Ordering::SeqCst));
    assert_eq!(interrupts.0.load(Ordering::SeqCst), 0);
    assert!(!worker.wake());
}

#[test]
fn remote_wake_retains_the_unpark_token_and_interrupts_the_driver_once() {
    use std::{
        sync::{Arc, mpsc},
        task::Waker,
        thread,
        time::Duration,
    };
    let worker = Arc::new(worker_state());
    let interrupts = Arc::new(Interrupts::default());
    worker
        .driver_waker
        .set(Waker::from(Arc::clone(&interrupts)))
        .unwrap();
    let (ready, started) = mpsc::channel();
    let released = Arc::new(AtomicBool::new(false));
    let release = Arc::clone(&released);
    let (done, finished) = mpsc::channel();
    let target = Arc::clone(&worker);
    let handle = thread::spawn(move || {
        target.thread.set(thread::current()).unwrap();
        target.sleeping.store(true, Ordering::SeqCst);
        ready.send(()).unwrap();
        // Do not use a channel wait here: its implementation may consume Thread's unpark token.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !released.load(Ordering::Acquire) {
            assert!(std::time::Instant::now() < deadline);
            thread::yield_now();
        }
        // The test publishes the wake before park, so progress depends on retaining its token.
        thread::park_timeout(Duration::from_secs(30));
        done.send(()).unwrap();
    });
    started.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(worker.wake());
    assert!(!worker.wake());
    assert!(!worker.sleeping.load(Ordering::SeqCst));
    assert_eq!(interrupts.0.load(Ordering::SeqCst), 1);
    release.store(true, Ordering::Release);
    finished.recv_timeout(Duration::from_secs(5)).unwrap();
    handle.join().unwrap();
}

fn worker_state() -> WorkerState {
    let queues: crate::worker::Queues = std::array::from_fn(|_| Worker::new_fifo());
    WorkerState::new(
        queues.each_ref().map(Worker::stealer),
        8,
        std::time::Instant::now(),
    )
}

fn runnable() -> Runnable {
    let state = TaskState {
        worker: AtomicUsize::new(0),
        scoped: None,
    };
    let (runnable, _task) = async_task::Builder::new()
        .metadata(state)
        .spawn(|_| std::future::pending::<()>(), |_| {});
    runnable
}

#[test]
fn records_retry_separately_from_empty_and_success() {
    let mut retry = false;
    assert_eq!(take_stolen(Steal::<()>::Empty, &mut retry), None);
    assert!(!retry);

    assert_eq!(take_stolen(Steal::<()>::Retry, &mut retry), None);
    assert!(retry);

    assert_eq!(take_stolen(Steal::Success(()), &mut retry), Some(()));
    assert!(retry);
}

#[test]
fn search_reports_retry_only_when_a_queue_raced() {
    assert!(matches!(search_result(true), Steal::Retry));
    assert!(matches!(search_result(false), Steal::Empty));
}

#[test]
fn worker_yields_after_a_concurrent_steal_retry() {
    assert!(matches!(
        yield_on_retry(Steal::<crate::task_service::Runnable>::Retry),
        Steal::Retry
    ));
}

#[test]
fn idle_retry_restores_worker_sleep_state() {
    let worker = worker_state();
    worker.sleeping.store(true, Ordering::SeqCst);

    assert!(
        finish_idle_search(
            &worker,
            Steal::Retry,
            || panic!("retry results do not check whether the worker should park"),
            || panic!("retry results do not park"),
        )
        .is_none()
    );
    assert!(!worker.sleeping.load(Ordering::SeqCst));
}

#[test]
fn idle_success_restores_worker_state_and_returns_the_runnable() {
    let worker = worker_state();
    worker.sleeping.store(true, Ordering::SeqCst);

    let runnable = finish_idle_search(
        &worker,
        Steal::Success(runnable()),
        || panic!("successful results do not check whether the worker should park"),
        || panic!("successful results do not park"),
    )
    .expect("successful steal was discarded");
    assert!(!worker.sleeping.load(Ordering::SeqCst));
    drop(runnable);
}

#[test]
fn idle_empty_search_skips_park_after_shutdown() {
    let worker = worker_state();
    worker.sleeping.store(true, Ordering::SeqCst);

    let result = finish_idle_search(
        &worker,
        Steal::Empty,
        || false,
        || panic!("a shut down scheduler must not park its worker"),
    );

    assert!(result.is_none());
    assert!(!worker.sleeping.load(Ordering::SeqCst));
}

#[test]
fn idle_empty_search_parks_while_scheduler_is_running() {
    let worker = worker_state();
    let parked = AtomicBool::new(false);
    worker.sleeping.store(true, Ordering::SeqCst);

    let result = finish_idle_search(
        &worker,
        Steal::Empty,
        || true,
        || parked.store(true, Ordering::SeqCst),
    );

    assert!(result.is_none());
    assert!(parked.load(Ordering::SeqCst));
    assert!(!worker.sleeping.load(Ordering::SeqCst));
}

#[test]
fn batch_search_admits_incoming_tasks_before_local_work() {
    use super::{LocalWorker, search};
    use crate::task_service::{Shared, TaskService};
    use futures_lite::future::block_on;
    use std::sync::Arc;
    let queues = std::array::from_fn(|_| Worker::new_fifo());
    let shared = Arc::new(Shared::new(std::slice::from_ref(&queues), 8, false));
    let service = TaskService {
        shared: Arc::clone(&shared),
    };
    let local = LocalWorker::new(0, Arc::downgrade(&shared), queues, shared.source);
    let task = service.spawn(async {}).unwrap();
    search(&shared, &local, 1).success().unwrap().run();
    shared.retire_runnable();
    block_on(task).unwrap();
    assert!(matches!(search(&shared, &local, 1), Steal::Empty));
}

#[test]
fn nested_admission_distributes_tasks_instead_of_inheriting_the_worker() {
    use super::{CURRENT_WORKER, LocalWorker};
    use crate::task_service::{Shared, TaskService};
    use futures_lite::future::block_on;
    use std::sync::Arc;

    struct WorkerContext;
    impl Drop for WorkerContext {
        fn drop(&mut self) {
            CURRENT_WORKER.with(|current| current.take());
        }
    }

    let mut queues = (0..3)
        .map(|_| std::array::from_fn(|_| Worker::new_fifo()))
        .collect::<Vec<_>>();
    let shared = Arc::new(Shared::new(&queues, 8, false));
    let service = TaskService {
        shared: Arc::clone(&shared),
    };
    CURRENT_WORKER.with(|context| {
        assert!(context.borrow().is_none());
        context.replace(Some(LocalWorker::new(
            0,
            Arc::downgrade(&shared),
            queues.remove(0),
            shared.source,
        )));
    });
    let context = WorkerContext;
    let tasks = (0..6)
        .map(|_| service.spawn(async { 42 }).unwrap())
        .collect::<Vec<_>>();
    for _ in 0..2 {
        let runnable = CURRENT_WORKER
            .with(|current| current.borrow().as_ref().unwrap().ready().pop().unwrap());
        runnable.run();
        shared.retire_runnable();
        for worker in &shared.workers[1..] {
            worker.incoming.steal().success().unwrap().run();
            shared.retire_runnable();
        }
    }
    assert!(
        shared
            .workers
            .iter()
            .all(|worker| worker.incoming.is_empty())
    );
    assert!(CURRENT_WORKER.with(|current| current.borrow().as_ref().unwrap().ready().is_empty()));
    drop(context);
    for task in tasks {
        assert_eq!(block_on(task).unwrap(), 42);
    }
    block_on(service.drain());
}

#[test]
fn idle_worker_steals_remote_wakes_when_preferred_worker_is_busy() {
    use super::{LocalWorker, search};
    use crate::task_service::{Shared, TaskService};
    use futures_lite::future::block_on;
    use std::sync::Arc;
    let mut queues: Vec<crate::worker::Queues> = (0..2)
        .map(|_| std::array::from_fn(|_| Worker::new_fifo()))
        .collect();
    let shared = Arc::new(Shared::new(&queues, 8, false));
    let service = TaskService {
        shared: Arc::clone(&shared),
    };
    let local = LocalWorker::new(0, Arc::downgrade(&shared), queues.remove(0), shared.source);
    let first = service.spawn(async {}).unwrap();
    shared.workers[0].incoming.steal().success().unwrap().run();
    shared.retire_runnable();
    block_on(first).unwrap();
    // The victim has no local work, but a real scheduled runnable has reached its inbox.
    let task = service.spawn(async {}).unwrap();
    search(&shared, &local, 1).success().unwrap().run();
    shared.retire_runnable();
    block_on(task).unwrap();
    assert!(matches!(search(&shared, &local, 1), Steal::Empty));
}

#[test]
fn idle_worker_can_steal_both_ready_generations() {
    use super::{LocalWorker, search};
    use crate::task_service::{Shared, TaskService};
    use futures_lite::future::block_on;
    use std::sync::Arc;
    let mut queues: Vec<crate::worker::Queues> = (0..2)
        .map(|_| std::array::from_fn(|_| Worker::new_fifo()))
        .collect();
    let shared = Arc::new(Shared::new(&queues, 8, false));
    let service = TaskService {
        shared: Arc::clone(&shared),
    };
    let local = LocalWorker::new(0, Arc::downgrade(&shared), queues.remove(0), shared.source);
    for queue in &queues[0] {
        let first = service.spawn(async {}).unwrap();
        shared.workers[0].incoming.steal().success().unwrap().run();
        shared.retire_runnable();
        block_on(first).unwrap();
        let task = service.spawn(async {}).unwrap();
        let runnable = shared.workers[1].incoming.steal().success().unwrap();
        queue.push(runnable);
        search(&shared, &local, 1).success().unwrap().run();
        shared.retire_runnable();
        block_on(task).unwrap();
    }
    assert!(matches!(search(&shared, &local, 1), Steal::Empty));
}

#[test]
fn idle_recheck_finds_work_published_after_a_quiescent_search() {
    quiescent_publication(false);
}

#[test]
fn publication_after_the_idle_recheck_retains_a_wake() {
    quiescent_publication(true);
}

fn quiescent_publication(after_recheck: bool) {
    use super::{LocalWorker, search};
    use crate::task_service::{Shared, TaskService};
    use futures_lite::future::block_on;
    use std::{
        sync::{Arc, mpsc},
        thread,
        time::{Duration, Instant},
    };

    let mut queues = (0..2)
        .map(|_| std::array::from_fn(|_| Worker::new_fifo()))
        .collect::<Vec<_>>();
    let shared = Arc::new(Shared::new(&queues, 8, false));
    let service = TaskService {
        shared: Arc::clone(&shared),
    };
    // Advance admission so the next task belongs to the other worker.
    let first = service.spawn(async {}).unwrap();
    shared.workers[0].incoming.steal().success().unwrap().run();
    shared.retire_runnable();
    block_on(first).unwrap();

    let local = LocalWorker::new(0, Arc::downgrade(&shared), queues.remove(0), shared.source);
    let published = Arc::new(AtomicBool::new(false));
    let (searching, searched) = mpsc::channel();
    let (finished, completion) = mpsc::channel();
    let target = Arc::clone(&shared);
    let release = Arc::clone(&published);
    let handle = thread::spawn(move || {
        let worker = &target.workers[0];
        worker.thread.set(thread::current()).unwrap();
        assert!(matches!(search(&target, &local, 1), Steal::Empty));
        if after_recheck {
            worker.sleeping.store(true, Ordering::SeqCst);
            std::sync::atomic::fence(Ordering::SeqCst);
            assert!(matches!(search(&target, &local, 1), Steal::Empty));
        }
        searching.send(()).unwrap();
        // Channel receives can consume Thread's unpark token. Keep it available for the actual park below.
        let deadline = Instant::now() + Duration::from_secs(5);
        while !release.load(Ordering::Acquire) {
            assert!(
                Instant::now() < deadline,
                "task publication deadline exceeded"
            );
            std::hint::spin_loop();
        }
        let result = if after_recheck {
            assert!(!worker.sleeping.load(Ordering::SeqCst));
            Steal::Empty
        } else {
            worker.sleeping.store(true, Ordering::SeqCst);
            std::sync::atomic::fence(Ordering::SeqCst);
            search(&target, &local, 1)
        };
        let runnable = finish_idle_search(
            worker,
            result,
            || true,
            || {
                assert!(
                    after_recheck,
                    "the idle recheck must find the published task"
                );
                thread::park_timeout(Duration::from_secs(30));
            },
        )
        .unwrap_or_else(|| search(&target, &local, 1).success().unwrap());
        assert!(!worker.sleeping.load(Ordering::SeqCst));
        runnable.run();
        target.retire_runnable();
        finished.send(()).unwrap();
    });

    searched.recv_timeout(Duration::from_secs(5)).unwrap();
    let task = service.spawn(async { 42 }).unwrap();
    published.store(true, Ordering::Release);
    completion.recv_timeout(Duration::from_secs(5)).unwrap();
    handle.join().unwrap();
    assert_eq!(block_on(task).unwrap(), 42);
    block_on(service.drain());
}

#[test]
fn idle_wake_falls_back_when_the_preferred_worker_is_busy() {
    use crate::task_service::Shared;
    let queues = std::array::from_fn::<_, 2, _>(|_| std::array::from_fn(|_| Worker::new_fifo()));
    let shared = Shared::new(&queues, 8, false);
    let idle = &shared.workers[1];
    idle.thread.set(std::thread::current()).unwrap();
    idle.sleeping.store(true, Ordering::SeqCst);

    shared.wake_idle(0);

    assert!(!idle.sleeping.load(Ordering::SeqCst));
    // A concurrent wake may clear sleeping before the worker leaves its wait. Repeating the scan in that interval must also be harmless.
    shared.wake_idle(0);
    assert!(!idle.sleeping.load(Ordering::SeqCst));

    // A ready batch can request help without preferring a worker.
    idle.sleeping.store(true, Ordering::SeqCst);
    shared.wake_idle(usize::MAX);
    assert!(!idle.sleeping.load(Ordering::SeqCst));
}

#[test]
fn idle_wake_prefers_the_requested_sleeping_worker() {
    use crate::task_service::Shared;
    let queues = std::array::from_fn::<_, 2, _>(|_| std::array::from_fn(|_| Worker::new_fifo()));
    let shared = Shared::new(&queues, 8, false);
    for worker in &shared.workers {
        worker.thread.set(std::thread::current()).unwrap();
        worker.sleeping.store(true, Ordering::SeqCst);
    }

    shared.wake_idle(1);

    assert!(shared.workers[0].sleeping.load(Ordering::SeqCst));
    assert!(!shared.workers[1].sleeping.load(Ordering::SeqCst));
    shared.wake_all_fenced();
}

#[test]
fn a_nonblocking_turn_without_a_driver_does_not_park() {
    super::drive(&mut None, Some(std::time::Duration::ZERO));
}

// A driverless worker idle with a pending timer parks until its deadline. Workers reach this only if they compute the wait before the deadline passes, so it is covered here directly.
#[test]
fn a_timed_turn_without_a_driver_parks_until_its_timeout() {
    // Nothing unparks this thread: a park without its timeout would hang until the watchdog.
    crate::test_support::run(|| {
        super::drive(&mut None, Some(std::time::Duration::from_millis(1)));
    });
}

#[test]
fn a_rescue_turns_an_empty_idle_search_into_a_retry() {
    assert!(matches!(
        retry_after_rescue(true, Steal::Empty),
        Steal::Retry
    ));
    assert!(matches!(
        retry_after_rescue(false, Steal::Empty),
        Steal::Empty
    ));
    assert!(retry_after_rescue(true, Steal::Success(runnable())).is_success());
}

#[test]
fn wakes_skip_a_stuck_preferred_worker() {
    use super::{CURRENT_WORKER, LocalWorker, schedule, unstuck};
    use crate::task_service::Shared;
    use std::sync::Arc;

    let mut queues = (0..3)
        .map(|_| std::array::from_fn(|_| Worker::new_fifo()))
        .collect::<Vec<_>>();
    let shared = Arc::new(Shared::new(&queues, 8, true));
    let preferring = |worker: usize| {
        let runnable = runnable();
        runnable.metadata().worker.store(worker, Ordering::Relaxed);
        runnable
    };

    // A remote wake goes to the next worker that is not stuck, or stays put if every worker is.
    shared.workers[1].set_stuck(Some(Stuck::Poll));
    assert_eq!(unstuck(&shared, 1), 2);
    schedule(&shared, preferring(1));
    assert!(shared.workers[1].incoming.is_empty());
    assert_eq!(shared.workers[2].incoming.len(), 1);
    shared.workers[2].set_stuck(Some(Stuck::Batch));
    assert_eq!(unstuck(&shared, 1), 0);
    for worker in &shared.workers {
        worker.set_stuck(Some(Stuck::Poll));
    }
    assert_eq!(unstuck(&shared, 1), 1);
    for worker in &shared.workers {
        worker.set_stuck(None);
    }

    // On a worker of the same scheduler, a task preferring a stuck worker stays with the current worker.
    CURRENT_WORKER.with(|context| {
        context.replace(Some(LocalWorker::new(
            0,
            Arc::downgrade(&shared),
            queues.remove(0),
            shared.source,
        )));
    });
    shared.workers[1].set_stuck(Some(Stuck::Poll));
    schedule(&shared, preferring(1));
    shared.workers[1].set_stuck(None);
    // A healthy preferred worker still receives the wake in its inbox.
    schedule(&shared, preferring(1));
    let local = CURRENT_WORKER.with(|context| context.take()).unwrap();
    assert_eq!(local.ready().len(), 1);
    assert_eq!(shared.workers[1].incoming.len(), 1);
}

#[test]
fn driver_turn_wakes_stay_on_the_dispatching_worker() {
    use super::{CURRENT_WORKER, DRIVING, LocalWorker, schedule};
    use crate::task_service::Shared;
    use std::{sync::Arc, time::Duration};

    let mut queues = (0..2)
        .map(|_| std::array::from_fn(|_| Worker::new_fifo()))
        .collect::<Vec<_>>();
    let shared = Arc::new(Shared::new(&queues, 8, false));
    let preferring = |worker: usize| {
        let runnable = runnable();
        runnable.metadata().worker.store(worker, Ordering::Relaxed);
        runnable
    };
    CURRENT_WORKER.with(|context| {
        context.replace(Some(LocalWorker::new(
            0,
            Arc::downgrade(&shared),
            queues.remove(0),
            shared.source,
        )));
    });

    // A wake published by this worker's driver turn stays here, next to the registration that produced it.
    DRIVING.set(true);
    schedule(&shared, preferring(1));
    DRIVING.set(false);
    // A wake from a task poll still follows the task's last polling worker.
    schedule(&shared, preferring(1));

    // `drive` marks the turn itself: a wake published by the driver's turn stays here, and the flag is clear again afterwards.
    struct Dispatching<'a>(&'a Arc<Shared>, Option<Runnable>);
    impl base_scheduler_selector::SelectorWorker for Dispatching<'_> {
        fn waker(&self) -> std::task::Waker {
            std::task::Waker::noop().clone()
        }
        fn close(&mut self) {}
        fn turn(&mut self, _timeout: Option<Duration>) -> std::io::Result<bool> {
            schedule(self.0, self.1.take().expect("one turn"));
            Ok(false)
        }
    }
    let mut dispatching = Dispatching(&shared, Some(preferring(1)));
    let mut driver: Option<&mut dyn base_scheduler_selector::SelectorWorker> =
        Some(&mut dispatching);
    super::drive(&mut driver, Some(Duration::ZERO));
    assert!(driver.is_some());
    assert!(!DRIVING.get());
    let local = CURRENT_WORKER.with(|context| context.take()).unwrap();
    assert_eq!(local.ready().len(), 2);
    assert_eq!(shared.workers[1].incoming.len(), 1);

    // Without a worker on the thread, the flag alone does not keep the task.
    DRIVING.set(true);
    schedule(&shared, preferring(1));
    DRIVING.set(false);
    assert_eq!(shared.workers[1].incoming.len(), 2);
}

/// The state of `count` workers: the local worker 0, and the queues of the others, which the tests fill.
fn workers(
    count: usize,
) -> (
    std::sync::Arc<crate::task_service::Shared>,
    crate::task_service::TaskService,
    super::LocalWorker,
    Vec<crate::worker::Queues>,
) {
    workers_rescuing(count, true)
}

/// As `workers`, with stall rescue on or off.
fn workers_rescuing(
    count: usize,
    rescue: bool,
) -> (
    std::sync::Arc<crate::task_service::Shared>,
    crate::task_service::TaskService,
    super::LocalWorker,
    Vec<crate::worker::Queues>,
) {
    use crate::task_service::{Shared, TaskService};
    use std::sync::Arc;
    let mut queues: Vec<crate::worker::Queues> = (0..count)
        .map(|_| std::array::from_fn(|_| Worker::new_fifo()))
        .collect();
    let shared = Arc::new(Shared::new(&queues, 8, rescue));
    let service = TaskService {
        shared: Arc::clone(&shared),
    };
    let local =
        super::LocalWorker::new(0, Arc::downgrade(&shared), queues.remove(0), shared.source);
    (shared, service, local, queues)
}

fn two_workers() -> (
    std::sync::Arc<crate::task_service::Shared>,
    crate::task_service::TaskService,
    super::LocalWorker,
    crate::worker::Queues,
) {
    let (shared, service, local, mut victims) = workers(2);
    (shared, service, local, victims.remove(0))
}

/// A spawned task, placed in `queue` as if worker `victim` had woken it locally.
fn queued_on(
    shared: &crate::task_service::Shared,
    service: &crate::task_service::TaskService,
    victim: usize,
    queue: &Worker<Runnable>,
) -> crate::native_task::NativeTask<()> {
    // Spawns go to the workers' inboxes in turn; run those that land elsewhere.
    loop {
        let task = service.spawn(async {}).unwrap();
        if let Some(runnable) = shared.workers[victim].incoming.steal().success() {
            queue.push(runnable);
            return task;
        }
        let landed = shared
            .workers
            .iter()
            .find_map(|worker| worker.incoming.steal().success())
            .unwrap();
        landed.run();
        shared.retire_runnable();
        futures_lite::future::block_on(task).unwrap();
    }
}

fn queued(
    shared: &crate::task_service::Shared,
    service: &crate::task_service::TaskService,
    queue: &Worker<Runnable>,
) -> crate::native_task::NativeTask<()> {
    queued_on(shared, service, 1, queue)
}

/// Run a task queued on another worker, as a worker that took it would.
fn ran(
    shared: &crate::task_service::Shared,
    queue: &Worker<Runnable>,
    task: crate::native_task::NativeTask<()>,
) {
    queue.pop().unwrap().run();
    shared.retire_runnable();
    futures_lite::future::block_on(task).unwrap();
}

#[test]
fn idle_workers_leave_an_affine_workers_local_queues_until_it_is_stuck() {
    use super::search;
    use futures_lite::future::block_on;
    let (shared, service, local, victim) = two_workers();
    shared.workers[1].affine.store(true, Ordering::Relaxed);
    shared.affine.store(true, Ordering::Relaxed);
    for queue in &victim {
        let task = queued(&shared, &service, queue);
        assert!(matches!(search(&shared, &local, 1), Steal::Empty));
        // Marked stuck by the monitor, its queues are open.
        shared.workers[1].set_stuck(Some(Stuck::Poll));
        search(&shared, &local, 1).success().unwrap().run();
        shared.retire_runnable();
        block_on(task).unwrap();
        shared.workers[1].set_stuck(None);
    }
    // Its inbox, of tasks woken elsewhere, stays open throughout.
    let task = queued(&shared, &service, &victim[0]);
    shared.workers[1].incoming.push(victim[0].pop().unwrap());
    search(&shared, &local, 1).success().unwrap().run();
    shared.retire_runnable();
    block_on(task).unwrap();
}

#[test]
fn the_monitor_judges_an_affine_worker_stuck_after_holding_tasks_for_the_stall_without_a_turn() {
    use crate::monitor::{LOOK, STALL, State};
    use crate::worker_timers::NO_DEADLINE;
    let (shared, service, local, victim) = two_workers();
    let mut state = State::new(&shared);
    let task = queued(&shared, &service, &victim[0]);
    assert_eq!(state.pass(&shared, 100), NO_DEADLINE, "no affine worker");
    shared.affine.store(true, Ordering::Relaxed);
    assert_eq!(
        state.pass(&shared, 100),
        NO_DEADLINE,
        "worker 1 is not affine"
    );
    assert!(!shared.monitor.is_watching());
    shared.workers[1].affine.store(true, Ordering::Relaxed);
    // Watching, it looks again within half the threshold, or when the judgment is due if sooner.
    assert_eq!(state.pass(&shared, 100), 100 + LOOK);
    assert!(shared.monitor.is_watching());
    assert_eq!(state.pass(&shared, 100 + LOOK / 2), 100 + LOOK / 2 + LOOK);
    assert_eq!(state.pass(&shared, 100 + STALL - LOOK / 2), 100 + STALL);
    assert_eq!(shared.workers[1].stuck(), None);
    // Worker 0 is idle; this thread stands in for it, so waking it needs no unpark.
    shared.workers[0]
        .thread
        .set(std::thread::current())
        .unwrap();
    shared.workers[0].set_sleeping(true);
    // Held for the stall at one heartbeat, it is marked, and an idle worker is woken to take its tasks, at each look while it holds them.
    assert_eq!(state.pass(&shared, 100 + STALL), 100 + STALL + LOOK);
    assert!(shared.workers[1].stuck().is_some());
    assert!(!shared.workers[0].is_sleeping());
    shared.workers[0].set_sleeping(true);
    assert_eq!(
        state.pass(&shared, 100 + STALL + LOOK),
        100 + STALL + LOOK * 2
    );
    assert!(!shared.workers[0].is_sleeping());
    // A turn boundary ends the mark, and starts the watch again.
    shared.workers[1].beat();
    assert_eq!(state.pass(&shared, 200 + STALL * 2), 200 + STALL * 2 + LOOK);
    assert_eq!(shared.workers[1].stuck(), None);
    assert_eq!(
        state.pass(&shared, 200 + STALL * 3 - LOOK / 2),
        200 + STALL * 3
    );
    // Nothing to watch on a sleeping worker.
    shared.workers[1].set_sleeping(true);
    assert_eq!(state.pass(&shared, 300 + STALL * 3), 300 + STALL * 3 + LOOK);
    assert_eq!(shared.workers[1].stuck(), None);
    shared.workers[1].set_sleeping(false);
    // Its tasks still wait for it, unmarked: none is taken.
    assert!(matches!(super::search(&shared, &local, 1), Steal::Empty));
    ran(&shared, &victim[0], task);
}

#[test]
fn a_busy_affine_worker_does_not_hide_a_stuck_one() {
    use crate::monitor::{LOOK, STALL, State};
    let (shared, service, _local, victims) = workers(3);
    let mut state = State::new(&shared);
    shared.affine.store(true, Ordering::Relaxed);
    for worker in &shared.workers[1..] {
        worker.affine.store(true, Ordering::Relaxed);
    }
    // Worker 1 keeps reaching turn boundaries; worker 2 holds its tasks without one.
    let tasks = [
        queued_on(&shared, &service, 1, &victims[0][0]),
        queued_on(&shared, &service, 2, &victims[1][0]),
    ];
    assert_eq!(state.pass(&shared, 0), LOOK);
    shared.workers[1].beat();
    assert_eq!(state.pass(&shared, LOOK), LOOK * 2);
    shared.workers[1].beat();
    assert_eq!(state.pass(&shared, STALL), STALL + LOOK);
    assert_eq!(shared.workers[1].stuck(), None);
    assert!(shared.workers[2].stuck().is_some());
    let [first, second] = tasks;
    ran(&shared, &victims[0][0], first);
    ran(&shared, &victims[1][0], second);
}

#[test]
fn the_monitor_watches_while_an_affine_worker_is_awake() {
    use crate::monitor::{LOOK, State};
    use crate::worker_timers::NO_DEADLINE;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    #[derive(Default)]
    struct Probe(AtomicUsize);
    impl std::task::Wake for Probe {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let (shared, service, _local, victim) = two_workers();
    let probe = Arc::new(Probe::default());
    shared
        .monitor
        .register(std::task::Waker::from(Arc::clone(&probe)));
    let mut state = State::new(&shared);
    shared.affine.store(true, Ordering::Relaxed);
    shared.workers[1].affine.store(true, Ordering::Relaxed);
    // This thread stands in for worker 1, so waking it needs no unpark.
    let worker = &shared.workers[1];
    worker.thread.set(std::thread::current()).unwrap();
    let asleep = || super::asleep(worker);
    // Worker 1 keeps a task, its first since it slept: the monitor, not watching, is woken, once.
    let task = queued(&shared, &service, &victim[0]);
    super::wake_for_local(&shared, 1, 1);
    assert!(shared.monitor.is_watching());
    assert_eq!(probe.0.load(Ordering::SeqCst), 1);
    // The next task it keeps, until it is next stored asleep, neither loads the monitor's flag nor wakes it: shown by clearing the flag here, which the monitor itself does only after seeing the worker asleep, a state the protocol excludes while the worker is awake.
    shared.monitor.forget_watching();
    super::wake_for_local(&shared, 1, 1);
    assert!(!shared.monitor.is_watching());
    assert_eq!(probe.0.load(Ordering::SeqCst), 1);
    // The look watches on, finding it awake.
    assert_eq!(state.pass(&shared, 0), LOOK);
    assert!(shared.monitor.is_watching());
    // Awake, holding nothing, it is watched on.
    ran(&shared, &victim[0], task);
    assert_eq!(state.pass(&shared, LOOK), LOOK * 2);
    // Asleep, it is found by the first look, which watches on; the second stops.
    asleep();
    assert_eq!(state.pass(&shared, LOOK * 2), LOOK * 3);
    assert!(shared.monitor.is_watching());
    assert_eq!(state.pass(&shared, LOOK * 3), NO_DEADLINE);
    assert!(!shared.monitor.is_watching());
    // Stopped, it is not quiet: a pass for timers, which finds none awake, does not watch.
    shared.monitor.unpark();
    assert_eq!(state.pass(&shared, LOOK * 4), NO_DEADLINE);
    assert_eq!(probe.0.load(Ordering::SeqCst), 2);
    // A task it wakes in its idle turn, its first since it slept, clears its flag and wakes the monitor.
    let task = queued(&shared, &service, &victim[0]);
    super::wake_for_local(&shared, 1, 1);
    assert!(!worker.is_sleeping());
    assert_eq!(probe.0.load(Ordering::SeqCst), 3);
    assert_eq!(state.pass(&shared, LOOK * 5), LOOK * 6);
    ran(&shared, &victim[0], task);
    // A task queued as the monitor stops, after the first look found it asleep, is seen by the look that stops, which watches on, whatever its flag says.
    asleep();
    assert_eq!(state.pass(&shared, LOOK * 6), LOOK * 7);
    let task = queued(&shared, &service, &victim[0]);
    worker.set_sleeping(true);
    assert_eq!(state.pass(&shared, LOOK * 7), LOOK * 8);
    assert!(shared.monitor.is_watching());
    ran(&shared, &victim[0], task);
    // Awake again before shutdown wakes every worker.
    worker.set_sleeping(false);
}

#[test]
fn a_look_runs_the_timer_pass_only_when_it_marks_a_worker() {
    use crate::monitor::{LOOK, STALL, State};
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    #[derive(Default)]
    struct Probe(AtomicUsize);
    impl std::task::Wake for Probe {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let (shared, service, _local, victim) = two_workers();
    let probe = Arc::new(Probe::default());
    let mut state = State::new(&shared);
    shared.affine.store(true, Ordering::Relaxed);
    shared.workers[1].affine.store(true, Ordering::Relaxed);
    // The timer's deadline, read before the passes' clock, so that it is due by their times however long the test takes to reach them.
    let due = crate::worker_timers::now(&shared);
    let start = crate::worker_timers::clock(&shared);
    // Worker 1 holds a task; with no timers, the timer pass is next due when woken.
    let task = queued(&shared, &service, &victim[0]);
    assert_eq!(state.pass(&shared, start), start + LOOK);
    // It turns, still holding the task, and a timer falls due on it, whose wake for timers the monitor has spent.
    shared.workers[1].beat();
    shared.timer_next.store(1, Ordering::Relaxed);
    let registration =
        crate::worker_timers::register(&shared, due, std::task::Waker::from(Arc::clone(&probe)))
            .unwrap();
    shared.monitor.forget_wake_for_timers();
    assert_eq!(state.pass(&shared, start + LOOK), start + LOOK * 2);
    // Overdue for the stall, the timer is left by a pass that only looks, which marks no worker, the turn having restarted the hold.
    state.pass(&shared, start + STALL + LOOK / 2);
    assert_eq!(shared.workers[1].stuck(), None);
    assert_eq!(probe.0.load(Ordering::SeqCst), 0);
    // The look that marks the worker runs the timer pass in the same pass, which fires the timer.
    state.pass(&shared, start + LOOK + STALL);
    assert!(shared.workers[1].stuck().is_some());
    assert_eq!(probe.0.load(Ordering::SeqCst), 1);
    drop(registration);
    ran(&shared, &victim[0], task);
}

#[test]
fn a_look_ends_the_mark_of_an_affine_worker_that_turns_or_sleeps() {
    use crate::monitor::{LOOK, STALL, State};
    let (shared, service, _local, victim) = two_workers();
    let mut state = State::new(&shared);
    shared.affine.store(true, Ordering::Relaxed);
    shared.workers[1].affine.store(true, Ordering::Relaxed);
    let worker = &shared.workers[1];
    // Marked after holding a task for the stall, at one heartbeat, and then drained.
    let task = queued(&shared, &service, &victim[0]);
    state.pass(&shared, 0);
    state.pass(&shared, STALL);
    assert_eq!(worker.stuck(), Some(Stuck::Unclassified));
    ran(&shared, &victim[0], task);
    // A look while it holds nothing, at the same heartbeat, keeps the mark.
    assert_eq!(state.look(&shared, STALL + LOOK), (STALL + LOOK * 2, false));
    assert_eq!(worker.stuck(), Some(Stuck::Unclassified));
    // It turns: the next look ends the mark, though no timer pass follows it.
    worker.beat();
    assert_eq!(
        state.look(&shared, STALL + LOOK * 2),
        (STALL + LOOK * 3, false)
    );
    assert_eq!(worker.stuck(), None);
    // Marked again, in idle code, and then asleep: the next look ends that mark too, keeping its class until then.
    let task = queued(&shared, &service, &victim[0]);
    worker.heartbeat.idle.store(true, Ordering::Relaxed);
    let start = STALL + LOOK * 3;
    assert_eq!(state.look(&shared, start), (start + LOOK, false));
    assert_eq!(
        state.look(&shared, start + STALL),
        (start + STALL + LOOK, true)
    );
    assert_eq!(worker.stuck(), Some(Stuck::LeavingIdle));
    ran(&shared, &victim[0], task);
    worker.set_sleeping(true);
    state.look(&shared, start + STALL + LOOK);
    assert_eq!(worker.stuck(), None);
    // Awake again before shutdown wakes every worker, since this one has no thread to wake.
    worker.set_sleeping(false);
}

#[test]
fn an_affine_worker_that_keeps_its_tasks_wakes_no_idle_worker_unless_it_is_stuck() {
    use super::wake_for_local;
    let (shared, _service, _local, _victims) = workers(3);
    // Worker 2 is idle; this thread stands in for it, so waking it needs no unpark.
    shared.workers[2]
        .thread
        .set(std::thread::current())
        .unwrap();
    // Whether worker 1's push into its own queues woke worker 2.
    let wakes = || {
        shared.workers[2].set_sleeping(true);
        wake_for_local(&shared, 1, 1);
        let woke = !shared.workers[2].is_sleeping();
        shared.workers[2].set_sleeping(false);
        woke
    };
    // A worker that is not affine wakes one to take its tasks.
    assert!(wakes(), "not affine");
    assert!(!shared.monitor.is_watching());
    shared.affine.store(true, Ordering::Relaxed);
    shared.workers[1].affine.store(true, Ordering::Relaxed);
    // An affine one wakes none, and has the monitor watch it instead.
    assert!(!wakes(), "affine");
    assert!(shared.monitor.is_watching());
    // Stuck, its queues are open to any idle worker, which it wakes.
    shared.workers[1].set_stuck(Some(Stuck::Poll));
    assert!(wakes(), "stuck");
    shared.workers[1].set_stuck(None);
    // It clears its own sleeping flag, as in an idle turn that wakes its own tasks, so that remote wakes pass it by.
    shared.workers[1]
        .thread
        .set(std::thread::current())
        .unwrap();
    shared.workers[1].set_sleeping(true);
    assert!(!wakes(), "its own flag");
    assert!(!shared.workers[1].is_sleeping());
}

#[test]
fn an_affine_worker_without_rescue_wakes_nothing() {
    use super::wake_for_local;
    let (shared, _service, _local, _victims) = workers_rescuing(3, false);
    shared.workers[2]
        .thread
        .set(std::thread::current())
        .unwrap();
    let wakes = || {
        shared.workers[2].set_sleeping(true);
        wake_for_local(&shared, 1, 1);
        let woke = !shared.workers[2].is_sleeping();
        shared.workers[2].set_sleeping(false);
        woke
    };
    // Not affine, it wakes one to take its tasks, as with rescue.
    assert!(wakes(), "not affine");
    // Affine, its tasks are never taken from it, and nothing watches it: it wakes neither an idle worker nor the monitor.
    shared.affine.store(true, Ordering::Relaxed);
    shared.workers[1].affine.store(true, Ordering::Relaxed);
    assert!(!wakes(), "affine without rescue");
    assert!(!shared.monitor.is_watching());
    // But it clears its own sleeping flag, as with rescue.
    shared.workers[1]
        .thread
        .set(std::thread::current())
        .unwrap();
    shared.workers[1].set_sleeping(true);
    wake_for_local(&shared, 1, 1);
    assert!(!shared.workers[1].is_sleeping());
}
// Freezing a batch flips the two queues: the batch is what was ready, in order, wakes during it fill the emptied queue for the next batch, and other workers can still steal from both.
#[test]
fn freezing_a_batch_leaves_the_emptied_queue_for_wakes() {
    let (shared, _service, local, _) = workers(1);
    // Each runnable is told apart by its last worker, which nothing here reads.
    let tagged = |tag: usize| {
        let runnable = runnable();
        runnable.metadata().worker.store(tag, Ordering::Relaxed);
        runnable
    };
    let tag = |runnable: Runnable| runnable.metadata().worker.load(Ordering::Relaxed);
    assert!(!local.freeze());
    local.ready().push(tagged(1));
    local.ready().push(tagged(2));
    assert!(local.freeze());
    assert!(local.ready().is_empty());
    // A wake during the batch waits for the next one.
    local.ready().push(tagged(3));
    assert_eq!(local.current().pop().map(tag), Some(1));
    assert_eq!(local.current().pop().map(tag), Some(2));
    assert!(local.current().pop().is_none());
    assert!(local.freeze());
    assert_eq!(local.current().pop().map(tag), Some(3));
    // Both queues stay stealable, whichever role each has.
    local.ready().push(tagged(4));
    assert!(local.freeze());
    local.ready().push(tagged(5));
    let mut stolen: Vec<usize> = shared.workers[0]
        .stealers
        .iter()
        .filter_map(|stealer| stealer.steal().success().map(tag))
        .collect();
    stolen.sort_unstable();
    assert_eq!(stolen, [4, 5]);
}

/// As `workers`, with rescue on, under exclusive placement (`TaskPlacement::Exclusive`).
fn exclusive_workers(
    count: usize,
) -> (
    std::sync::Arc<crate::task_service::Shared>,
    crate::task_service::TaskService,
    super::LocalWorker,
    Vec<crate::worker::Queues>,
) {
    use crate::task_service::{Shared, TaskService};
    use std::sync::Arc;
    let mut queues: Vec<crate::worker::Queues> = (0..count)
        .map(|_| std::array::from_fn(|_| Worker::new_fifo()))
        .collect();
    let shared = Arc::new(Shared::new(&queues, 8, true).placed(crate::TaskPlacement::Exclusive));
    let service = TaskService {
        shared: Arc::clone(&shared),
    };
    let local =
        super::LocalWorker::new(0, Arc::downgrade(&shared), queues.remove(0), shared.source);
    (shared, service, local, queues)
}

#[test]
fn an_exclusive_search_takes_nothing_from_another_worker() {
    use super::search;
    let (shared, service, local, victims) = exclusive_workers(2);
    let victim = &victims[0];
    // Tasks in both of worker 1's ready generations and in its inbox, which a search under work stealing would take.
    let first = queued(&shared, &service, &victim[0]);
    let second = queued(&shared, &service, &victim[1]);
    // Queued through a scratch queue, since `victim[0]` already holds a task ahead of it.
    let scratch = Worker::new_fifo();
    let inbox = queued(&shared, &service, &scratch);
    shared.workers[1].incoming.push(scratch.pop().unwrap());
    assert!(shared.has_runnables());
    assert!(matches!(search(&shared, &local, 1), Steal::Empty));
    // Nor when the monitor has marked it stuck, or affine and stuck.
    shared.workers[1].set_stuck(Some(Stuck::Poll));
    assert!(matches!(search(&shared, &local, 2), Steal::Empty));
    shared.workers[1].affine.store(true, Ordering::Relaxed);
    shared.affine.store(true, Ordering::Relaxed);
    assert!(matches!(search(&shared, &local, 3), Steal::Empty));
    shared.workers[1].set_stuck(None);
    // Its own inbox is still admitted.
    let own = queued_on(&shared, &service, 0, &scratch);
    shared.workers[0].incoming.push(scratch.pop().unwrap());
    search(&shared, &local, 4).success().unwrap().run();
    shared.retire_runnable();
    futures_lite::future::block_on(own).unwrap();
    // Worker 1 runs its own.
    scratch.push(shared.workers[1].incoming.steal().success().unwrap());
    ran(&shared, &scratch, inbox);
    ran(&shared, &victim[0], first);
    ran(&shared, &victim[1], second);
}

#[test]
fn exclusive_wakes_ignore_stuck_marks() {
    use super::{CURRENT_WORKER, DRIVING, schedule};
    let (shared, _service, local, _victims) = exclusive_workers(3);
    let preferring = |worker: usize| {
        let runnable = runnable();
        runnable.metadata().worker.store(worker, Ordering::Relaxed);
        runnable
    };
    // A remote wake for a stuck worker goes to its inbox anyway.
    shared.workers[1].set_stuck(Some(Stuck::Poll));
    schedule(&shared, preferring(1));
    assert_eq!(shared.workers[1].incoming.len(), 1);
    assert!(shared.workers[2].incoming.is_empty());
    CURRENT_WORKER.with(|context| context.replace(Some(local)));
    // On another worker of the scheduler, too, rather than staying there.
    schedule(&shared, preferring(1));
    assert_eq!(shared.workers[1].incoming.len(), 2);
    // A wake by this worker's driver turn still stays here.
    DRIVING.set(true);
    schedule(&shared, preferring(1));
    DRIVING.set(false);
    assert_eq!(shared.workers[1].incoming.len(), 2);
    // A task preferring this worker stays here, as always.
    schedule(&shared, preferring(0));
    let local = CURRENT_WORKER.with(|context| context.take()).unwrap();
    assert_eq!(local.ready().len(), 2);
    assert!(shared.workers[0].incoming.is_empty());
    assert!(shared.workers[2].incoming.is_empty());
}

#[test]
fn an_exclusive_wake_of_sleeping_workers_wakes_only_the_preferred_one() {
    let (shared, _service, _local, _victims) = exclusive_workers(3);
    for worker in &shared.workers {
        worker.thread.set(std::thread::current()).unwrap();
    }
    shared.workers[2].set_sleeping(true);
    // The preferred worker is awake, so no worker is woken in its place.
    shared.wake_idle(1);
    assert!(shared.workers[2].is_sleeping());
    // Nor for a wake that prefers none.
    shared.wake_idle(usize::MAX);
    assert!(shared.workers[2].is_sleeping());
    shared.wake_idle(2);
    assert!(!shared.workers[2].is_sleeping());
}

#[test]
fn an_exclusive_worker_that_keeps_its_tasks_wakes_no_other_worker() {
    use super::wake_for_local;
    let (shared, _service, _local, _victims) = exclusive_workers(3);
    shared.workers[2]
        .thread
        .set(std::thread::current())
        .unwrap();
    let wakes = |preferred: usize| {
        shared.workers[2].set_sleeping(true);
        wake_for_local(&shared, 1, preferred);
        let woke = !shared.workers[2].is_sleeping();
        shared.workers[2].set_sleeping(false);
        woke
    };
    // Not affine, it wakes no worker to take its tasks, whichever it names, since none would.
    assert!(!wakes(1), "not affine");
    assert!(!wakes(usize::MAX), "a batch");
    // Affine, and affine and stuck, likewise: its mark opens nothing. Nor does it have the monitor watch its queues, which no other worker can take.
    shared.affine.store(true, Ordering::Relaxed);
    shared.workers[1].affine.store(true, Ordering::Relaxed);
    assert!(!wakes(1), "affine");
    shared.workers[1].set_stuck(Some(Stuck::Poll));
    assert!(!wakes(1), "affine and stuck");
    assert!(!shared.monitor.is_watching());
    assert!(!super::WATCHED.get());
}

#[test]
fn an_exclusive_monitor_does_not_watch_affine_queues_but_still_rescues_timers() {
    use crate::monitor::{STALL, State};
    use crate::worker_timers::NO_DEADLINE;
    use std::sync::Arc;
    #[derive(Default)]
    struct Probe(AtomicUsize);
    impl std::task::Wake for Probe {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let (shared, service, local, victims) = exclusive_workers(2);
    let victim = &victims[0];
    let mut state = State::new(&shared);
    shared.affine.store(true, Ordering::Relaxed);
    shared.workers[1].affine.store(true, Ordering::Relaxed);
    let due = crate::worker_timers::now(&shared);
    let start = crate::worker_timers::clock(&shared);
    // Worker 1, awake and affine, holds a task: under work stealing the monitor would look within `LOOK` and mark it after the stall.
    let task = queued(&shared, &service, &victim[0]);
    assert_eq!(state.look(&shared, start), (NO_DEADLINE, false));
    assert_eq!(state.pass(&shared, start), NO_DEADLINE);
    assert_eq!(state.pass(&shared, start + STALL * 4), NO_DEADLINE);
    assert_eq!(shared.workers[1].stuck(), None);
    assert!(!shared.monitor.is_watching());
    // A timer due on it, held past the stall, is still found by the timer pass, which marks the worker and fires the timer.
    let probe = Arc::new(Probe::default());
    shared.timer_next.store(1, Ordering::Relaxed);
    let registration =
        crate::worker_timers::register(&shared, due, std::task::Waker::from(Arc::clone(&probe)))
            .unwrap();
    state.pass(&shared, start + STALL * 6);
    assert!(shared.workers[1].stuck().is_some());
    assert_eq!(probe.0.load(Ordering::SeqCst), 1);
    // The mark opens nothing.
    assert!(matches!(super::search(&shared, &local, 1), Steal::Empty));
    // Its next turn boundary ends the mark, at the timer pass that samples it.
    shared.workers[1].beat();
    state.pass(&shared, start + STALL * 8);
    assert_eq!(shared.workers[1].stuck(), None);
    drop(registration);
    ran(&shared, &victim[0], task);
}

// Tasks that are always ready on the sole worker: each poll counts itself, and, once `due` (clock nanoseconds since
// `origin`, 0 for none) has passed, in `late` too; spins for `spin`; and wakes itself, until `stop`.
struct Ready {
    origin: std::time::Instant,
    spin: std::time::Duration,
    due: std::sync::atomic::AtomicU64,
    late: AtomicUsize,
    stop: AtomicBool,
}

impl Ready {
    fn new(spin: std::time::Duration) -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            origin: std::time::Instant::now(),
            spin,
            due: std::sync::atomic::AtomicU64::new(0),
            late: AtomicUsize::new(0),
            stop: AtomicBool::new(false),
        })
    }

    fn nanos(&self, at: std::time::Instant) -> u64 {
        at.saturating_duration_since(self.origin).as_nanos() as u64
    }

    // Start counting the polls that run once `at` has passed.
    fn from(&self, at: std::time::Instant) {
        self.late.store(0, Ordering::Relaxed);
        self.due.store(self.nanos(at).max(1), Ordering::Relaxed);
    }

    // Stop counting, and return the polls that ran since `from`'s instant.
    fn taken(&self) -> usize {
        self.due.store(0, Ordering::Relaxed);
        self.late.swap(0, Ordering::Relaxed)
    }

    fn spawn(
        self: &std::sync::Arc<Self>,
        scheduler: &crate::NativeScheduler,
        count: usize,
    ) -> Vec<crate::NativeTask<()>> {
        use base_scheduler::Spawn;
        (0..count)
            .map(|_| {
                let ready = std::sync::Arc::clone(self);
                scheduler
                    .spawn(std::future::poll_fn(move |context| {
                        if ready.stop.load(Ordering::Relaxed) {
                            return std::task::Poll::Ready(());
                        }
                        let now = std::time::Instant::now();
                        let due = ready.due.load(Ordering::Relaxed);
                        if due != 0 && ready.nanos(now) >= due {
                            ready.late.fetch_add(1, Ordering::Relaxed);
                        }
                        while now.elapsed() < ready.spin {
                            std::hint::spin_loop();
                        }
                        context.waker().wake_by_ref();
                        std::task::Poll::Pending
                    }))
                    .unwrap()
            })
            .collect()
    }
}

// Beside `count` ready tasks that each spin for `spin`, a task sleeps 1 ms 20 times; returns the polls of other tasks
// that ran after each deadline before the sleeper did.
fn polls_after_deadlines(
    scheduler: crate::NativeScheduler,
    count: usize,
    spin: std::time::Duration,
) -> Vec<usize> {
    use base_scheduler::{Cancellation, Clock, Spawn};
    let scheduler = std::sync::Arc::new(scheduler);
    let ready = Ready::new(spin);
    let tasks = ready.spawn(&scheduler, count);
    let sleeper = {
        let (scheduler, ready) = (
            std::sync::Arc::clone(&scheduler),
            std::sync::Arc::clone(&ready),
        );
        scheduler
            .clone()
            .spawn(async move {
                let mut late = Vec::new();
                for _ in 0..20 {
                    let deadline = scheduler.now() + std::time::Duration::from_millis(1);
                    ready.from(deadline);
                    scheduler
                        .sleep_until(deadline, &Cancellation::never())
                        .await
                        .unwrap();
                    late.push(ready.taken());
                }
                ready.stop.store(true, Ordering::Relaxed);
                late
            })
            .unwrap()
    };
    let late = scheduler.block_on(sleeper).unwrap();
    for task in tasks {
        scheduler.block_on(task).unwrap();
    }
    scheduler.block_on(scheduler.shutdown());
    late
}

#[test]
fn a_timer_beside_many_ready_tasks_fires_within_the_interval() {
    crate::test_support::run(|| {
        // On every source this target can read: the clock, and the counter where it is compiled in, whose scheduler starts without a measured rate and reads the clock until it has one.
        for source in crate::counter::sources() {
            // Far more ready tasks than the interval, so that a timer collected only at batch boundaries runs hundreds of polls late.
            // Without rescue, which a worker preempted for its 1 ms threshold would let move the timer into another worker's inbox: this tests the checks within a batch.
            let scheduler = crate::counter::forcing(source, || {
                crate::test_support::scheduler_with_rescue(false)
            });
            assert_eq!(scheduler.tasks.shared.source, source);
            let late = polls_after_deadlines(scheduler, 256, std::time::Duration::from_micros(1));
            // A check every `CHECK_INTERVAL` polls fires the timer, and its task runs next.
            assert!(
                late.iter().all(|&polls| polls <= super::CHECK_INTERVAL),
                "{source:?}: polls of other tasks after each deadline: {late:?}"
            );
        }
    });
}

// A task that, polled first, gives its waker to `parked` and waits; polled again, returns what `count` says then.
fn parked_task(
    scheduler: &crate::NativeScheduler,
    count: impl Fn() -> usize + Send + 'static,
    parked: &std::sync::Arc<std::sync::Mutex<Option<std::task::Waker>>>,
) -> crate::NativeTask<usize> {
    use base_scheduler::Spawn;
    let parked = std::sync::Arc::clone(parked);
    let mut first = true;
    scheduler
        .spawn(std::future::poll_fn(move |context| {
            if std::mem::replace(&mut first, false) {
                *parked.lock().unwrap() = Some(context.waker().clone());
                return std::task::Poll::Pending;
            }
            std::task::Poll::Ready(count())
        }))
        .unwrap()
}

fn parked_waker(parked: &std::sync::Mutex<Option<std::task::Waker>>) -> std::task::Waker {
    loop {
        if let Some(waker) = parked.lock().unwrap().take() {
            return waker;
        }
        std::thread::sleep(std::time::Duration::from_micros(100));
    }
}

#[test]
fn a_check_within_a_batch_runs_a_remote_wake_next() {
    crate::test_support::run(|| {
        let scheduler = std::sync::Arc::new(crate::test_support::scheduler_with_rescue(false));
        let ready = Ready::new(std::time::Duration::from_micros(1));
        let tasks = ready.spawn(&scheduler, 256);
        let parked = std::sync::Arc::new(std::sync::Mutex::new(None));
        let woken = {
            let ready = std::sync::Arc::clone(&ready);
            parked_task(&scheduler, move || ready.taken(), &parked)
        };
        let waker = parked_waker(&parked);
        // Let the ready tasks run a while, then wake the task from outside the scheduler, into the worker's inbox.
        std::thread::sleep(std::time::Duration::from_millis(5));
        waker.wake();
        // Counting from after the wake, so that a test thread preempted between the two can only undercount.
        ready.from(std::time::Instant::now());
        let late = scheduler.block_on(woken).unwrap();
        ready.stop.store(true, Ordering::Relaxed);
        for task in tasks {
            scheduler.block_on(task).unwrap();
        }
        assert!(
            late <= super::CHECK_INTERVAL,
            "polls of other tasks after the wake: {late}"
        );
        scheduler.block_on(scheduler.shutdown());
    });
}

#[test]
fn a_remote_wake_during_a_batch_too_short_for_a_check_starts_the_next_batch() {
    use base_scheduler::Spawn;
    crate::test_support::run(|| {
        let scheduler = std::sync::Arc::new(crate::test_support::scheduler_with_rescue(false));
        // A trigger that keeps waking itself, alone in each batch, so that no batch has a check and only the boundary admits a wake from another thread; it counts its own polls after the wake.
        let ready = Ready::new(std::time::Duration::ZERO);
        let after = std::sync::Arc::new(AtomicUsize::new(0));
        let parked = std::sync::Arc::new(std::sync::Mutex::new(None));
        let woken = {
            let after = std::sync::Arc::clone(&after);
            parked_task(&scheduler, move || after.load(Ordering::Relaxed), &parked)
        };
        let waker = parked_waker(&parked);
        let armed = std::sync::Arc::new(AtomicBool::new(false));
        let (wakes, waking) = std::sync::mpsc::channel::<std::sync::mpsc::Sender<()>>();
        // Another thread wakes the task, into the worker's inbox, while the trigger waits for it.
        let waker_thread = std::thread::spawn(move || {
            if let Ok(done) = waking.recv() {
                waker.wake();
                done.send(()).unwrap();
            }
        });
        let trigger = {
            let (armed, after, stop) = (
                std::sync::Arc::clone(&armed),
                std::sync::Arc::clone(&after),
                std::sync::Arc::clone(&ready),
            );
            let mut fired = false;
            scheduler
                .spawn(std::future::poll_fn(move |context| {
                    if stop.stop.load(Ordering::Relaxed) {
                        return std::task::Poll::Ready(());
                    }
                    if fired {
                        after.fetch_add(1, Ordering::Relaxed);
                    } else if armed.load(Ordering::Relaxed) {
                        let (done, wait) = std::sync::mpsc::channel();
                        wakes.send(done).unwrap();
                        wait.recv().unwrap();
                        fired = true;
                    }
                    context.waker().wake_by_ref();
                    std::task::Poll::Pending
                }))
                .unwrap()
        };
        std::thread::sleep(std::time::Duration::from_millis(5));
        armed.store(true, Ordering::Relaxed);
        let late = scheduler.block_on(woken).unwrap();
        ready.stop.store(true, Ordering::Relaxed);
        scheduler.block_on(trigger).unwrap();
        waker_thread.join().unwrap();
        // The boundary admits the inbox into `urgent`, so the woken task runs before the trigger's next poll; admitted into the ready queue, it would run after it.
        assert_eq!(late, 0, "polls of the trigger after the wake");
        scheduler.block_on(scheduler.shutdown());
    });
}

#[test]
fn tasks_a_timer_pass_woke_move_to_another_worker_while_one_of_them_blocks() {
    use base_scheduler::{Cancellation, Clock, Spawn};
    crate::test_support::run(|| {
        let scheduler = std::sync::Arc::new(
            crate::NativeScheduler::with_options(crate::NativeOptions {
                worker_count: 2,
                blocking_operation_thread_count: 1,
                ..Default::default()
            })
            .unwrap(),
        );
        const COUNT: usize = 64;
        // Tasks on both workers sleep until one deadline, so that each worker's pass wakes its share at once. The first to run blocks its worker until every task has run, which only the other worker, taking the rest of that share, lets happen. The deadline leaves time for every task to register its sleep before it, or the test would pass without testing anything.
        let deadline = scheduler.now() + std::time::Duration::from_millis(200);
        let ran = std::sync::Arc::new(AtomicUsize::new(0));
        let early = std::sync::Arc::new(AtomicUsize::new(0));
        let tasks: Vec<_> = (0..COUNT)
            .map(|_| {
                let (scheduler, ran, early) = (
                    std::sync::Arc::clone(&scheduler),
                    std::sync::Arc::clone(&ran),
                    std::sync::Arc::clone(&early),
                );
                std::sync::Arc::clone(&scheduler)
                    .spawn(async move {
                        if scheduler.now() < deadline {
                            early.fetch_add(1, Ordering::SeqCst);
                        }
                        scheduler
                            .sleep_until(deadline, &Cancellation::never())
                            .await
                            .unwrap();
                        // The tasks that had run when the first gave up waiting, if it did.
                        if ran.fetch_add(1, Ordering::SeqCst) != 0 {
                            return None;
                        }
                        let started = std::time::Instant::now();
                        loop {
                            let count = ran.load(Ordering::SeqCst);
                            if count == COUNT {
                                return None;
                            }
                            if started.elapsed() > std::time::Duration::from_secs(5) {
                                return Some(count);
                            }
                            std::thread::sleep(std::time::Duration::from_micros(100));
                        }
                    })
                    .unwrap()
            })
            .collect();
        crate::test_support::step("waiting for the tasks");
        let gave_up: Vec<usize> = tasks
            .into_iter()
            .filter_map(|task| scheduler.block_on(task).unwrap())
            .collect();
        assert_eq!(
            early.load(Ordering::SeqCst),
            COUNT,
            "tasks that registered their sleeps before the deadline"
        );
        assert!(
            gave_up.is_empty(),
            "of {COUNT} tasks woken together, {gave_up:?} had run when the blocking one gave up after 5 s"
        );
        scheduler.block_on(scheduler.shutdown());
    });
}

#[test]
fn a_boundary_admits_its_inbox_after_the_tasks_its_timer_pass_woke_and_ahead_of_its_ready_queue() {
    use super::search;
    use futures_lite::future::{block_on, poll_once};
    let (shared, service, local, _victims) = workers(2);
    let ready = queued_on(&shared, &service, 0, local.ready());
    // A task in `urgent`, as the boundary's timer pass leaves one, then one in the worker's inbox, as a wake from another thread leaves it.
    let mut timer = queued_on(&shared, &service, 0, local.urgent());
    let scratch = Worker::new_fifo();
    let mut inbox = queued_on(&shared, &service, 0, &scratch);
    shared.workers[0].incoming.push(scratch.pop().unwrap());
    for (task, which) in [
        (&mut timer, "the timer's task"),
        (&mut inbox, "the inbox's task"),
    ] {
        search(&shared, &local, 1).success().unwrap().run();
        shared.retire_runnable();
        assert!(block_on(poll_once(task)).is_some(), "{which} ran next");
    }
    ran(&shared, local.ready(), ready);
}

#[test]
fn a_check_sees_a_deadline_that_moved_earlier_while_its_hint_runs() {
    use crate::worker_timers::{Check, NO_DEADLINE, may_be_due, nanos, now};
    for source in crate::counter::sources() {
        // Kept, so that its scheduler stays open.
        let (shared, _service, _local, _) = crate::counter::forcing(source, || workers(1));
        // The time-stamp counter's rate measured, so that its checks take the hint.
        #[cfg(all(target_arch = "x86_64", target_os = "linux", not(miri)))]
        let shared = if source == crate::counter::Source::Tsc {
            crate::counter::tests::measured().0
        } else {
            shared
        };
        let worker = &shared.workers[0];
        let clock = || nanos(worker, now(&shared));
        let check = Check::new(source);
        check.renew();
        // A deadline a second away: the batch's first check reads the clock, and the next takes the hint.
        worker
            .timers
            .deadline
            .store(clock() + 1_000_000_000, Ordering::Relaxed);
        assert!(!may_be_due(&shared, worker, &check), "{source:?}");
        assert!(!may_be_due(&shared, worker, &check), "{source:?}");
        // A timer registered from another thread lowers the deadline to one already due: the next check reads the clock.
        worker
            .timers
            .deadline
            .store(clock().max(1) - 1, Ordering::Relaxed);
        assert!(may_be_due(&shared, worker, &check), "{source:?}");
        worker.timers.deadline.store(NO_DEADLINE, Ordering::Relaxed);
        assert!(!may_be_due(&shared, worker, &check), "{source:?}");
    }
}

#[test]
fn a_boundary_that_leaves_tasks_behind_the_first_has_the_monitor_watch_an_affine_worker() {
    use super::search;
    use futures_lite::future::block_on;
    let (shared, service, local, _victims) = workers(2);
    shared.affine.store(true, Ordering::Relaxed);
    shared.workers[0].affine.store(true, Ordering::Relaxed);
    // Four wakes from other threads in its inbox, and nothing ready: the boundary admits two into `urgent`, which no
    // other worker takes from an affine worker that is not marked stuck, and the batch it freezes is empty.
    let scratch = Worker::new_fifo();
    let tasks: Vec<_> = (0..4)
        .map(|_| queued_on(&shared, &service, 0, &scratch))
        .collect();
    while let Some(runnable) = scratch.pop() {
        shared.workers[0].incoming.push(runnable);
    }
    let first = search(&shared, &local, 1).success().unwrap();
    assert!(!shared.monitor.is_watching());
    super::start_batch(&shared, &local);
    // Should the first block, the monitor can mark this worker stuck, which opens `urgent` to the others.
    assert!(shared.monitor.is_watching());
    first.run();
    shared.retire_runnable();
    super::run_urgent(&shared, &local);
    while let Some(runnable) = shared.workers[0].incoming.steal().success() {
        runnable.run();
        shared.retire_runnable();
    }
    for task in tasks {
        block_on(task).unwrap();
    }
}
