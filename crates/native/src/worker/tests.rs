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
    let queues: [Worker<Runnable>; 2] = std::array::from_fn(|_| Worker::new_fifo());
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
    let local = LocalWorker::new(0, Arc::downgrade(&shared), queues);
    let task = service.spawn(async {}).unwrap();
    search(&shared, &local, 1, None).success().unwrap().run();
    shared.retire_runnable();
    block_on(task).unwrap();
    assert!(matches!(search(&shared, &local, 1, None), Steal::Empty));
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
    let mut queues: Vec<[Worker<Runnable>; 2]> = (0..2)
        .map(|_| std::array::from_fn(|_| Worker::new_fifo()))
        .collect();
    let shared = Arc::new(Shared::new(&queues, 8, false));
    let service = TaskService {
        shared: Arc::clone(&shared),
    };
    let local = LocalWorker::new(0, Arc::downgrade(&shared), queues.remove(0));
    let first = service.spawn(async {}).unwrap();
    shared.workers[0].incoming.steal().success().unwrap().run();
    shared.retire_runnable();
    block_on(first).unwrap();
    // The victim has no local work, but a real scheduled runnable has reached its inbox.
    let task = service.spawn(async {}).unwrap();
    search(&shared, &local, 1, None).success().unwrap().run();
    shared.retire_runnable();
    block_on(task).unwrap();
    assert!(matches!(search(&shared, &local, 1, None), Steal::Empty));
}

#[test]
fn idle_worker_can_steal_both_ready_generations() {
    use super::{LocalWorker, search};
    use crate::task_service::{Shared, TaskService};
    use futures_lite::future::block_on;
    use std::sync::Arc;
    let mut queues: Vec<[Worker<Runnable>; 2]> = (0..2)
        .map(|_| std::array::from_fn(|_| Worker::new_fifo()))
        .collect();
    let shared = Arc::new(Shared::new(&queues, 8, false));
    let service = TaskService {
        shared: Arc::clone(&shared),
    };
    let local = LocalWorker::new(0, Arc::downgrade(&shared), queues.remove(0));
    for queue in &queues[0] {
        let first = service.spawn(async {}).unwrap();
        shared.workers[0].incoming.steal().success().unwrap().run();
        shared.retire_runnable();
        block_on(first).unwrap();
        let task = service.spawn(async {}).unwrap();
        let runnable = shared.workers[1].incoming.steal().success().unwrap();
        queue.push(runnable);
        search(&shared, &local, 1, None).success().unwrap().run();
        shared.retire_runnable();
        block_on(task).unwrap();
    }
    assert!(matches!(search(&shared, &local, 1, None), Steal::Empty));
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

    let local = LocalWorker::new(0, Arc::downgrade(&shared), queues.remove(0));
    let published = Arc::new(AtomicBool::new(false));
    let (searching, searched) = mpsc::channel();
    let (finished, completion) = mpsc::channel();
    let target = Arc::clone(&shared);
    let release = Arc::clone(&published);
    let handle = thread::spawn(move || {
        let worker = &target.workers[0];
        worker.thread.set(thread::current()).unwrap();
        assert!(matches!(search(&target, &local, 1, None), Steal::Empty));
        if after_recheck {
            worker.sleeping.store(true, Ordering::SeqCst);
            std::sync::atomic::fence(Ordering::SeqCst);
            assert!(matches!(search(&target, &local, 1, None), Steal::Empty));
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
            search(&target, &local, 1, None)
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
        .unwrap_or_else(|| search(&target, &local, 1, None).success().unwrap());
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
    shared.wake_all();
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
    Vec<[Worker<Runnable>; 2]>,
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
    Vec<[Worker<Runnable>; 2]>,
) {
    use crate::task_service::{Shared, TaskService};
    use std::sync::Arc;
    let mut queues: Vec<[Worker<Runnable>; 2]> = (0..count)
        .map(|_| std::array::from_fn(|_| Worker::new_fifo()))
        .collect();
    let shared = Arc::new(Shared::new(&queues, 8, rescue));
    let service = TaskService {
        shared: Arc::clone(&shared),
    };
    let local = super::LocalWorker::new(0, Arc::downgrade(&shared), queues.remove(0));
    (shared, service, local, queues)
}

fn two_workers() -> (
    std::sync::Arc<crate::task_service::Shared>,
    crate::task_service::TaskService,
    super::LocalWorker,
    [Worker<Runnable>; 2],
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

/// `watch` as an idle worker looks at `now`, its watching ended at once.
fn looked(
    shared: &crate::task_service::Shared,
    identifier: usize,
    now: u64,
) -> (Option<usize>, Option<std::time::Duration>) {
    super::watch(
        shared,
        identifier,
        || now,
        &mut super::Watching::new(shared),
    )
}

fn queued(
    shared: &crate::task_service::Shared,
    service: &crate::task_service::TaskService,
    queue: &Worker<Runnable>,
) -> crate::native_task::NativeTask<()> {
    queued_on(shared, service, 1, queue)
}

#[test]
fn idle_workers_leave_an_affine_workers_local_queues_until_it_is_stuck() {
    use super::search;
    use futures_lite::future::block_on;
    let (shared, service, local, victim) = two_workers();
    shared.workers[1].affine.store(true, Ordering::Relaxed);
    shared.affine.store(true, Ordering::Relaxed);
    let task = queued(&shared, &service, &victim[0]);
    assert!(matches!(search(&shared, &local, 1, None), Steal::Empty));
    // Judged stuck by watching, or marked stuck by the monitor, its queues are open.
    search(&shared, &local, 1, Some(1)).success().unwrap().run();
    shared.retire_runnable();
    block_on(task).unwrap();
    let task = queued(&shared, &service, &victim[1]);
    assert!(matches!(search(&shared, &local, 1, Some(0)), Steal::Empty));
    shared.workers[1].set_stuck(Some(Stuck::Poll));
    search(&shared, &local, 1, None).success().unwrap().run();
    shared.retire_runnable();
    block_on(task).unwrap();
    // Its inbox, of tasks woken elsewhere, stays open throughout.
    shared.workers[1].set_stuck(None);
    let task = queued(&shared, &service, &victim[0]);
    shared.workers[1].incoming.push(victim[0].pop().unwrap());
    search(&shared, &local, 1, None).success().unwrap().run();
    shared.retire_runnable();
    block_on(task).unwrap();
}

#[test]
fn idle_workers_judge_an_affine_worker_stuck_after_a_stall_without_a_turn() {
    use crate::monitor::STALL;
    use futures_lite::future::block_on;
    use std::time::Duration;
    let (shared, service, local, victim) = two_workers();
    let task = queued(&shared, &service, &victim[0]);
    let looks = |now: u64| looked(&shared, 0, now);
    assert_eq!(looks(0), (None, None), "no affine worker");
    shared.affine.store(true, Ordering::Relaxed);
    assert_eq!(looks(0), (None, None), "worker 1 is not affine");
    shared.workers[1].affine.store(true, Ordering::Relaxed);
    // No longer than half the threshold, until the judgement is due sooner.
    assert_eq!(looks(100), (None, Some(Duration::from_nanos(STALL / 2))));
    assert_eq!(
        looks(100 + STALL / 4),
        (None, Some(Duration::from_nanos(STALL / 2)))
    );
    assert_eq!(
        looks(100 + STALL - STALL / 4),
        (None, Some(Duration::from_nanos(STALL / 4)))
    );
    // Another watcher, worker 2 here, continues the same observation rather than starting its own.
    assert_eq!(looked(&shared, 2, 100 + STALL), (Some(1), None));
    assert_eq!(looks(100 + STALL), (Some(1), None));
    // A turn boundary starts the watch again.
    shared.workers[1].beat();
    assert_eq!(
        looks(200 + STALL),
        (None, Some(Duration::from_nanos(STALL / 2)))
    );
    // Nothing to watch on a sleeping worker, one with no queued tasks, or with rescue off.
    shared.workers[1].set_sleeping(true);
    assert_eq!(looks(300 + STALL), (None, None));
    shared.workers[1].set_sleeping(false);
    super::search(&shared, &local, 1, Some(1))
        .success()
        .unwrap()
        .run();
    shared.retire_runnable();
    block_on(task).unwrap();
    assert_eq!(looks(400 + STALL), (None, None));
    let unrescued = std::sync::Arc::new(crate::task_service::Shared::new(
        &(0..2)
            .map(|_| std::array::from_fn(|_| Worker::new_fifo()))
            .collect::<Vec<[Worker<Runnable>; 2]>>(),
        8,
        false,
    ));
    unrescued.workers[1].affine.store(true, Ordering::Relaxed);
    unrescued.affine.store(true, Ordering::Relaxed);
    assert_eq!(looked(&unrescued, 0, 0), (None, None));
}

#[test]
fn a_busy_affine_worker_does_not_hide_a_stuck_one() {
    use crate::monitor::STALL;
    use futures_lite::future::block_on;
    use std::time::Duration;
    let (shared, service, local, victims) = workers(3);
    shared.affine.store(true, Ordering::Relaxed);
    for worker in &shared.workers[1..] {
        worker.affine.store(true, Ordering::Relaxed);
    }
    // Worker 1 keeps reaching turn boundaries; worker 2 holds its tasks without one.
    let tasks = [
        queued_on(&shared, &service, 1, &victims[0][0]),
        queued_on(&shared, &service, 2, &victims[1][0]),
    ];
    assert_eq!(
        looked(&shared, 0, 0),
        (None, Some(Duration::from_nanos(STALL / 2)))
    );
    shared.workers[1].beat();
    assert_eq!(
        looked(&shared, 0, STALL / 2),
        (None, Some(Duration::from_nanos(STALL / 2)))
    );
    shared.workers[1].beat();
    // Worker 1 keeps its deadline, so that a steal from worker 2 that finds nothing parks no longer.
    assert_eq!(
        looked(&shared, 0, STALL),
        (Some(2), Some(Duration::from_nanos(STALL / 2)))
    );
    super::search(&shared, &local, 1, Some(2))
        .success()
        .unwrap()
        .run();
    shared.retire_runnable();
    super::search(&shared, &local, 1, Some(1))
        .success()
        .unwrap()
        .run();
    shared.retire_runnable();
    for task in tasks {
        block_on(task).unwrap();
    }
}

#[test]
fn a_worker_leaving_idle_with_work_hands_on_the_watch() {
    use super::hand_off;
    use futures_lite::future::block_on;
    let (shared, service, local, victims) = workers(3);
    // Worker 2 is idle; this thread stands in for it, so waking it needs no unpark.
    shared.workers[2]
        .thread
        .set(std::thread::current())
        .unwrap();
    let idle = || {
        shared.workers[2].set_sleeping(true);
    };
    let task = queued_on(&shared, &service, 1, &victims[0][0]);
    for affine in [false, true] {
        idle();
        shared.affine.store(affine, Ordering::Relaxed);
        shared.workers[1].affine.store(affine, Ordering::Relaxed);
        hand_off(&shared, 0);
        assert_eq!(shared.workers[2].is_sleeping(), !affine, "affine {affine}");
    }
    // With rescue off, nobody watches, so there is nothing to hand on.
    let unrescued = crate::task_service::Shared::new(
        &(0..2)
            .map(|_| std::array::from_fn(|_| Worker::new_fifo()))
            .collect::<Vec<[Worker<Runnable>; 2]>>(),
        8,
        false,
    );
    unrescued.affine.store(true, Ordering::Relaxed);
    hand_off(&unrescued, 0);
    // With nothing queued on an affine worker, there is nothing to watch.
    super::search(&shared, &local, 1, Some(1))
        .success()
        .unwrap()
        .run();
    shared.retire_runnable();
    block_on(task).unwrap();
    idle();
    hand_off(&shared, 0);
    assert!(shared.workers[2].is_sleeping());
    shared.workers[2].set_sleeping(false);
}

#[test]
fn a_watcher_is_counted_from_its_look_until_its_park_returns() {
    use crate::monitor::STALL;
    use futures_lite::future::block_on;
    let (shared, service, local, victims) = workers(3);
    shared.affine.store(true, Ordering::Relaxed);
    for worker in &shared.workers[1..] {
        worker.affine.store(true, Ordering::Relaxed);
    }
    let tasks = [
        queued_on(&shared, &service, 1, &victims[0][0]),
        queued_on(&shared, &service, 2, &victims[1][0]),
    ];
    let watchers = |victim: usize| shared.workers[victim].seen.watchers.load(Ordering::Relaxed);
    // Two watchers look at both workers, each counted in both.
    let mut first = super::Watching::new(&shared);
    let mut second = super::Watching::new(&shared);
    super::watch(&shared, 0, || 0, &mut first);
    super::watch(&shared, 0, || 0, &mut second);
    assert_eq!((watchers(1), watchers(2)), (2, 2));
    // Seen at their heartbeats and counted, their own wakes for a watcher are spared.
    assert!(super::spared(&shared.workers[1]) && super::spared(&shared.workers[2]));
    first.end();
    assert_eq!((watchers(1), watchers(2)), (1, 1));
    // Ending twice counts nothing more off, and dropping ends.
    first.end();
    drop(second);
    assert_eq!((watchers(1), watchers(2)), (0, 0));
    assert!(!super::spared(&shared.workers[1]));
    // One judged stuck is stolen from, not watched; one that turned is watched again.
    shared.workers[1].beat();
    let mut third = super::Watching::new(&shared);
    // Should the steal from worker 2 find nothing, the park ends by worker 1's deadline, as its wakes are spared meanwhile.
    assert_eq!(
        super::watch(&shared, 0, || STALL, &mut third),
        (Some(2), Some(std::time::Duration::from_nanos(STALL / 2)))
    );
    assert_eq!((watchers(1), watchers(2)), (1, 0));
    assert!(super::spared(&shared.workers[1]) && !super::spared(&shared.workers[2]));
    drop(third);
    assert_eq!(watchers(1), 0);
    for (victim, task) in [1, 2].into_iter().zip(tasks) {
        super::search(&shared, &local, 1, Some(victim))
            .success()
            .unwrap()
            .run();
        shared.retire_runnable();
        block_on(task).unwrap();
    }
}

/// Have `count` idle workers watch worker `victim`.
fn watched_by(shared: &crate::task_service::Shared, victim: usize, count: usize) {
    shared.workers[victim]
        .seen
        .watchers
        .store(count, Ordering::Relaxed);
}

#[test]
fn a_worker_that_keeps_its_tasks_wakes_a_watcher_only_when_none_watches() {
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
    // A worker that is not affine wakes one to take its tasks, watched or not.
    watched_by(&shared, 1, 1);
    assert!(wakes(), "not affine");
    shared.affine.store(true, Ordering::Relaxed);
    shared.workers[1].affine.store(true, Ordering::Relaxed);
    // An affine one wakes one to watch it, unless one already does, which looks again within half the threshold, turned since or not.
    assert!(!wakes(), "watched");
    shared.workers[1].beat();
    assert!(!wakes(), "turned since");
    watched_by(&shared, 1, 0);
    assert!(wakes(), "unwatched");
    // Stuck, its queues are open to any idle worker, which it wakes.
    watched_by(&shared, 1, 1);
    shared.workers[1].set_stuck(Some(Stuck::Poll));
    assert!(wakes(), "stuck");
    shared.workers[1].set_stuck(None);
    watched_by(&shared, 1, 0);
}

#[test]
fn an_affine_worker_without_rescue_wakes_no_watcher() {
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
    // Affine, its tasks are never taken from it, and nothing watches it: unwatched, it wakes none.
    shared.affine.store(true, Ordering::Relaxed);
    shared.workers[1].affine.store(true, Ordering::Relaxed);
    assert!(!wakes(), "affine without rescue");
    // But it clears its own sleeping flag, as in an idle turn that wakes its own tasks, so that remote wakes pass it by.
    shared.workers[1]
        .thread
        .set(std::thread::current())
        .unwrap();
    shared.workers[1].set_sleeping(true);
    wake_for_local(&shared, 1, 1);
    assert!(!shared.workers[1].is_sleeping());
}

#[test]
fn a_worker_leaving_idle_hands_on_no_watch_that_another_keeps() {
    use super::hand_off;
    use futures_lite::future::block_on;
    let (shared, service, local, victims) = workers(3);
    shared.workers[2]
        .thread
        .set(std::thread::current())
        .unwrap();
    shared.affine.store(true, Ordering::Relaxed);
    shared.workers[1].affine.store(true, Ordering::Relaxed);
    let task = queued_on(&shared, &service, 1, &victims[0][0]);
    // Whether leaving idle woke worker 2 to watch worker 1.
    let hands_on = || {
        shared.workers[2].set_sleeping(true);
        hand_off(&shared, 0);
        let woke = !shared.workers[2].is_sleeping();
        shared.workers[2].set_sleeping(false);
        woke
    };
    watched_by(&shared, 1, 1);
    assert!(!hands_on(), "another watches it");
    shared.workers[1].beat();
    assert!(!hands_on(), "another watches it, turned since");
    watched_by(&shared, 1, 0);
    assert!(hands_on(), "nobody else watches it");
    // Marked stuck, its queues are open to any idle worker, which it wakes, watched or not.
    watched_by(&shared, 1, 1);
    shared.workers[1].set_stuck(Some(Stuck::Poll));
    assert!(hands_on(), "stuck");
    shared.workers[1].set_stuck(None);
    watched_by(&shared, 1, 0);
    super::search(&shared, &local, 1, Some(1))
        .success()
        .unwrap()
        .run();
    shared.retire_runnable();
    block_on(task).unwrap();
}

#[test]
fn the_shorter_wait_bounds_the_park() {
    use super::shorter;
    use std::time::Duration;
    let (one, two) = (
        Some(Duration::from_millis(1)),
        Some(Duration::from_millis(2)),
    );
    assert_eq!(shorter(one, two), one);
    assert_eq!(shorter(two, one), one);
    assert_eq!(shorter(None, two), two);
    assert_eq!(shorter(one, None), one);
    assert_eq!(shorter(None, None), None);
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
