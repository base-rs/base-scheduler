// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// End-to-end tests of exclusive placement (`TaskPlacement::Exclusive`), `spawn_on_worker` and `current_worker`.
//
// As in `monitor/scenarios.rs`, these assert causality, not lateness: a blocking poll holds its worker until the test releases it, after the work under test has been queued, rescued or not taken, and a step that never happens fails at the test watchdog, which names it.

use super::*;
use crate::TaskPlacement::{self, Exclusive, WorkStealing};
use crate::test_support::{self, step};
use base_scheduler::{Cancellation, Clock};
use base_scheduler_selector::{SelectorDriver, SelectorWorker};
use futures_lite::future::block_on;
use std::{
    future::poll_fn,
    pin::Pin,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    task::{Context, Poll, Wake, Waker},
    thread::Thread,
    time::{Duration, Instant},
};

const DELAY: Duration = Duration::from_millis(50);

// The I/O of one worker's driver, without sockets: its next turn wakes the wakers dispatched to it, as a readiness event would, from inside that worker's driver turn.
#[derive(Default)]
struct Events {
    thread: OnceLock<Thread>,
    pending: Mutex<Vec<Waker>>,
}

impl Events {
    // Have this worker's next driver turn wake `waker`.
    fn dispatch(&self, waker: Waker) {
        self.pending.lock().unwrap().push(waker);
        // A driver not yet entered takes the waker at its first turn.
        if let Some(thread) = self.thread.get() {
            thread.unpark();
        }
    }

    // Wake what has been dispatched, returning whether there was any.
    fn deliver(&self) -> bool {
        let wakers = std::mem::take(&mut *self.pending.lock().unwrap());
        let any = !wakers.is_empty();
        for waker in wakers {
            waker.wake();
        }
        any
    }
}

struct Unpark(Arc<Events>);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0
            .thread
            .get()
            .expect("the driver has entered")
            .unpark();
    }
}

struct Driver {
    events: Arc<Events>,
    affine: bool,
    closed: bool,
}

impl SelectorDriver for Driver {
    type Worker = Self;

    fn enter(self) -> Self {
        self.events.thread.set(std::thread::current()).unwrap();
        self
    }
}

impl SelectorWorker for Driver {
    fn waker(&self) -> Waker {
        Waker::from(Arc::new(Unpark(Arc::clone(&self.events))))
    }

    fn close(&mut self) {
        self.closed = true;
    }

    fn turn(&mut self, timeout: Option<Duration>) -> std::io::Result<bool> {
        if !self.events.deliver() && !self.closed {
            match timeout {
                Some(timeout) if timeout.is_zero() => {}
                Some(timeout) => std::thread::park_timeout(timeout),
                None => std::thread::park(),
            }
            self.events.deliver();
        }
        Ok(self.closed)
    }

    fn affine(&self) -> bool {
        self.affine
    }
}

// A scheduler of `workers` workers driven by `Driver`, with stall rescue on, and the events of each worker's driver.
fn build(
    workers: usize,
    placement: TaskPlacement,
    affine: bool,
) -> (Arc<NativeScheduler>, Vec<Arc<Events>>) {
    let events: Vec<_> = (0..workers).map(|_| Arc::new(Events::default())).collect();
    let scheduler = NativeScheduler::with_drivers(
        ReadinessSelector::new().unwrap(),
        events
            .iter()
            .map(|events| Driver {
                events: Arc::clone(events),
                affine,
                closed: false,
            })
            .collect(),
        NativeExecutorOptions {
            worker_count: workers,
            placement,
            ..Default::default()
        },
    )
    .unwrap();
    (Arc::new(scheduler), events)
}

// Hold the current worker inside one poll until released. A failed test never releases it, and the worker stays held until the process exits.
fn block(released: &AtomicBool) {
    while !released.load(Ordering::Acquire) {
        std::thread::sleep(Duration::from_millis(1));
    }
}

// Timers fired by rescue so far.
fn rescued(scheduler: &NativeScheduler) -> usize {
    scheduler
        .tasks
        .shared
        .monitor
        .counters
        .timers
        .load(Ordering::Relaxed)
}

fn wait_until(label: &str, condition: impl Fn() -> bool) {
    step(format!("waiting until {label}"));
    while !condition() {
        std::thread::sleep(Duration::from_millis(1));
    }
}

type Sleep = Pin<Box<dyn Future<Output = base_scheduler::OperationResult<()>> + Send>>;

fn sleep(scheduler: &Arc<NativeScheduler>, delay: Duration) -> Sleep {
    let scheduler = Arc::clone(scheduler);
    Box::pin(async move { scheduler.sleep(delay, &Cancellation::never()).await })
}

// A task's poll, as it reports it: the worker it ran on, and its waker.
type Report = (Option<usize>, Waker);

// A task on `worker` that reports each of its polls, completing at poll `polls`, and wakes itself at the polls listed in `wakes`. Its output is the worker of its last poll.
fn reporter(
    scheduler: &Arc<NativeScheduler>,
    worker: usize,
    polls: usize,
    wakes: &'static [usize],
) -> (NativeTask<Option<usize>>, mpsc::Receiver<Report>) {
    let (send, receive) = mpsc::channel();
    let own = Arc::clone(scheduler);
    let task = scheduler
        .spawn_on_worker(worker, async move {
            let mut polled = 0;
            poll_fn(|context| {
                polled += 1;
                let current = own.current_worker();
                send.send((current, context.waker().clone())).unwrap();
                if polled == polls {
                    return Poll::Ready(current);
                }
                if wakes.contains(&polled) {
                    context.waker().wake_by_ref();
                }
                Poll::Pending
            })
            .await
        })
        .unwrap();
    (task, receive)
}

// Spawn on `worker` a task that runs `before`, reports that it has, and then holds the worker until released.
fn hold(
    scheduler: &Arc<NativeScheduler>,
    worker: usize,
    released: &Arc<AtomicBool>,
    before: impl FnOnce() + Send + 'static,
) -> NativeTask<Option<usize>> {
    let (send, started) = mpsc::channel();
    let released = Arc::clone(released);
    let own = Arc::clone(scheduler);
    let task = scheduler
        .spawn_on_worker(worker, async move {
            before();
            send.send(()).unwrap();
            block(&released);
            own.current_worker()
        })
        .unwrap();
    step(format!("waiting for worker {worker} to be held"));
    started.recv().unwrap();
    task
}

#[test]
fn an_exclusive_worker_never_takes_another_workers_tasks() {
    test_support::run(|| {
        for affine in [false, true] {
            for workers in [2, 4] {
                never_takes(workers, affine);
            }
        }
    });
}

// A task that counts its run in `ran` and reports its worker.
fn counted(
    ran: &Arc<AtomicUsize>,
    scheduler: &Arc<NativeScheduler>,
) -> impl Future<Output = Option<usize>> + Send + 'static {
    let ran = Arc::clone(ran);
    let own = Arc::clone(scheduler);
    async move {
        ran.fetch_add(1, Ordering::SeqCst);
        own.current_worker()
    }
}

fn never_takes(workers: usize, affine: bool) {
    let (scheduler, _events) = build(workers, Exclusive, affine);
    let ran = Arc::new(AtomicUsize::new(0));
    // Tasks waiting on worker 0: some it wakes itself, into its local ready queue, and some woken remotely, into its inbox.
    let waiters: Vec<_> = (0..8).map(|_| reporter(&scheduler, 0, 2, &[])).collect();
    let mut wakers = Vec::new();
    for (index, (_, reports)) in waiters.iter().enumerate() {
        step(format!(
            "waiting for waiter {index} to report its first poll"
        ));
        let (worker, waker) = reports.recv().unwrap();
        assert_eq!(worker, Some(0));
        wakers.push(waker);
    }
    let remote = wakers.split_off(4);
    let local = wakers;
    let released = Arc::new(AtomicBool::new(false));
    let spawned = Arc::new(Mutex::new(Vec::new()));
    let timer: Arc<Mutex<Option<Sleep>>> = Arc::default();
    let before = rescued(&scheduler);
    let blocker = {
        let scheduler = Arc::clone(&scheduler);
        let spawned = Arc::clone(&spawned);
        let ran = Arc::clone(&ran);
        let timer = Arc::clone(&timer);
        hold(&Arc::clone(&scheduler), 0, &released, move || {
            for waker in local {
                waker.wake();
            }
            // Tasks spawned onto worker 0 from worker 0 enter its local ready queue.
            for _ in 0..2 {
                let task = scheduler
                    .spawn_on_worker(0, counted(&ran, &scheduler))
                    .unwrap();
                spawned.lock().unwrap().push(task);
            }
            // A timer on worker 0, due while it is held, has the monitor mark it stuck and rescue the timer.
            let mut sleep = sleep(&scheduler, DELAY);
            assert!(
                sleep
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            *timer.lock().unwrap() = Some(sleep);
        })
    };
    // Tasks spawned onto worker 0 from another thread enter its inbox.
    for _ in 0..2 {
        let task = scheduler
            .spawn_on_worker(0, counted(&ran, &scheduler))
            .unwrap();
        spawned.lock().unwrap().push(task);
    }
    for waker in &remote[..2] {
        waker.wake_by_ref();
    }
    // Rescue marked worker 0 stuck to fire its timer, and its mark stays while it is held: under work stealing, idle workers could now take its tasks, and route wakes and spawns for it elsewhere.
    wait_until(
        &format!("rescue fires worker 0's timer ({workers} workers, affine {affine})"),
        || rescued(&scheduler) > before,
    );
    // Nor does the monitor watch an affine worker's queues, though worker 0 has kept tasks in them since before the rescue: none could be taken.
    assert!(!scheduler.tasks.shared.monitor.is_watching());
    for waker in &remote[2..] {
        waker.wake_by_ref();
    }
    for _ in 0..2 {
        let task = scheduler
            .spawn_on_worker(0, counted(&ran, &scheduler))
            .unwrap();
        spawned.lock().unwrap().push(task);
    }
    // Worker 0 is still held, so nothing queued on it has run.
    assert_eq!(ran.load(Ordering::SeqCst), 0);
    for (index, (_, reports)) in waiters.iter().enumerate() {
        assert!(
            reports.try_recv().is_err(),
            "waiter {index} ran while worker 0 was held"
        );
    }
    released.store(true, Ordering::Release);
    step("joining the task that held worker 0");
    assert_eq!(block_on(blocker).unwrap(), Some(0));
    drop(timer.lock().unwrap().take());
    for (index, (task, _)) in waiters.into_iter().enumerate() {
        step(format!("joining waiter {index}"));
        assert_eq!(block_on(task).unwrap(), Some(0), "waiter {index}");
    }
    for (index, task) in std::mem::take(&mut *spawned.lock().unwrap())
        .into_iter()
        .enumerate()
    {
        step(format!("joining spawned task {index}"));
        assert_eq!(block_on(task).unwrap(), Some(0), "spawned task {index}");
    }
    assert_eq!(ran.load(Ordering::SeqCst), 6);
    step(format!("shutting down {workers} workers"));
    block_on(scheduler.shutdown());
}

#[test]
fn a_task_woken_by_an_exclusive_workers_turn_moves_there_and_stays() {
    test_support::run(|| {
        for affine in [false, true] {
            let (scheduler, events) = build(2, Exclusive, affine);
            // Polled on worker 0 first; its third poll wakes itself.
            let (task, reports) = reporter(&scheduler, 0, 4, &[3]);
            step("waiting for the first poll");
            let (worker, waker) = reports.recv().unwrap();
            assert_eq!(worker, Some(0));
            // A wake while that poll still runs would have worker 0 reschedule the task once it returns; worker 0 stores itself asleep only after.
            wait_until("worker 0 is idle after the first poll", || {
                scheduler.tasks.shared.workers[0].is_sleeping()
            });
            // Worker 1's driver turn wakes it, as I/O registered there would: it moves to worker 1.
            events[1].dispatch(waker);
            step("waiting for the poll after worker 1's turn woke the task");
            let (worker, waker) = reports.recv().unwrap();
            assert_eq!(worker, Some(1));
            // Worker 1 is held, and marked stuck by rescue of its timer; worker 0 is idle, yet a remote wake waits for worker 1.
            let released = Arc::new(AtomicBool::new(false));
            let timer: Arc<Mutex<Option<Sleep>>> = Arc::default();
            let before = rescued(&scheduler);
            let blocker = {
                let scheduler = Arc::clone(&scheduler);
                let timer = Arc::clone(&timer);
                hold(&Arc::clone(&scheduler), 1, &released, move || {
                    let mut sleep = sleep(&scheduler, DELAY);
                    assert!(
                        sleep
                            .as_mut()
                            .poll(&mut Context::from_waker(Waker::noop()))
                            .is_pending()
                    );
                    *timer.lock().unwrap() = Some(sleep);
                })
            };
            wait_until("rescue fires worker 1's timer", || {
                rescued(&scheduler) > before
            });
            waker.wake();
            assert!(
                reports.try_recv().is_err(),
                "the task ran while worker 1 was held"
            );
            released.store(true, Ordering::Release);
            step("joining the task that held worker 1");
            assert_eq!(block_on(blocker).unwrap(), Some(1));
            drop(timer.lock().unwrap().take());
            // The remote wake ran on worker 1, and so did the self-wake that followed.
            step("waiting for the poll after the remote wake");
            assert_eq!(reports.recv().unwrap().0, Some(1));
            step("joining the task after its self-wake");
            assert_eq!(block_on(task).unwrap(), Some(1));
            step("shutting down");
            block_on(scheduler.shutdown());
        }
    });
}

// Counts its wakes and forwards them.
struct Forward {
    wakes: AtomicUsize,
    inner: Waker,
}

impl Wake for Forward {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
        self.inner.wake_by_ref();
    }
}

#[test]
fn an_exclusive_workers_timers_are_rescued_while_it_is_held() {
    test_support::run(|| {
        for (workers, affine) in [(2, false), (4, false), (2, true), (4, true)] {
            let (scheduler, _events) = build(workers, Exclusive, affine);
            let (waiter, reports) = reporter(&scheduler, 0, 2, &[]);
            step("waiting for the waiter's first poll");
            let (worker, waker) = reports.recv().unwrap();
            assert_eq!(worker, Some(0));
            let forward = Arc::new(Forward {
                wakes: AtomicUsize::new(0),
                inner: waker,
            });
            let before = rescued(&scheduler);
            let released = Arc::new(AtomicBool::new(false));
            let timer: Arc<Mutex<Option<(Instant, Sleep)>>> = Arc::default();
            // Worker 0 registers a sleep, which goes into its own timer queue, with the waiter's waker, then is held.
            let blocker = {
                let scheduler = Arc::clone(&scheduler);
                let timer = Arc::clone(&timer);
                let waker = Waker::from(Arc::clone(&forward));
                hold(&Arc::clone(&scheduler), 0, &released, move || {
                    // The sleep fixes its deadline when first polled, so take the start time before that.
                    let registered = Instant::now();
                    let mut sleep = sleep(&scheduler, DELAY);
                    assert!(
                        sleep
                            .as_mut()
                            .poll(&mut Context::from_waker(&waker))
                            .is_pending()
                    );
                    *timer.lock().unwrap() = Some((registered, sleep));
                })
            };
            // Worker 0 is held, so only rescue can fire its timer.
            wait_until(
                &format!("rescue fires worker 0's timer ({workers} workers, affine {affine})"),
                || forward.wakes.load(Ordering::SeqCst) > 0,
            );
            let registered = timer.lock().unwrap().as_ref().unwrap().0;
            assert!(registered.elapsed() >= DELAY, "the timer fired early");
            wait_until("rescue counts the timer", || rescued(&scheduler) > before);
            // The woken waiter waits in its preferred worker's inbox, rather than running on the rescuer.
            assert!(
                reports.try_recv().is_err(),
                "the waiter ran while worker 0 was held"
            );
            assert_eq!(scheduler.tasks.shared.workers[0].incoming.len(), 1);
            released.store(true, Ordering::Release);
            step("joining the task that held worker 0");
            assert_eq!(block_on(blocker).unwrap(), Some(0));
            drop(timer.lock().unwrap().take());
            step("joining the rescued waiter");
            assert_eq!(block_on(waiter).unwrap(), Some(0));
            step(format!("shutting down {workers} workers"));
            block_on(scheduler.shutdown());
        }
    });
}

#[test]
fn spawn_on_worker_places_a_task_on_the_chosen_worker() {
    test_support::run(|| {
        // Under exclusive placement, the task runs where it was placed, from another thread and from a worker.
        let (scheduler, _events) = build(4, Exclusive, false);
        for worker in 0..4 {
            let own = Arc::clone(&scheduler);
            step(format!("joining a task spawned on worker {worker}"));
            let task = scheduler
                .spawn_on_worker(worker, async move { own.current_worker() })
                .unwrap();
            assert_eq!(block_on(task).unwrap(), Some(worker));
        }
        let own = Arc::clone(&scheduler);
        let nested = scheduler
            .spawn_on_worker(1, async move {
                let mut placed = Vec::new();
                for worker in [1, 3] {
                    let inner = Arc::clone(&own);
                    let task = own
                        .spawn_on_worker(worker, async move { inner.current_worker() })
                        .unwrap();
                    placed.push(task.await.unwrap());
                }
                placed
            })
            .unwrap();
        step("joining tasks spawned from worker 1");
        assert_eq!(block_on(nested).unwrap(), [Some(1), Some(3)]);
        // A worker the scheduler does not have is a caller's error, and panics; any worker after closure is refused.
        assert_out_of_range(&scheduler, 4);
        scheduler.close();
        assert_eq!(
            scheduler.spawn_on_worker(0, async {}).err(),
            Some(SpawnError::SchedulerClosed)
        );
        step("shutting down the scheduler under exclusive placement");
        block_on(scheduler.shutdown());

        // Under work stealing, too, the task is first queued in the chosen worker's inbox: with both workers held, nothing takes it before the test looks.
        let (scheduler, _events) = build(2, WorkStealing, false);
        let released = Arc::new(AtomicBool::new(false));
        let blockers: Vec<_> = (0..2)
            .map(|worker| hold(&scheduler, worker, &released, || {}))
            .collect();
        let own = Arc::clone(&scheduler);
        let task = scheduler
            .spawn_on_worker(1, async move { own.current_worker() })
            .unwrap();
        let workers = &scheduler.tasks.shared.workers;
        assert!(workers[0].incoming.is_empty());
        assert_eq!(workers[1].incoming.len(), 1);
        released.store(true, Ordering::Release);
        for blocker in blockers {
            step("joining a task that held a worker");
            assert!(block_on(blocker).unwrap().is_some());
        }
        step("joining the placed task");
        assert!(block_on(task).unwrap().is_some());
        assert_out_of_range(&scheduler, 2);
        step("shutting down the scheduler under work stealing");
        block_on(scheduler.shutdown());
    });
}

#[test]
fn current_worker_names_the_running_worker() {
    test_support::run(|| {
        let (scheduler, _events) = build(2, Exclusive, false);
        let (other, _other_events) = build(1, WorkStealing, false);
        // Not a worker.
        assert_eq!(scheduler.current_worker(), None);
        for worker in 0..2 {
            let own = Arc::clone(&scheduler);
            let foreign = Arc::clone(&other);
            step(format!("joining a task on worker {worker}"));
            let task = scheduler
                .spawn_on_worker(worker, async move {
                    // A worker of another scheduler is not this one's.
                    (own.current_worker(), foreign.current_worker())
                })
                .unwrap();
            assert_eq!(block_on(task).unwrap(), (Some(worker), None));
        }
        // It agrees with the worker the scheduler itself records for the task.
        let own = Arc::clone(&scheduler);
        let shared = Arc::clone(&scheduler.tasks.shared);
        step("joining a task placed by spawn");
        let task = scheduler
            .spawn(async move { (own.current_worker(), crate::worker::current(&shared)) })
            .unwrap();
        let (named, recorded) = block_on(task).unwrap();
        assert!(named.is_some());
        assert_eq!(named, recorded);
        step("shutting down");
        block_on(scheduler.shutdown());
        block_on(other.shutdown());
    });
}

// `spawn_on_worker` for a worker the scheduler does not have panics, dropping its future unpolled.
fn assert_out_of_range(scheduler: &NativeScheduler, worker: usize) {
    struct Dropped(Arc<AtomicBool>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    let dropped = Arc::new(AtomicBool::new(false));
    let polled = Arc::new(AtomicBool::new(false));
    let future = {
        let guard = Dropped(Arc::clone(&dropped));
        let polled = Arc::clone(&polled);
        async move {
            let _guard = guard;
            polled.store(true, Ordering::SeqCst);
        }
    };
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        scheduler.spawn_on_worker(worker, future)
    }));
    assert!(result.is_err(), "worker {worker} was accepted");
    assert!(dropped.load(Ordering::SeqCst));
    assert!(!polled.load(Ordering::SeqCst));
}

#[test]
fn spawn_on_worker_leaves_spawns_turn_where_it_was() {
    test_support::run(|| {
        // Under exclusive placement each task's first poll is on the worker it was queued on, which shows where `spawn` placed it.
        let (scheduler, _events) = build(3, Exclusive, false);
        let mut placed = Vec::new();
        for chosen in [None, Some(2), Some(2), None, None, None] {
            let own = Arc::clone(&scheduler);
            let future = async move { own.current_worker() };
            let task = match chosen {
                Some(worker) => scheduler.spawn_on_worker(worker, future),
                None => scheduler.spawn(future),
            }
            .unwrap();
            step(format!("joining the task spawned on {chosen:?}"));
            placed.push(block_on(task).unwrap());
        }
        // `spawn` goes on from worker 1 after the two placed on worker 2, as if they had not been spawned.
        assert_eq!(placed, [0, 2, 2, 1, 2, 0].map(Some));
        step("shutting down");
        block_on(scheduler.shutdown());
    });
}

#[test]
fn the_default_selectors_options_choose_the_placement() {
    test_support::run(|| {
        for placement in [WorkStealing, Exclusive] {
            let scheduler = NativeScheduler::with_options(NativeOptions {
                worker_count: 2,
                placement,
                ..Default::default()
            })
            .unwrap();
            assert_eq!(
                scheduler.tasks.shared.exclusive,
                placement == Exclusive,
                "{placement:?}"
            );
            step(format!("shutting down under {placement:?}"));
            block_on(scheduler.shutdown());
        }
        assert_eq!(NativeOptions::default().placement, WorkStealing);
        assert_eq!(NativeExecutorOptions::default().placement, WorkStealing);
    });
}

// Remote wakes racing a worker going to sleep (`design/worker-progress.md`). Under exclusive placement a wake wakes only the task's own worker, and only that worker looks at its inbox, so no other worker's search would hide a lost wake. A task waits on worker 0 again and again; each time, once it has registered its waker, another thread wakes it after a delay that grows from none to a few microseconds and starts again, sweeping the window in which worker 0 advertises sleep, checks its inbox and waits. Alternate wakes come from the root thread and from a task on worker 1. A lost wake hangs, and fails at the watchdog.
#[test]
fn exclusive_remote_wakes_racing_a_worker_going_to_sleep_are_not_lost() {
    for affine in [false, true] {
        test_support::run(move || {
            let (scheduler, _events) = build(2, Exclusive, affine);
            race(&scheduler, &format!("affine: {affine}"));
        });
    }
    test_support::run(|| {
        let scheduler = Arc::new(
            NativeScheduler::with_options(NativeOptions {
                worker_count: 2,
                placement: Exclusive,
                ..Default::default()
            })
            .unwrap(),
        );
        race(&scheduler, "the default selector");
    });
}

const RACES: usize = 20_000;

fn race(scheduler: &Arc<NativeScheduler>, configuration: &str) {
    for iteration in 0..RACES {
        let fired = Arc::new(AtomicBool::new(false));
        let slot = Arc::new(Mutex::new(None::<Waker>));
        let (registered, registration) = mpsc::channel();
        let own = Arc::clone(scheduler);
        let task = {
            let fired = Arc::clone(&fired);
            let slot = Arc::clone(&slot);
            scheduler
                .spawn_on_worker(0, async move {
                    poll_fn(|context| {
                        if fired.load(Ordering::Acquire) {
                            return Poll::Ready(own.current_worker());
                        }
                        *slot.lock().unwrap() = Some(context.waker().clone());
                        let _ = registered.send(());
                        Poll::Pending
                    })
                    .await
                })
                .unwrap()
        };
        step(format!(
            "waiting for race {iteration} to register, with {configuration}"
        ));
        registration.recv().unwrap();
        for _ in 0..(iteration % 64) * 16 {
            std::hint::spin_loop();
        }
        fired.store(true, Ordering::Release);
        let waker = slot.lock().unwrap().take().unwrap();
        let waking = if iteration % 2 == 0 {
            waker.wake();
            None
        } else {
            Some(
                scheduler
                    .spawn_on_worker(1, async move { waker.wake() })
                    .unwrap(),
            )
        };
        step(format!("joining race {iteration}, with {configuration}"));
        assert_eq!(block_on(task).unwrap(), Some(0), "race {iteration}");
        if let Some(waking) = waking {
            block_on(waking).unwrap();
        }
    }
    step(format!("shutting down, with {configuration}"));
    block_on(scheduler.shutdown());
}
