// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::sync::{
    fence,
    thread::{self, Thread},
};
#[cfg(all(test, loom))]
use crate::sync::{thread::LocalCell, thread_local};
use crate::task_service::CachePadded;
use crate::task_service::Runnable;
use crate::task_service::Shared;
use crossbeam_deque::{Injector, Steal, Stealer, Worker};
use std::cell::{Cell, RefCell};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::{task::Waker, time::Duration};

/// A worker's local queues: the two generations of its ready queue, then its urgent queue (`LocalWorker::urgent`).
pub(crate) type Queues = [Worker<Runnable>; 3];

/// How a stuck worker was observed. Release builds record every mark as `Poll`; test and diagnostic builds classify it: a worker in idle code that is no longer sleeping is `LeavingIdle`, and any other starts `Unclassified` until the monitor's next pass tells a `Batch` that completed a task poll from a `Poll` that did not.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stuck {
    Poll,
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    Batch,
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    Unclassified,
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    LeavingIdle,
}

/// Written by the owner at each turn boundary and read by the stall monitor. It has its own cache line, so the owner's stores do not disturb workers reading its queues and flags.
#[repr(align(128))]
#[derive(Default)]
pub(crate) struct Heartbeat {
    pub(crate) turns: AtomicUsize,
    // Completed task polls, which tell a long batch from a single stuck poll.
    #[cfg(any(test, feature = "diagnostics"))]
    pub(crate) polls: AtomicUsize,
    // Set while the owner is in its idle path, from before it advertises sleeping until it resumes, so that a marked worker leaving idle is recognised.
    #[cfg(any(test, feature = "diagnostics"))]
    pub(crate) idle: AtomicBool,
}

/// A worker's timer queue and its published deadline. The owner mutates the queue on every timer operation, so it has its own cache lines, apart from the flags and queues that other workers read and write.
#[repr(align(128))]
pub(crate) struct Timers {
    // Locked by the owner for its own timer operations and passes, and directly by other threads for registration, update and release. Never held across a waker call or a task poll.
    pub(crate) queue: crate::spin_lock::SpinLock<base_scheduler_timers::local::TimerQueue<Waker>>,
    // A lower bound of the earliest live deadline in `queue`, in clock nanoseconds since `epoch`. Written only under the queue lock.
    pub(crate) deadline: AtomicU64,
    // The scheduler's construction time, copied here so that timer operations read only this worker's lines.
    pub(crate) epoch: std::time::Instant,
    // Set under the queue lock by closure, before the scheduler publishes it, so registrations need not read shared scheduler state.
    pub(crate) closed: AtomicBool,
}

// Keep each worker's flags off its neighbors' cache lines.
// Fields that one thread or another writes often each have a 128-byte block of their own, apart from those that other workers read on every search, such as `affine`, `stuck` and `stealers`: the heartbeat, which the owner writes on every turn; `sleeping`, which it writes on every idle transition and wakers swap; and the timers and incoming queue. Each is aligned to its block, as crossbeam pads `Injector`'s ends on x86-64 and aarch64, and Rust places no field in another's padding, so the small fields share a block only with each other there; elsewhere, crossbeam pads to the smaller lines those targets have, which no adjacent-line prefetcher pairs. With `sleeping` among them, a search's loads of a victim's flags missed on a line its owner had just written.
#[repr(align(128))]
pub(crate) struct WorkerState {
    pub(crate) incoming: Injector<Runnable>,
    pub(crate) timers: Timers,
    pub(crate) heartbeat: Heartbeat,
    // Set by the stall monitor while this worker's heartbeat is stalled: 0, or 1 + `Stuck`.
    stuck: AtomicU8,
    // Rescues of this worker while its mark is unclassified, counted under the class the monitor later assigns.
    #[cfg(any(test, feature = "diagnostics"))]
    pub(crate) unclassified_rescues: AtomicUsize,
    stealers: [Stealer<Runnable>; 3],
    sleeping: CachePadded<crate::sync::SleepingFlag>,
    // Whether this worker's selector worker is affine (`design/selector-affinity.md`): other workers take from its local queues only once it stops reaching turn boundaries. Set when it enters its driver.
    pub(crate) affine: AtomicBool,
    thread: OnceLock<Thread>,
    driver_waker: OnceLock<Waker>,
}

impl WorkerState {
    pub(crate) fn new(
        stealers: [Stealer<Runnable>; 3],
        timer_capacity: usize,
        epoch: std::time::Instant,
    ) -> Self {
        let queue = crate::spin_lock::SpinLock::new(
            base_scheduler_timers::local::TimerQueue::with_capacity(timer_capacity),
        );
        Self {
            incoming: Injector::new(),
            timers: Timers {
                queue,
                deadline: AtomicU64::new(crate::worker_timers::NO_DEADLINE),
                epoch,
                closed: AtomicBool::new(false),
            },
            heartbeat: Heartbeat::default(),
            stuck: AtomicU8::new(0),
            #[cfg(any(test, feature = "diagnostics"))]
            unclassified_rescues: AtomicUsize::new(0),
            stealers,
            sleeping: CachePadded(crate::sync::SleepingFlag::new(false)),
            affine: AtomicBool::new(false),
            thread: OnceLock::new(),
            driver_waker: OnceLock::new(),
        }
    }

    #[cfg(all(test, not(loom)))]
    pub(crate) fn set_sleeping(&self, sleeping: bool) {
        self.sleeping.store(sleeping, Ordering::SeqCst);
    }

    pub(crate) fn is_sleeping(&self) -> bool {
        self.sleeping.load(Ordering::SeqCst)
    }

    pub(crate) fn stuck(&self) -> Option<Stuck> {
        match self.stuck.load(Ordering::Relaxed) {
            0 => None,
            1 => Some(Stuck::Poll),
            2 => Some(Stuck::Batch),
            3 => Some(Stuck::Unclassified),
            _ => Some(Stuck::LeavingIdle),
        }
    }

    // Store only on change, so sampling a healthy worker does not dirty its cache line.
    pub(crate) fn set_stuck(&self, stuck: Option<Stuck>) {
        let value = match stuck {
            None => 0,
            Some(Stuck::Poll) => 1,
            Some(Stuck::Batch) => 2,
            Some(Stuck::Unclassified) => 3,
            Some(Stuck::LeavingIdle) => 4,
        };
        if self.stuck.load(Ordering::Relaxed) != value {
            self.stuck.store(value, Ordering::Relaxed);
        }
    }

    // Record a turn boundary. Only the owner writes its heartbeat.
    pub(crate) fn beat(&self) {
        let turns = &self.heartbeat.turns;
        turns.store(
            turns.load(Ordering::Relaxed).wrapping_add(1),
            Ordering::Relaxed,
        );
    }

    /// Wake this worker as `wake` does, if it is sleeping, without writing its flag otherwise: for a caller whose SeqCst fence, after publishing its work, pairs with the one the worker issues after setting its flag, so that either the worker's recheck sees the work, or this load sees the flag. `wake`'s swap would write the flag of every worker it is asked of, awake or not, taking each one's line from it.
    pub(crate) fn wake_if_sleeping(&self) -> bool {
        self.sleeping.load(Ordering::Relaxed) && self.wake()
    }

    pub(crate) fn wake(&self) -> bool {
        if self.sleeping.swap(false, Ordering::SeqCst) {
            let target = self
                .thread
                .get()
                .expect("sleeping worker has registered its thread");
            // A completion published by this worker makes its driver turn return. Interrupt only another thread; a self-notification would leave a stale permit for the next idle turn.
            if target.id() != thread::current().id() {
                target.unpark();
                if let Some(waker) = self.driver_waker.get() {
                    waker.wake_by_ref();
                }
            }
            true
        } else {
            false
        }
    }
}

struct LocalWorker {
    identifier: usize,
    scheduler: Weak<Shared>,
    // The ready queue, which wakes and steals fill, and the batch being run; then the urgent queue (`urgent`), which this worker's own timer passes and its inbox fill. Freezing a batch flips which of the first two is which rather than swapping them, so the worker loop holds its context borrowed, shared with wakes, for its whole life, rather than reaching it through the thread-local at every task.
    queues: Queues,
    // The queue that this worker's wakes fill: the ready queue, or `urgent` while its own timer pass fires its wakers (`expire`), so that `schedule` needs no check of its own for them.
    ready: Cell<Queue>,
    // What the checks within a batch read and remember (`worker_timers::may_be_due`).
    check: crate::worker_timers::Check,
}

impl LocalWorker {
    fn new(
        identifier: usize,
        scheduler: Weak<Shared>,
        queues: Queues,
        source: crate::counter::Source,
    ) -> Self {
        Self {
            identifier,
            scheduler,
            queues,
            ready: Cell::new(Queue::First),
            check: crate::worker_timers::Check::new(source),
        }
    }

    // The queue that wakes and steals fill, which the next batch runs; `urgent` during this worker's own timer pass.
    fn ready(&self) -> &Worker<Runnable> {
        &self.queues[self.ready.get() as usize]
    }

    // The batch being run, outside a timer pass.
    fn current(&self) -> &Worker<Runnable> {
        debug_assert!(
            self.ready.get() != Queue::Urgent,
            "the batch is read outside the worker's own timer pass"
        );
        &self.queues[usize::from(self.ready.get() == Queue::First)]
    }

    // The tasks this worker's own timer passes wake, then the wakes from other threads that it admits from its inbox, which it polls before the rest of its ready tasks: at a batch's start for those of its boundary, and at once for those of a check within it. Other workers take from it as from the others, so that a task it holds still moves when the one before it blocks.
    fn urgent(&self) -> &Worker<Runnable> {
        &self.queues[2]
    }

    // Freezes the ready queue as the batch to run, leaving the emptied batch to fill, and says whether the batch holds any task. The batch queue is empty: fresh, or run until empty.
    fn freeze(&self) -> bool {
        debug_assert!(self.current().is_empty(), "a batch runs until it is empty");
        self.ready.set(if self.ready.get() == Queue::First {
            Queue::Second
        } else {
            Queue::First
        });
        !self.current().is_empty()
    }

    // This worker's own timer pass: fire its due timers, keeping the tasks they wake on this worker in `urgent`.
    #[inline(always)]
    fn expire(&self, shared: &Arc<Shared>, expired: &mut Vec<Waker>) {
        let ready = self.ready.replace(Queue::Urgent);
        crate::worker_timers::expire(shared, self.identifier, expired, false);
        self.ready.set(ready);
    }
}

// An index into a worker's `Queues`, whose range the compiler knows, so that indexing by it needs no bounds check.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Queue {
    First = 0,
    Second = 1,
    Urgent = 2,
}

/// On worker `worker`'s own thread, as it enters its idle path: store it asleep, so that the first task it keeps after has the monitor watch it again (`wake_for_local`).
fn asleep(worker: &WorkerState) {
    worker.sleeping.store(true, Ordering::SeqCst);
    WATCHED.set(false);
}

/// Whether `worker` has tasks in its local queues.
pub(crate) fn queued(worker: &WorkerState) -> bool {
    !worker.stealers.iter().all(Stealer::is_empty)
}

thread_local! {
    static CURRENT_WORKER: RefCell<Option<LocalWorker>> = const { RefCell::new(None) };
    // Set while this thread's driver turn dispatches events, so that `schedule` can tell a wake by this worker's own I/O state from a wake by a task or another thread.
    static DRIVING: Cell<bool> = const { Cell::new(false) };
    // Whether this thread's worker, affine, has had the monitor watch it since it last stored itself asleep (`wake_for_local`).
    static WATCHED: Cell<bool> = const { Cell::new(false) };
}

pub(crate) fn is_worker() -> bool {
    CURRENT_WORKER.with(|current| current.borrow().is_some())
}

pub(crate) fn assert_outside_worker() {
    assert!(
        !is_worker(),
        "cannot synchronously wait on a native scheduler worker; use .await"
    );
}

/// The current thread's worker identifier, if it is a worker of `shared`.
pub(crate) fn current(shared: &Arc<Shared>) -> Option<usize> {
    CURRENT_WORKER.with(|current| {
        let current = current.borrow();
        let local = current.as_ref()?;
        std::ptr::eq(local.scheduler.as_ptr(), Arc::as_ptr(shared)).then_some(local.identifier)
    })
}

pub(crate) fn schedule(shared: &Arc<Shared>, runnable: Runnable) {
    let mut preferred = runnable.metadata().worker.load(Ordering::Relaxed);
    // Under exclusive placement a stuck mark moves no task: a task woken for a stuck worker waits for it.
    let exclusive = shared.exclusive;
    let remote = CURRENT_WORKER.with(|current| {
        let current = current.borrow();
        if let Some(worker) = current.as_ref() {
            // A worker of the same scheduler keeps the task when it is the preferred worker, or, under work stealing, when the preferred worker is stuck and cannot run it. It also keeps a task woken by its own driver turn: the registration or ring operation that woke the task belongs to this worker, so after a steal, routing to the last poller would make every later event of that task a remote push, and often a wake, until it was stolen back; and under exclusive placement, the task reaches the worker that owns its I/O at its first such wake. A rescue never runs inside a driver turn: the pre-park check runs before the idle turn, and a monitor host may not run passes on a worker (`MonitorHost::start`).
            if std::ptr::eq(worker.scheduler.as_ptr(), Arc::as_ptr(shared))
                && (preferred == worker.identifier
                    || DRIVING.get()
                    || (!exclusive && shared.workers[preferred].stuck().is_some()))
            {
                preferred = worker.identifier;
                // During its own timer pass, `urgent`: this worker polls the task before any other, unless an idle worker takes it first.
                worker.ready().push(runnable);
                return None;
            }
        }
        Some(runnable)
    });
    let kept = remote.is_none();
    if let Some(runnable) = remote {
        // Otherwise skip a stuck preferred worker's inbox, which is searched only after every other worker runs out of local work; but not under exclusive placement, where nothing else would search it.
        if !exclusive && shared.workers[preferred].stuck().is_some() {
            preferred = unstuck(shared, preferred);
        }
        shared.workers[preferred].incoming.push(runnable);
    } else if shared.workers.len() == 1 {
        // The sole worker is already executing this callback and will observe its local queue before waiting again.
        return;
    }
    // Publication precedes the sleeping flag exchange. A worker publishes its sleeping flag before rechecking queues, so a racing wake is retained.
    if kept {
        wake_for_local(shared, preferred, preferred);
    } else {
        shared.wake_idle(preferred);
    }
}

/// After worker `identifier`, on its own thread, pushed tasks into its own local queues: wake an idle worker, `preferred` first, as `wake_idle` does, to take them. An affine worker keeps them while it reaches turn boundaries, and wakes no idle worker for them unless the monitor has marked it stuck, which opens its queues to any. With rescue on, the first tasks it keeps since it last stored itself asleep have the monitor watch it, waking the monitor if it is not watching (`Monitor::watch`), however the worker was woken. The fence pairs with the one the monitor issues when it stops watching: either its look then sees these tasks, or this sees it stopped. Under exclusive placement, whether or not the worker is affine, no other worker may take them, so none is woken and the monitor does not watch.
fn wake_for_local(shared: &Shared, identifier: usize, preferred: usize) {
    let worker = &shared.workers[identifier];
    if shared.exclusive {
        // Its own flag is cleared, as a wake would have, as in an idle turn that wakes its own tasks.
        worker.wake_if_sleeping();
        return;
    }
    if worker.affine.load(Ordering::Relaxed) {
        // Its own flag is cleared, as a wake would have, as in an idle turn that wakes its own tasks, so that a remote wake looks for a worker that is idle instead.
        worker.wake_if_sleeping();
        if !shared.rescue {
            return;
        }
        // The first task it keeps since it last stored itself asleep has the monitor watch it, which then watches on while it is awake or holds tasks (`State::look`): the tasks it keeps after cost it nothing more.
        let watched = WATCHED.replace(true);
        let stuck = worker.stuck().is_some();
        if watched && !stuck {
            return;
        }
        fence(Ordering::SeqCst);
        if !watched {
            shared.monitor.watch();
        }
        if !stuck {
            return;
        }
    } else {
        fence(Ordering::SeqCst);
    }
    shared.wake_sleeping(preferred);
}

// The next worker after `preferred` that is not stuck, or `preferred` if every worker is.
fn unstuck(shared: &Shared, preferred: usize) -> usize {
    let count = shared.workers.len();
    (1..count)
        .map(|offset| (preferred + offset) % count)
        .find(|&candidate| shared.workers[candidate].stuck().is_none())
        .unwrap_or(preferred)
}

fn search(shared: &Shared, local: &LocalWorker, iteration: usize) -> Steal<Runnable> {
    let incoming = &shared.workers[local.identifier].incoming;
    let mut retry = false;
    // Admit wakes from other threads at each batch boundary, even while local tasks keep waking themselves, as each check within a batch does: into `urgent`, after the tasks the boundary's timer pass woke, so that one arriving after a batch's last check starts the next batch rather than waiting for it. They include the timers that the monitor or an idle worker rescued for this worker when no other could take them.
    if !incoming.is_empty() {
        let _ = take_stolen(incoming.steal_batch(local.urgent()), &mut retry);
    }
    // The tasks the boundary's timer pass woke start the batch.
    if let Some(runnable) = local.urgent().pop() {
        return Steal::Success(runnable);
    }
    if let Some(runnable) = local.ready().pop() {
        return Steal::Success(runnable);
    }
    // Every queued or currently polled runnable holds an existing outstanding token. A racing publication still follows the idle fence, recheck, and wake protocol. Under exclusive placement a worker takes nothing from another.
    if shared.workers.len() == 1 || shared.exclusive || !shared.has_runnables() {
        return search_result(retry);
    }
    // In a scheduler without affine workers, one load here spares one per victim below.
    let any_affine = shared.affine.load(Ordering::Relaxed);
    // Only steal after exhausting this worker's own work. Rotate the first victim so idle workers do not always contend on worker zero.
    for offset in 0..shared.workers.len() {
        let victim = local
            .identifier
            .wrapping_add(iteration)
            .wrapping_add(offset)
            % shared.workers.len();
        if victim == local.identifier {
            continue;
        }
        let worker = &shared.workers[victim];
        // Both generations remain stealable while their owner flips their roles, and so does its urgent queue, which is taken first, unless the owner is affine and not marked stuck.
        let affine =
            any_affine && worker.affine.load(Ordering::Relaxed) && worker.stuck().is_none();
        for (queue, stealer) in worker.stealers.iter().enumerate().rev().filter(|_| !affine) {
            // A steal pins crossbeam's epoch before it finds a queue empty, and the urgent queue usually is: looking first costs two loads and a fence, as the steal's own check does, but no pin.
            if queue == Queue::Urgent as usize && stealer.is_empty() {
                continue;
            }
            if let Some(runnable) =
                take_stolen(stealer.steal_batch_and_pop(local.ready()), &mut retry)
            {
                return Steal::Success(runnable);
            }
        }
        // Remote wakes remain stealable while the previous worker is busy.
        if let Some(runnable) = take_stolen(
            worker.incoming.steal_batch_and_pop(local.ready()),
            &mut retry,
        ) {
            return Steal::Success(runnable);
        }
    }
    search_result(retry)
}

fn search_result(retry: bool) -> Steal<Runnable> {
    if retry { Steal::Retry } else { Steal::Empty }
}

fn take_stolen<Value>(result: Steal<Value>, retry: &mut bool) -> Option<Value> {
    match result {
        Steal::Success(value) => Some(value),
        Steal::Retry => {
            *retry = true;
            None
        }
        Steal::Empty => None,
    }
}

// A pre-park rescue may have scheduled a task into a queue the search already passed, or cleared this worker's sleeping flag without an unpark. Rescan instead of parking.
fn retry_after_rescue(rescued: bool, result: Steal<Runnable>) -> Steal<Runnable> {
    if rescued && matches!(result, Steal::Empty) {
        Steal::Retry
    } else {
        result
    }
}

fn yield_on_retry(result: Steal<Runnable>) -> Steal<Runnable> {
    if matches!(result, Steal::Retry) {
        thread::yield_now();
    }
    result
}

fn finish_idle_search(
    worker: &WorkerState,
    result: Steal<Runnable>,
    should_park: impl FnOnce() -> bool,
    park: impl FnOnce(),
) -> Option<Runnable> {
    let runnable = match result {
        Steal::Success(runnable) => Some(runnable),
        Steal::Retry => None,
        Steal::Empty => {
            if should_park() {
                park();
            }
            None
        }
    };
    worker.sleeping.store(false, Ordering::SeqCst);
    runnable
}

fn drive(
    driver: &mut Option<&mut dyn base_scheduler_selector::SelectorWorker>,
    timeout: Option<Duration>,
) {
    if let Some(active) = driver.as_mut() {
        // A panicking turn ends this worker's thread, and its flag with it.
        DRIVING.set(true);
        let result = active.turn(timeout);
        DRIVING.set(false);
        if !matches!(result, Ok(false)) {
            *driver = None;
        }
    } else {
        match timeout {
            Some(timeout) if !timeout.is_zero() => thread::park_timeout(timeout),
            Some(_) => {}
            None => thread::park(),
        }
    }
}

pub(crate) fn run(shared: Arc<Shared>, identifier: usize, queues: Queues) {
    run_loop(shared, identifier, queues, None);
}

pub(crate) fn run_driven<D: base_scheduler_selector::SelectorDriver>(
    shared: Arc<Shared>,
    identifier: usize,
    queues: Queues,
    driver: D,
) {
    use base_scheduler_selector::SelectorWorker;
    let mut driver = driver.enter();
    if driver.affine() {
        shared.workers[identifier]
            .affine
            .store(true, Ordering::Relaxed);
        shared.affine.store(true, Ordering::Relaxed);
    }
    shared.workers[identifier]
        .driver_waker
        .set(driver.waker())
        .expect("worker driver registered once");
    run_loop(shared, identifier, queues, Some(&mut driver));
}

fn run_loop(
    shared: Arc<Shared>,
    identifier: usize,
    queues: Queues,
    driver: Option<&mut dyn base_scheduler_selector::SelectorWorker>,
) {
    // The kernel ends a timed wait up to the thread's timer slack late, 50 µs by default, to coalesce wakes; a timerfd had none. With one nanosecond a wait still ends up to about 0.1% of its length late (0.5% for a thread with a positive nice value), which exceeds the old 50 µs only beyond about 50 ms. Threads and processes the worker starts inherit it. A refusal, as from a seccomp filter, leaves the default slack, so its result is ignored. Android keeps its own, which its platform rewrites per thread on every app state change, for power (AOSP `libprocessgroup/profiles/task_profiles.json`).
    #[cfg(target_os = "linux")]
    // SAFETY: `PR_SET_TIMERSLACK` takes an integer and changes only this thread's slack.
    let _ = unsafe { libc::prctl(libc::PR_SET_TIMERSLACK, 1 as libc::c_ulong) };
    let worker = &shared.workers[identifier];
    worker
        .thread
        .set(thread::current())
        .expect("worker thread registered once");
    CURRENT_WORKER.with(|context| {
        context.replace(Some(LocalWorker::new(
            identifier,
            Arc::downgrade(&shared),
            queues,
            shared.source,
        )))
    });
    // Wakes borrow the context beside the loop, and nothing borrows it mutably until the loop ends.
    CURRENT_WORKER.with(|context| {
        let context = context.borrow();
        let local = context.as_ref().expect("worker context is installed");
        work(&shared, local, driver);
    });
    CURRENT_WORKER.with(|current| current.take());
    // The worker found the scheduler finished. Another may have read the count of outstanding runnables from before this worker's last retirement, as this one read closure from before it, and gone to sleep. Its wake comes from here, after this worker's retirements, so that it need not come from each retirement, on the run loop.
    shared.wake_all_fenced();
}

// The worker loop, with this thread's worker context.
fn work(
    shared: &Arc<Shared>,
    local: &LocalWorker,
    mut driver: Option<&mut dyn base_scheduler_selector::SelectorWorker>,
) {
    let identifier = local.identifier;
    let worker = &shared.workers[identifier];
    let mut expired = crate::worker_timers::buffer();
    let mut iteration = 0usize;
    let mut needs_turn = false;
    loop {
        iteration = iteration.wrapping_add(1);
        worker.beat();
        local.expire(shared, &mut expired);
        if shared.finished() {
            // Closure may have followed the open timer pass above. Notify local waiters before retiring this worker, even when no task futures remain. The tasks this wakes may go to the ready queue: the shutdown drain runs every queue.
            crate::worker_timers::expire(shared, identifier, &mut expired, false);
            if let Some(active) = driver.as_mut() {
                active.close();
                drive(&mut driver, None);
                continue;
            }
            break;
        }
        let runnable = match search(shared, local, iteration) {
            Steal::Empty => {
                #[cfg(any(test, feature = "diagnostics"))]
                worker.heartbeat.idle.store(true, Ordering::Relaxed);
                asleep(worker);
                // Pair with the enqueuer's fence: either this search observes its queued work, or the enqueuer observes this worker's flag. No count of idle workers is kept besides: keeping one cost every idle transition two locked writes to a line all the workers share, to spare a wake the loads of each worker's flag.
                fence(Ordering::SeqCst);
                let rescued = crate::monitor::assist(shared, identifier, &mut expired);
                // Recheck after publishing the sleeping flag. An unpark token remains available if work arrives immediately before park().
                let runnable = finish_idle_search(
                    worker,
                    retry_after_rescue(rescued, search(shared, local, iteration)),
                    || !shared.finished(),
                    || {
                        needs_turn = false;
                        drive(
                            &mut driver,
                            crate::worker_timers::timeout(shared, identifier),
                        )
                    },
                );
                // Leaving idle is a turn boundary: the batch that follows starts a new heartbeat.
                worker.beat();
                #[cfg(any(test, feature = "diagnostics"))]
                worker.heartbeat.idle.store(false, Ordering::Relaxed);
                runnable
            }
            result => yield_on_retry(result).success(),
        };
        let Some(runnable) = runnable else {
            continue;
        };
        // Publish completions between ready batches. If the queue emptied, the idle path above already collected them with its actual wait timeout.
        if needs_turn {
            drive(&mut driver, Some(Duration::ZERO));
        }
        run_ready_batch(shared, local, runnable, &mut expired);
        needs_turn = true;
    }
}

/// Task polls between a worker's checks within a batch. A batch runs every task that was ready at its start, so on a worker with many ready tasks its boundary, where it fires its due timers and admits wakes from other threads, comes once per round of them. A check every this many polls bounds how many polls of other tasks run between a due timer, or a remote wake, and its task's poll to this many, if this worker last polled the task. That bounds the delay in time while this many polls take less than the stall monitor's threshold, 1 ms, so any poll under about 250 µs; a longer one, which the budget allows, is a stall the monitor rescues (`design/stall-rescue.md`). The check is cheap enough to make this often where it reads the CPU's counter rather than the clock, on x86-64 Linux under the `tsc` clocksource and on aarch64 (`counter`); elsewhere, while a deadline is published, each check reads the clock.
pub(crate) const CHECK_INTERVAL: usize = 4;
// `run_ready_batch` counts down from one less.
const _: () = assert!(CHECK_INTERVAL >= 2);

#[inline(always)]
fn run_ready_batch(
    shared: &Arc<Shared>,
    local: &LocalWorker,
    first: Runnable,
    expired: &mut Vec<Waker>,
) {
    let identifier = local.identifier;
    start_batch(shared, local);
    run_task(shared, identifier, first);
    // The rest of the tasks the boundary woke or admitted, if any, run before the batch.
    if !local.urgent().is_empty() {
        run_urgent(shared, local);
    }
    // The batch stays this queue until it is empty, so the index is read once, not after every opaque task poll.
    let batch = local.current();
    // The polls left before the next check; the first task counts towards the first interval.
    let mut polls = CHECK_INTERVAL - 1;
    while let Some(task) = batch.pop() {
        run_task(shared, identifier, task);
        polls -= 1;
        if polls == 0 {
            polls = CHECK_INTERVAL;
            check_within_batch(shared, local, expired);
        }
    }
}

/// Freeze the batch: wakes during task polling go into the now-empty next queue. While tasks wait behind the first, in the batch or in `urgent` after what the boundary's timer pass woke or its inbox admitted, wake an idle worker to take them should the first block, or have the monitor watch this worker if it is affine (`wake_for_local`). Then have the batch's first check read the clock.
#[inline(always)]
fn start_batch(shared: &Shared, local: &LocalWorker) {
    let batch = local.freeze();
    if batch || !local.urgent().is_empty() {
        wake_for_local(shared, local.identifier, usize::MAX);
    }
    local.check.renew();
}

#[inline(always)]
fn run_task(shared: &Shared, identifier: usize, task: Runnable) {
    task.metadata().worker.store(identifier, Ordering::Relaxed);
    let scoped = task.metadata().scoped.clone();
    // Contain task-machinery panics as well as the guarded future's panics.
    crate::panic::contain(|| {
        base_scheduler::budget::budget(|| task.run());
    });
    // The runnable has ended, so it can no longer reach a scoped future.
    if let Some(scoped) = scoped {
        scoped.release();
    }
    #[cfg(any(test, feature = "diagnostics"))]
    shared.workers[identifier]
        .heartbeat
        .polls
        .fetch_add(1, Ordering::Relaxed);
    shared.retire_runnable();
}

// Poll the tasks this worker's own timer pass woke, and the remote wakes it admitted after them. A task they wake goes to the ready queue, as any other wake does.
fn run_urgent(shared: &Shared, local: &LocalWorker) {
    while let Some(task) = local.urgent().pop() {
        run_task(shared, local.identifier, task);
    }
}

/// Within a batch, fire this worker's due timers, admit wakes from other threads waiting in its inbox, and poll the tasks either made runnable before the rest of the batch: those the timers woke first.
///
/// The check inline costs a load of the published deadline, and while one is published a read of the counter, or of the clock where there is none, and a comparison (`worker_timers::may_be_due`), and the inbox's two indices.
#[inline(always)]
fn check_within_batch(shared: &Arc<Shared>, local: &LocalWorker, expired: &mut Vec<Waker>) {
    let worker = &shared.workers[local.identifier];
    let due = crate::worker_timers::may_be_due(shared, worker, &local.check);
    if !due && worker.incoming.is_empty() {
        return;
    }
    run_check_within_batch(shared, local, expired, due);
}

#[inline(never)]
fn run_check_within_batch(
    shared: &Arc<Shared>,
    local: &LocalWorker,
    expired: &mut Vec<Waker>,
    due: bool,
) {
    if due {
        local.expire(shared, expired);
    }
    // Crossbeam takes about half of the inbox, at most 32. A steal that races another, and what it leaves, wait for the next check or the boundary.
    let incoming = &shared.workers[local.identifier].incoming;
    if !incoming.is_empty() {
        let _ = incoming.steal_batch(local.urgent());
    }
    run_urgent(shared, local);
}

#[cfg(all(test, loom))]
mod loom;
#[cfg(all(test, not(loom)))]
mod tests;
