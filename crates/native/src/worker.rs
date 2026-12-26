// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::task_service::CachePadded;
use crate::task_service::Runnable;
use crate::task_service::Shared;
use crossbeam_deque::{Injector, Steal, Stealer, Worker};
use std::cell::{Cell, RefCell};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::thread::{self, Thread};
use std::{task::Waker, time::Duration};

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

// Keep each worker's flags off its neighbours' cache lines.
// Fields that one thread or another writes often each have a 128-byte block of their own, apart from those that other workers read on every search, such as `affine`, `stuck` and `stealers`: the heartbeat, which the owner writes on every turn; `sleeping`, which it writes on every idle transition and wakers swap; `seen`, which watchers write; and the timers and incoming queue. Each is aligned to its block, as crossbeam pads `Injector`'s ends on x86-64 and aarch64, and Rust places no field in another's padding, so the small fields share a block only with each other there; elsewhere, crossbeam pads to the smaller lines those targets have, which no adjacent-line prefetcher pairs. With `sleeping` among them, a search's loads of a victim's flags missed on a line its owner had just written.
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
    stealers: [Stealer<Runnable>; 2],
    sleeping: CachePadded<AtomicBool>,
    // Whether this worker's selector worker is affine (`design/selector-affinity.md`): other workers take from its local queues only once it stops reaching turn boundaries. Set when it enters its driver.
    affine: AtomicBool,
    seen: Seen,
    thread: OnceLock<Thread>,
    driver_waker: OnceLock<Waker>,
}

impl WorkerState {
    pub(crate) fn new(
        stealers: [Stealer<Runnable>; 2],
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
            sleeping: CachePadded(AtomicBool::new(false)),
            affine: AtomicBool::new(false),
            seen: Seen {
                turns: AtomicUsize::new(0),
                since: AtomicU64::new(NOT_SEEN),
                watchers: AtomicUsize::new(0),
            },
            thread: OnceLock::new(),
            driver_waker: OnceLock::new(),
        }
    }

    #[cfg(test)]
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
    // The ready queue, which wakes, steals and incoming batches fill, and the batch being run. Freezing a batch flips which queue is which rather than swapping them, so the worker loop holds its context borrowed, shared with wakes, for its whole life, rather than reaching it through the thread-local at every task.
    queues: [Worker<Runnable>; 2],
    // Whether the ready queue is `queues[1]`.
    flipped: Cell<bool>,
}

impl LocalWorker {
    fn new(identifier: usize, scheduler: Weak<Shared>, queues: [Worker<Runnable>; 2]) -> Self {
        Self {
            identifier,
            scheduler,
            queues,
            flipped: Cell::new(false),
        }
    }

    // The queue that wakes, steals and incoming batches fill, which the next batch runs.
    fn ready(&self) -> &Worker<Runnable> {
        &self.queues[usize::from(self.flipped.get())]
    }

    // The batch being run.
    fn current(&self) -> &Worker<Runnable> {
        &self.queues[usize::from(!self.flipped.get())]
    }

    // Freezes the ready queue as the batch to run, leaving the emptied batch to fill, and says whether the batch holds any task. The batch queue is empty: fresh, or run until empty.
    fn freeze(&self) -> bool {
        debug_assert!(self.current().is_empty(), "a batch runs until it is empty");
        self.flipped.set(!self.flipped.get());
        !self.current().is_empty()
    }
}

/// What idle workers watching an affine worker last saw: its heartbeat, and when they first saw it holding queued tasks with that heartbeat (`NOT_SEEN` for never), and how many watch it. Shared, so that a watcher that turns to other work hands on the observation rather than its clock. Written racily by watchers; a torn pair only makes one judgement early or late. Watchers write it, at each look and park's end, so it has its own cache lines, apart from the flags the worker's wakers use; the worker itself reads it at each task it keeps (`spared`).
#[repr(align(128))]
struct Seen {
    turns: AtomicUsize,
    since: AtomicU64,
    // The idle workers watching it, each from its look until its park returns (`Watching`), which spare the worker's own wakes for a watcher (`wake_for_local`) and the hand-off's while any is counted (`spared`): read on each, written only as watchers come and go.
    watchers: AtomicUsize,
}

/// Whether a wake for a watcher of affine `worker` is spared: it is not marked stuck, which opens its queues to any idle worker at once, and an idle worker watches it. That watcher looks again within `LOOK` of its last look, which a wake would only bring sooner: so a worker that turns and then stalls is seen holding tasks at its new heartbeat within `LOOK` of the turn, and judged stuck within `STALL` more.
fn spared(worker: &WorkerState) -> bool {
    worker.stuck().is_none() && worker.seen.watchers.load(Ordering::Relaxed) != 0
}

/// The longest a watcher parks before it looks again: half the stall threshold. A worker's own wakes do not bring its watchers to look sooner (`spared`), so this bounds how long after a turn one first sees it holding tasks at its new heartbeat, and so judging it stuck to one and a half thresholds after the later of its last turn boundary and its first task queued since, within the two that `design/selector-affinity.md` allows. Each watcher wakes at least twice a threshold for it, and more when a look finds its queues empty between tasks, which leaves the watcher uncounted for the worker's next task to wake.
const LOOK: u64 = crate::monitor::STALL / 2;

/// The affine workers an idle worker watches, from its look (`watch`) until its park returns (`Watching::end`), each counted in its `Seen::watchers`. Ended on drop too, so that a turn that panics leaves no count behind it.
pub(crate) struct Watching<'a> {
    shared: &'a Shared,
    victims: Vec<usize>,
}

impl<'a> Watching<'a> {
    pub(crate) fn new(shared: &'a Shared) -> Self {
        Self {
            shared,
            victims: Vec::new(),
        }
    }

    fn add(&mut self, victim: usize) {
        self.shared.workers[victim]
            .seen
            .watchers
            .fetch_add(1, Ordering::SeqCst);
        self.victims.push(victim);
    }

    /// Stop watching: then, after a fence that pairs with the one a worker issues after pushing into its own queues (`wake_for_local`), the caller's next look, or hand-off, sees what it pushed, or the worker sees this watcher gone and wakes another.
    fn end(&mut self) {
        if self.victims.is_empty() {
            return;
        }
        for victim in self.victims.drain(..) {
            self.shared.workers[victim]
                .seen
                .watchers
                .fetch_sub(1, Ordering::SeqCst);
        }
        std::sync::atomic::fence(Ordering::SeqCst);
    }
}

impl Drop for Watching<'_> {
    fn drop(&mut self) {
        self.end();
    }
}

/// `Seen::since` before any watcher has seen the worker hold queued tasks.
const NOT_SEEN: u64 = u64::MAX;

/// Whether an affine worker other than `identifier` is awake with tasks in its local queues.
fn holding(shared: &Shared, identifier: usize, victim: usize, worker: &WorkerState) -> bool {
    victim != identifier
        && worker.affine.load(Ordering::Relaxed)
        && !worker.is_sleeping()
        && !worker.stealers.iter().all(Stealer::is_empty)
        && shared.affine.load(Ordering::Relaxed)
}

/// For an idle worker about to park: look at every affine worker that is awake with tasks in its local queues (`design/selector-affinity.md`), and watch each, in `watching`, until the park returns. One that has held them without reaching a turn boundary for `STALL`, as watchers have seen it, is judged stuck, and its local queues may be stolen from. Returns such a worker, if any, and how long to park at most before looking again: until the next of the others could be judged stuck, and no longer than `LOOK`.
fn watch(
    shared: &Shared,
    identifier: usize,
    now: impl FnOnce() -> u64,
    watching: &mut Watching<'_>,
) -> (Option<usize>, Option<Duration>) {
    // Watching is rescue: the off switch disables it too. A scheduler without affine workers skips it after one load.
    if !shared.rescue || !shared.affine.load(Ordering::Relaxed) {
        return (None, None);
    }
    let mut now = Some(now);
    let mut clock = None;
    let (mut stuck, mut wait) = (None, None);
    for (victim, worker) in shared.workers.iter().enumerate() {
        if !holding(shared, identifier, victim, worker) {
            continue;
        }
        let turns = worker.heartbeat.turns.load(Ordering::Relaxed);
        let now = *clock.get_or_insert_with(|| now.take().expect("read once")());
        let seen = &worker.seen;
        let since = seen.since.load(Ordering::Relaxed);
        let since = if since != NOT_SEEN && seen.turns.load(Ordering::Relaxed) == turns {
            since
        } else {
            seen.turns.store(turns, Ordering::Relaxed);
            seen.since.store(now, Ordering::Relaxed);
            now
        };
        let due = since.saturating_add(crate::monitor::STALL);
        if now >= due {
            stuck = stuck.or(Some(victim));
        } else {
            wait = shorter(wait, Some(Duration::from_nanos((due - now).min(LOOK))));
            watching.add(victim);
        }
    }
    // Steal from a stuck one now. The others it watches keep their deadlines: should the steal find nothing, as when another idle worker took the tasks first, the park ends by then, as watching them, counted, has spared the wakes that would have ended it.
    (stuck, wait)
}

/// For a worker leaving idle with work, its watching ended: if an affine worker still holds queued tasks, and no other idle worker watches it, or it is marked stuck (`spared`), wake one to go on watching it, or to take its tasks, since this one no longer will.
fn hand_off(shared: &Shared, identifier: usize) {
    if shared.rescue
        && shared.affine.load(Ordering::Relaxed)
        && shared
            .workers
            .iter()
            .enumerate()
            .any(|(victim, worker)| holding(shared, identifier, victim, worker) && !spared(worker))
    {
        shared.wake_idle(usize::MAX);
    }
}

thread_local! {
    static CURRENT_WORKER: RefCell<Option<LocalWorker>> = const { RefCell::new(None) };
    // Set while this thread's driver turn dispatches events, so that `schedule` can tell a wake by this worker's own I/O state from a wake by a task or another thread.
    static DRIVING: Cell<bool> = const { Cell::new(false) };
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
    let remote = CURRENT_WORKER.with(|current| {
        let current = current.borrow();
        if let Some(worker) = current.as_ref() {
            // A worker of the same scheduler keeps the task when it is the preferred worker, or when the preferred worker is stuck and cannot run it. It also keeps a task woken by its own driver turn: the registration or ring operation that woke the task belongs to this worker, so after a steal, routing to the last poller would make every later event of that task a remote push, and often a wake, until it was stolen back.
            if std::ptr::eq(worker.scheduler.as_ptr(), Arc::as_ptr(shared))
                && (preferred == worker.identifier
                    || DRIVING.get()
                    || shared.workers[preferred].stuck().is_some())
            {
                preferred = worker.identifier;
                worker.ready().push(runnable);
                return None;
            }
        }
        Some(runnable)
    });
    let kept = remote.is_none();
    if let Some(runnable) = remote {
        // Otherwise skip a stuck preferred worker's inbox, which is searched only after every other worker runs out of local work.
        if shared.workers[preferred].stuck().is_some() {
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

/// After worker `identifier` pushed tasks into its own local queues: wake an idle worker, `preferred` first, as `wake_idle` does, to take them; or, for an affine worker, which keeps them while it reaches turn boundaries, to watch it, unless an idle worker already watches it (`spared`), or rescue is off, when no idle worker watches it or takes them. The fence pairs with a watcher's, before its look or its hand-off (`Watching::end`): either it sees these tasks, or this sees it gone.
fn wake_for_local(shared: &Shared, identifier: usize, preferred: usize) {
    let worker = &shared.workers[identifier];
    let affine = worker.affine.load(Ordering::Relaxed);
    if affine && !shared.rescue {
        // No watcher to pair a fence with. Its own flag is cleared, as a wake would have, so that a remote wake looks for a worker that is idle instead.
        worker.wake_if_sleeping();
        return;
    }
    std::sync::atomic::fence(Ordering::SeqCst);
    if affine && spared(worker) {
        return;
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

fn search(
    shared: &Shared,
    local: &LocalWorker,
    iteration: usize,
    stuck: Option<usize>,
) -> Steal<Runnable> {
    let incoming = &shared.workers[local.identifier].incoming;
    let mut retry = false;
    // Admit external wakes at each batch boundary, even while local tasks keep waking themselves.
    if !incoming.is_empty() {
        let _ = take_stolen(incoming.steal_batch(local.ready()), &mut retry);
    }
    if let Some(runnable) = local.ready().pop() {
        return Steal::Success(runnable);
    }
    // Every queued or currently polled runnable holds an existing outstanding token. A racing publication still follows the idle fence, recheck, and wake protocol.
    if shared.workers.len() == 1 || !shared.has_runnables() {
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
        // Both generations remain stealable while their owner flips their roles, unless the owner is affine and making progress.
        let affine = any_affine
            && worker.affine.load(Ordering::Relaxed)
            && worker.stuck().is_none()
            && stuck != Some(victim);
        for stealer in worker.stealers.iter().filter(|_| !affine) {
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

/// The shorter of two optional waits, where `None` is unbounded.
fn shorter(first: Option<Duration>, second: Option<Duration>) -> Option<Duration> {
    match (first, second) {
        (Some(first), Some(second)) => Some(first.min(second)),
        (first, second) => first.or(second),
    }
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

pub(crate) fn run(shared: Arc<Shared>, identifier: usize, queues: [Worker<Runnable>; 2]) {
    run_loop(shared, identifier, queues, None);
}

pub(crate) fn run_driven<D: base_scheduler_selector::SelectorDriver>(
    shared: Arc<Shared>,
    identifier: usize,
    queues: [Worker<Runnable>; 2],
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
    queues: [Worker<Runnable>; 2],
    driver: Option<&mut dyn base_scheduler_selector::SelectorWorker>,
) {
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
        )))
    });
    // Wakes borrow the context beside the loop, and nothing borrows it mutably until the loop ends.
    CURRENT_WORKER.with(|context| {
        let context = context.borrow();
        let local = context.as_ref().expect("worker context is installed");
        work(&shared, local, driver);
    });
    CURRENT_WORKER.with(|current| current.take());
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
    // Set by the idle path, so that leaving idle with work hands any watching on.
    let mut was_idle = false;
    // The affine workers this one watches while it parks.
    let mut watching = Watching::new(shared);
    loop {
        iteration = iteration.wrapping_add(1);
        worker.beat();
        crate::worker_timers::expire(shared, identifier, &mut expired, false);
        if shared.finished() {
            // Closure may have followed the open timer pass above. Notify local waiters before retiring this worker, even when no task futures remain.
            crate::worker_timers::expire(shared, identifier, &mut expired, false);
            if let Some(active) = driver.as_mut() {
                active.close();
                drive(&mut driver, None);
                continue;
            }
            break;
        }
        let runnable = match search(shared, local, iteration, None) {
            Steal::Empty => {
                was_idle = true;
                #[cfg(any(test, feature = "diagnostics"))]
                worker.heartbeat.idle.store(true, Ordering::Relaxed);
                worker.sleeping.store(true, Ordering::SeqCst);
                // Pair with the enqueuer's fence: either this search observes its queued work, or the enqueuer observes this worker's flag. No count of idle workers is kept besides: keeping one cost every idle transition two locked writes to a line all the workers share, to spare a wake the loads of each worker's flag.
                std::sync::atomic::fence(Ordering::SeqCst);
                let rescued = crate::monitor::assist(shared, identifier, &mut expired);
                // An affine worker holding tasks without reaching a turn boundary is watched, and stolen from once judged stuck.
                let (stuck, look) = watch(
                    shared,
                    identifier,
                    || crate::worker_timers::clock(shared),
                    &mut watching,
                );
                // Recheck after publishing the sleeping flag. An unpark token remains available if work arrives immediately before park().
                let runnable = finish_idle_search(
                    worker,
                    retry_after_rescue(rescued, search(shared, local, iteration, stuck)),
                    || !shared.finished(),
                    || {
                        needs_turn = false;
                        drive(
                            &mut driver,
                            shorter(crate::worker_timers::timeout(shared, identifier), look),
                        )
                    },
                );
                // Watched until here: the next look, or the hand-off, carries the watch on.
                watching.end();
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
        if std::mem::take(&mut was_idle) {
            hand_off(shared, identifier);
        }
        // Publish completions between ready batches. If the queue emptied, the idle path above already collected them with its actual wait timeout.
        if needs_turn {
            drive(&mut driver, Some(Duration::ZERO));
        }
        run_ready_batch(shared, local, runnable);
        needs_turn = true;
    }
}

#[inline(always)]
fn run_ready_batch(shared: &Shared, local: &LocalWorker, first: Runnable) {
    // Freeze the batch. Wakes during task polling go into the now-empty next queue.
    let identifier = local.identifier;
    if local.freeze() {
        wake_for_local(shared, identifier, usize::MAX);
    }
    // The batch stays this queue until it is empty, so the flag is read once, not after every opaque task poll.
    let batch = local.current();
    let mut runnable = Some(first);
    while let Some(task) = runnable {
        task.metadata().worker.store(identifier, Ordering::Relaxed);
        let scoped = task.metadata().scoped.clone();
        // Contain task-machinery panics as well as the guarded future's panics.
        crate::panic::contain(|| {
            task.run();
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
        runnable = batch.pop();
    }
}

#[cfg(test)]
mod tests;
