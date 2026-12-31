// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// Stall detection and rescue, described in `design/stall-rescue.md`. A stall strands a timer only if the timer becomes due while its worker stays inside one poll or batch, so the monitor sleeps until the earliest published deadline plus `STALL`. A deadline still published that long after it fell due, on a worker that is not sleeping, means the worker is stuck: the monitor and idle workers then fire its expired timers from their own threads. Rescue moves wakeups, not timer ownership: keys stay in their original queue. The monitor also watches affine workers while any is awake, since one may hold tasks in its local queues, which no other worker takes from it until the monitor marks it stuck (`design/selector-affinity.md`): it looks at them every `LOOK`, and a pass whose look marks no worker skips the timer pass unless that is due or the monitor was woken for timers. With no pending deadlines, once two looks in a row have found every affine worker asleep without tasks, the monitor does not wake at all.

use crate::{
    task_service::Shared,
    worker::Stuck,
    worker_timers::{self, NO_DEADLINE},
};
use base_scheduler_selector::MonitorWait;
use std::{
    io,
    sync::{
        Arc, OnceLock, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    task::Waker,
    thread,
    time::Duration,
};

/// How long a timer may stay due and uncollected on a worker that is not sleeping before that worker is stuck. Rescue follows the deadline by about this much.
pub(crate) const STALL: u64 = Duration::from_millis(1).as_nanos() as u64;
/// The monitor's shortest interval between timer passes, which bounds its wake rate while deadlines keep falling due on busy workers. It also samples a stuck worker this often, and a deadline less than this much earlier than its plan does not wake it, so rescue can be this much later.
const PERIOD: u64 = Duration::from_millis(1).as_nanos() as u64;
/// How often the monitor looks at affine workers while any is awake or holds tasks in its local queues (`design/selector-affinity.md`): half the stall threshold, so that one that turns and then stalls holding tasks is first seen at its new heartbeat within this of the later of the turn and its first task queued since, and marked stuck within `STALL` more.
pub(crate) const LOOK: u64 = STALL / 2;

// Keep the monitor's planned deadline, which every lowering registration reads, off cache lines that workers write often: workers write this one only as they wake the monitor (`unpark`, `watch`).
#[repr(align(128))]
pub(crate) struct Monitor {
    // Brings the monitor's next pass sooner, from its host (`MonitorHost`), or from its own thread by default.
    waker: OnceLock<Waker>,
    // The earliest future deadline that the monitor's current sleep covers, in clock nanoseconds. Publishing an earlier deadline wakes it. Zero when rescue is disabled, so nothing does.
    next: AtomicU64,
    // Set while the monitor watches affine workers, when it looks again within `LOOK`: an affine worker that keeps its first task since it last entered its idle path while it is clear sets it and wakes the monitor (`watch`). Read on each such task, and written only as watching starts and stops, as `next` beside it is only as it changes, and `timers_woken` only as a worker wakes the monitor.
    watching: AtomicBool,
    // Set before a wake for anything but a look (`unpark`), so that the pass it brings runs the timer pass, which a pass for a look alone skips.
    timers_woken: AtomicBool,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(crate) counters: Counters,
}

impl Monitor {
    pub(crate) fn new(rescue: bool) -> Self {
        Self {
            waker: OnceLock::new(),
            next: AtomicU64::new(if rescue { NO_DEADLINE } else { 0 }),
            watching: AtomicBool::new(false),
            timers_woken: AtomicBool::new(false),
            #[cfg(any(test, feature = "diagnostics"))]
            counters: Counters::default(),
        }
    }

    /// Whether publishing `deadline` must wake the monitor. Called under the worker's queue lock; the caller unparks after unlocking. The monitor stores its plan before rechecking each queue under its lock, so either it observes this deadline or this load observes its plan.
    pub(crate) fn needs_wake(&self, deadline: u64) -> bool {
        deadline.saturating_add(PERIOD) < self.next.load(Ordering::Relaxed)
    }

    /// Record the waker through which the monitor's host brings its next pass sooner.
    pub(crate) fn register(&self, waker: Waker) {
        let _ = self.waker.set(waker);
    }

    #[cfg(all(test, not(loom)))]
    pub(crate) fn registered(&self) -> bool {
        self.waker.get().is_some()
    }

    /// For an affine worker that has pushed its first task into its local queues since it slept, and then issued a SeqCst fence: have the monitor watch it, waking the monitor unless it watches already. The fence pairs with the monitor's when it stops watching (`State::look`): either its look then sees the task, or this sees it stopped. Of the workers that see it stopped, one wakes it.
    pub(crate) fn watch(&self) {
        if !self.watching.load(Ordering::Relaxed) && !self.watching.swap(true, Ordering::Relaxed) {
            self.wake();
        }
    }

    #[cfg(all(test, not(loom)))]
    pub(crate) fn forget_wake_for_timers(&self) {
        self.timers_woken.store(false, Ordering::Relaxed);
    }

    #[cfg(all(test, not(loom)))]
    pub(crate) fn forget_watching(&self) {
        self.watching.store(false, Ordering::Relaxed);
    }

    #[cfg(all(test, not(loom)))]
    pub(crate) fn is_watching(&self) -> bool {
        self.watching.load(Ordering::Relaxed)
    }

    /// Interrupt the monitor's current sleep, for a pass that runs its timer pass too.
    pub(crate) fn unpark(&self) {
        self.timers_woken.store(true, Ordering::Relaxed);
        self.wake();
    }

    // Interrupt the monitor's current sleep, for a pass that only looks, unless it finds the timer pass due.
    fn wake(&self) {
        if let Some(waker) = self.waker.get() {
            waker.wake_by_ref();
        }
    }
}

/// Rescue counts, classified by the kind of stall that the monitor observed.
#[cfg(any(test, feature = "diagnostics"))]
#[derive(Default)]
pub(crate) struct Counters {
    pub(crate) stuck_polls: std::sync::atomic::AtomicUsize,
    pub(crate) long_batches: std::sync::atomic::AtomicUsize,
    pub(crate) leaving_idle: std::sync::atomic::AtomicUsize,
    pub(crate) timers: std::sync::atomic::AtomicUsize,
}

#[cfg(any(test, feature = "diagnostics"))]
impl Counters {
    // `rescue` holds unclassified rescues and `classify` is never given `Unclassified`, so that arm is unreachable; it shares the stuck-poll counter only to keep the match exhaustive.
    fn class(&self, kind: Stuck) -> &std::sync::atomic::AtomicUsize {
        match kind {
            Stuck::Poll | Stuck::Unclassified => &self.stuck_polls,
            Stuck::Batch => &self.long_batches,
            Stuck::LeavingIdle => &self.leaving_idle,
        }
    }
}

// Give a marked worker its class, and count the rescues made while it was unclassified under that class.
#[cfg(any(test, feature = "diagnostics"))]
fn classify(shared: &Shared, victim: usize, kind: Stuck) {
    let worker = &shared.workers[victim];
    worker.set_stuck(Some(kind));
    let rescues = worker.unclassified_rescues.swap(0, Ordering::Relaxed);
    shared
        .monitor
        .counters
        .class(kind)
        .fetch_add(rescues, Ordering::Relaxed);
}

/// Fire a stuck worker's expired timers from another thread, and return the number of wakers invoked.
fn rescue(shared: &Arc<Shared>, victim: usize, _kind: Stuck, expired: &mut Vec<Waker>) -> usize {
    let fired = worker_timers::expire(shared, victim, expired, true);
    #[cfg(any(test, feature = "diagnostics"))]
    if fired > 0 {
        let counters = &shared.monitor.counters;
        if _kind == Stuck::Unclassified {
            &shared.workers[victim].unclassified_rescues
        } else {
            counters.class(_kind)
        }
        .fetch_add(1, Ordering::Relaxed);
        counters.timers.fetch_add(fired, Ordering::Relaxed);
    }
    fired
}

/// The pre-park check: after advertising sleep, an idle worker rescues each victim that the monitor has marked stuck. It costs one load per victim when none is stuck. Returns whether any waker was invoked.
pub(crate) fn assist(shared: &Arc<Shared>, identifier: usize, expired: &mut Vec<Waker>) -> bool {
    if !shared.rescue {
        return false;
    }
    let mut fired = 0;
    for (victim, worker) in shared.workers.iter().enumerate() {
        if victim == identifier {
            continue;
        }
        if let Some(kind) = worker.stuck() {
            fired += rescue(shared, victim, kind, expired);
        }
    }
    fired > 0
}

// A worker marked stuck, with its heartbeat when it was marked, so that its next turn boundary clears the mark.
#[derive(Clone, Copy)]
struct Marked {
    turns: usize,
}

struct Observation {
    // The published deadline as this pass read it, for the locked recheck.
    deadline: u64,
    marked: Option<Marked>,
    // For an affine worker, the heartbeat at which a look first saw it holding queued tasks, and when (`NOT_SEEN` for never).
    held_turns: usize,
    held_since: u64,
    // When the worker was marked, and its completed polls then: a period later, a long batch has completed more, and a stuck poll has not.
    #[cfg(any(test, feature = "diagnostics"))]
    marked_at: u64,
    #[cfg(any(test, feature = "diagnostics"))]
    polls: usize,
}

impl Default for Observation {
    fn default() -> Self {
        Self {
            deadline: 0,
            marked: None,
            held_turns: 0,
            held_since: NOT_SEEN,
            #[cfg(any(test, feature = "diagnostics"))]
            marked_at: 0,
            #[cfg(any(test, feature = "diagnostics"))]
            polls: 0,
        }
    }
}

/// `Observation::held_since` before a look has seen the worker hold queued tasks.
const NOT_SEEN: u64 = u64::MAX;

pub(crate) struct State {
    observations: Vec<Observation>,
    expired: Vec<Waker>,
    // The last look, while watching, found no affine worker awake: the next stops watching unless it finds one.
    quiet: bool,
    // When the timer pass is next due, which a pass for a look alone, sooner, skips.
    timers_at: u64,
}

impl State {
    pub(crate) fn new(shared: &Shared) -> Self {
        Self {
            observations: shared
                .workers
                .iter()
                .map(|_| Observation::default())
                .collect(),
            expired: worker_timers::buffer(),
            quiet: false,
            timers_at: 0,
        }
    }

    /// Mark and rescue stuck workers, and return when the monitor should next run, or `NO_DEADLINE` to sleep until woken.
    pub(crate) fn pass(&mut self, shared: &Arc<Shared>, now: u64) -> u64 {
        // Looking first lets a worker it marks have its due timers fired in the same pass, without a grace period.
        let (look, marked) = self.look(shared, now);
        // Taken whether or not the pass runs the timer pass for another reason, so that a wake for timers brings one timer pass, not a second at the next look; loaded first, so that a pass with no such wake writes no line that workers read.
        let woken = shared.monitor.timers_woken.load(Ordering::Relaxed)
            && shared.monitor.timers_woken.swap(false, Ordering::Relaxed);
        // The timer pass runs when it is due, when woken for timers, and when the look marked a worker; a pass for a look alone skips it, and its loads and lock attempts of every worker's timers.
        if woken || marked || now >= self.timers_at {
            let (wake, covered) = self.timer_pass(shared, now);
            // Stored only on change, so that a pass that changes nothing writes no line that pushers and registrations read.
            if shared.monitor.next.load(Ordering::Relaxed) != covered {
                shared.monitor.next.store(covered, Ordering::Relaxed);
            }
            let wake = self.confirm(now, wake, shared);
            // `PERIOD` bounds the passes for timers.
            self.timers_at = if wake == NO_DEADLINE {
                NO_DEADLINE
            } else {
                wake.max(now + PERIOD)
            };
        }
        // Watching affine workers looks every `LOOK`.
        self.timers_at.min(look)
    }

    // Look at the affine workers (`design/selector-affinity.md`), and return when to look again, or `NO_DEADLINE` once none is awake or holds tasks, and whether it marked one.
    //
    // One awake that has held tasks in its local queues for `STALL` at one heartbeat, as the looks have seen it, is marked stuck, which opens its queues to every idle worker, and an idle worker is woken to take them, at each look while it holds any. A mark ends with the worker's next turn or sleep, at the next look. While any is awake or holds tasks, the monitor watches, looking again within `LOOK`. The tasks a worker keeps do not wake the monitor then, only the first since it slept, if the monitor is not watching (`wake_for_local`): so it stops watching only after two looks, at successive passes, find every affine worker asleep without tasks, storing its flag clear, then a fence, then the look, so that either the look sees a task pushed meanwhile, or its pusher sees the flag clear and wakes the monitor.
    pub(crate) fn look(&mut self, shared: &Arc<Shared>, now: u64) -> (u64, bool) {
        let watching = &shared.monitor.watching;
        // A scheduler without affine workers skips this after one load, and so does one under exclusive placement, where no mark opens a worker's queues; its timer pass still marks a worker whose timers stall, and rescues them.
        if shared.exclusive || !shared.affine.load(Ordering::Relaxed) {
            return (NO_DEADLINE, false);
        }
        let mut newly = false;
        let mut awake = false;
        let stopping = std::mem::take(&mut self.quiet);
        if stopping {
            watching.store(false, Ordering::Relaxed);
            std::sync::atomic::fence(Ordering::SeqCst);
        }
        let mut wake = NO_DEADLINE;
        for (identifier, worker) in shared.workers.iter().enumerate() {
            if !worker.affine.load(Ordering::Relaxed) {
                continue;
            }
            let observation = &mut self.observations[identifier];
            let turns = worker.heartbeat.turns.load(Ordering::Relaxed);
            let sleeping = worker.is_sleeping();
            // Tasks queued count as awake, whatever its flag says, a caution: the fence its first push since it slept issues (`wake_for_local`) follows its flag's clearing, by it or by a wake it has read, which a look that stops would see already.
            let queued = crate::worker::queued(worker);
            awake |= !sleeping || queued;
            // A mark this look or an earlier one set ends with the worker's turn or sleep, as the timer pass's do.
            if observation
                .marked
                .is_some_and(|marked| sleeping || marked.turns != turns)
            {
                #[cfg(any(test, feature = "diagnostics"))]
                classify(
                    shared,
                    identifier,
                    match worker.stuck() {
                        Some(Stuck::Unclassified) | None => Stuck::Batch,
                        Some(kind) => kind,
                    },
                );
                observation.marked = None;
                worker.set_stuck(None);
            }
            if sleeping || !queued {
                continue;
            }
            if observation.held_since == NOT_SEEN || observation.held_turns != turns {
                observation.held_turns = turns;
                observation.held_since = now;
            }
            let due = observation.held_since.saturating_add(STALL);
            // A mark at an earlier heartbeat has ended above.
            let marked = observation
                .marked
                .is_some_and(|marked| marked.turns == turns);
            if marked || now >= due {
                // Marked, by this look or before, its queues are open: wake an idle worker to take them, at each look while it holds any.
                if !marked {
                    mark(shared, identifier, observation, turns, now);
                    newly = true;
                }
                shared.wake_idle(usize::MAX);
                wake = wake.min(now + LOOK);
            } else {
                wake = wake.min(due.min(now + LOOK));
            }
        }
        // Any affine worker awake may hold tasks before the next look, without telling the monitor: watch while any is.
        if awake {
            wake = wake.min(now + LOOK);
        }
        if wake != NO_DEADLINE {
            if !watching.load(Ordering::Relaxed) {
                watching.store(true, Ordering::Relaxed);
            }
            return (wake, newly);
        }
        // Found none awake: while watching, look once more before stopping.
        if !stopping && watching.load(Ordering::Relaxed) {
            self.quiet = true;
            return (now + LOOK, newly);
        }
        (NO_DEADLINE, newly)
    }

    // Returns when to run next, and the earliest deadline still to be checked.
    //
    // A worker collects its due timers at every turn boundary and refreshes its published deadline, and an idle worker wakes for its own deadline. So a deadline that has been due for `STALL` on a worker that is not sleeping means that worker has not reached a turn boundary since: it is stuck. This needs one monitor wake per such deadline, and none while no deadline is pending.
    fn timer_pass(&mut self, shared: &Arc<Shared>, now: u64) -> (u64, u64) {
        let mut wake = NO_DEADLINE;
        let mut covered = NO_DEADLINE;
        for (identifier, worker) in shared.workers.iter().enumerate() {
            let observation = &mut self.observations[identifier];
            let deadline = worker.timers.deadline.load(Ordering::Relaxed);
            observation.deadline = deadline;
            let turns = worker.heartbeat.turns.load(Ordering::Relaxed);
            #[cfg(any(test, feature = "diagnostics"))]
            let polls = worker.heartbeat.polls.load(Ordering::Relaxed);
            let sleeping = worker.is_sleeping();
            // A turn boundary, or sleep, ends a stall.
            if observation
                .marked
                .is_some_and(|marked| sleeping || marked.turns != turns)
            {
                // A worker that reached a turn boundary before it was classified was making progress.
                #[cfg(any(test, feature = "diagnostics"))]
                classify(
                    shared,
                    identifier,
                    match worker.stuck() {
                        Some(Stuck::Unclassified) | None => Stuck::Batch,
                        Some(kind) => kind,
                    },
                );
                observation.marked = None;
                worker.set_stuck(None);
            }
            // At least a period after marking, completed polls tell a long batch from a stuck poll. An earlier pass, after an unpark, leaves the worker unclassified, so that it cannot count a stuck poll.
            #[cfg(any(test, feature = "diagnostics"))]
            if observation.marked.is_some()
                && worker.stuck() == Some(Stuck::Unclassified)
                && now >= observation.marked_at + PERIOD
            {
                let kind = if polls == observation.polls {
                    Stuck::Poll
                } else {
                    Stuck::Batch
                };
                classify(shared, identifier, kind);
            }
            // A worker already known to be stuck needs no grace period.
            let grace = if observation.marked.is_some() {
                0
            } else {
                STALL
            };
            let check = deadline.saturating_add(grace);
            if check > now || sleeping {
                if check > now {
                    covered = covered.min(deadline);
                    wake = wake.min(check);
                } else {
                    // A sleeping worker with an overdue deadline is about to collect it, but it may leave idle straight into a batch that stalls, and its unchanged deadline would never wake the monitor again. Look again until it is collected.
                    wake = wake.min(now + PERIOD);
                }
                if observation.marked.is_some() {
                    // Keep sampling a stuck worker until it recovers. This costs nothing while no worker is stuck.
                    wake = wake.min(now + PERIOD);
                }
                continue;
            }
            let kind = mark(shared, identifier, observation, turns, now);
            rescue(shared, identifier, kind, &mut self.expired);
            wake = wake.min(now + PERIOD);
        }
        (wake, covered)
    }

    // A deadline changed after the pass read it, but before the plan was stored, may not have woken the monitor: a lower one would have been compared with the old plan, and a raised one replaces a deadline the plan no longer covers. Rereading each queue closes that window: the monitor runs again by the new deadline. A queue whose lock is busy is read again a period later rather than waited for.
    fn confirm(&self, now: u64, wake: u64, shared: &Shared) -> u64 {
        let mut wake = wake;
        for (identifier, worker) in shared.workers.iter().enumerate() {
            match worker_timers::try_published(worker) {
                Some(published) if published == self.observations[identifier].deadline => {}
                Some(published) => wake = wake.min(published),
                None => wake = wake.min(now + PERIOD),
            }
        }
        wake
    }
}

// Mark worker `identifier` stuck at heartbeat `turns`, observed at `now`, keeping the class of a mark already set, and return the class. Its next turn boundary, or sleep, ends the mark.
fn mark(
    shared: &Shared,
    identifier: usize,
    observation: &mut Observation,
    turns: usize,
    _now: u64,
) -> Stuck {
    let worker = &shared.workers[identifier];
    // A newly marked worker in idle code is leaving idle: woken and not yet running, or finishing its pre-park checks. Any other is classified at the next pass.
    #[cfg(any(test, feature = "diagnostics"))]
    let kind = match worker.stuck() {
        Some(kind) => kind,
        None if worker.heartbeat.idle.load(Ordering::Relaxed) => Stuck::LeavingIdle,
        None => {
            observation.marked_at = _now;
            observation.polls = worker.heartbeat.polls.load(Ordering::Relaxed);
            Stuck::Unclassified
        }
    };
    #[cfg(not(any(test, feature = "diagnostics")))]
    let kind = Stuck::Poll;
    observation.marked = Some(Marked { turns });
    worker.set_stuck(Some(kind));
    kind
}

// The monitor's sleep before `wake`, or `None` to sleep until woken.
fn sleep_for(now: u64, wake: u64) -> Option<Duration> {
    (wake != NO_DEADLINE).then(|| Duration::from_nanos(wake.saturating_sub(now)))
}

// Holds the monitor after its first check until a test has run past it, at two rendezvous on the barrier. Set on the thread that creates a scheduler, which carries it to that scheduler's monitor.
#[cfg(test)]
thread_local! {
    pub(crate) static START_GATE: std::cell::Cell<Option<Arc<std::sync::Barrier>>> = const { std::cell::Cell::new(None) };
}

/// The monitor's passes, for its host to run one at a time. It holds only a weak reference between passes, and finishes once closure has finished or the scheduler is gone.
pub(crate) struct Passes {
    shared: Weak<Shared>,
    state: Option<State>,
    // The creating test's gate (`START_GATE`), held for the first pass.
    #[cfg(test)]
    pub(crate) gate: Option<Arc<std::sync::Barrier>>,
}

impl Passes {
    pub(crate) fn new(shared: Weak<Shared>) -> Self {
        Self {
            shared,
            state: None,
            #[cfg(test)]
            gate: None,
        }
    }

    pub(crate) fn run(&mut self) -> MonitorWait {
        let Some(shared) = self.shared.upgrade().filter(|shared| !shared.finished()) else {
            return MonitorWait::Finished;
        };
        // A pass schedules the tasks it rescues as a thread outside the executor does; on one of its workers, exclusive placement would keep them there.
        debug_assert!(
            crate::worker::current(&shared).is_none(),
            "a monitor pass must not run on its scheduler's workers (`MonitorHost::start`)"
        );
        #[cfg(test)]
        if let Some(gate) = self.gate.take() {
            gate.wait();
            gate.wait();
        }
        let now = worker_timers::clock(&shared);
        let wake = self
            .state
            .get_or_insert_with(|| State::new(&shared))
            .pass(&shared, now);
        drop(shared);
        match sleep_for(now, wake) {
            Some(duration) => MonitorWait::After(duration),
            None => MonitorWait::UntilWoken,
        }
    }
}

/// The monitor's default host: a thread of its own, which the platform moves to whichever processor is free.
pub(crate) fn start_thread(
    mut pass: impl FnMut() -> MonitorWait + Send + 'static,
) -> io::Result<Waker> {
    let thread = crate::thread::start("base-native-monitor", move || {
        loop {
            match pass() {
                MonitorWait::After(duration) => thread::park_timeout(duration),
                MonitorWait::UntilWoken => thread::park(),
                MonitorWait::Finished => return,
            }
        }
    })?;
    Ok(crate::thread::waker(thread))
}

#[cfg(all(test, not(loom)))]
mod scenarios;
#[cfg(all(test, not(loom)))]
mod tests;
