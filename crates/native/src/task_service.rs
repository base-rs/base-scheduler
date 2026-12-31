// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{
    NativeScopedTask, NativeTask, TaskPlacement,
    native_task::TaskFuture,
    thread,
    worker::{self, WorkerState},
};
use base_scheduler::{ScopeToken, SpawnError};
use crossbeam_deque::Worker;
use event_listener::Event;
use std::{
    future::Future,
    io,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicUsize, Ordering},
    },
};

pub(crate) struct TaskState {
    pub(crate) worker: AtomicUsize,
    /// For a scoped task, what can still reach its future.
    pub(crate) scoped: Option<Arc<ScopedHolders>>,
}

/// What can still poll or drop a scoped task's future: its `Task` handle, and
/// each of its queued or running runnables. When the last ends, async-task can
/// no longer reach the future, so the scope's token is released.
///
/// Dropping the handle of a task whose future is idle schedules a runnable to
/// destroy the future before the handle's own release, and a closed or
/// completed task never schedules again, so the count cannot rise from zero.
pub(crate) struct ScopedHolders {
    count: AtomicUsize,
    token: Mutex<Option<ScopeToken>>,
}
impl ScopedHolders {
    fn new(token: ScopeToken) -> Arc<Self> {
        // The task's handle is the first holder.
        Arc::new(Self {
            count: AtomicUsize::new(1),
            token: Mutex::new(Some(token)),
        })
    }
    pub(crate) fn acquire(&self) {
        self.count.fetch_add(1, Ordering::AcqRel);
    }
    pub(crate) fn release(&self) {
        if self.count.fetch_sub(1, Ordering::AcqRel) == 1 {
            let token = self.token.lock().unwrap().take();
            drop(token);
        }
    }
}
pub(crate) type Runnable = async_task::Runnable<TaskState>;

// Arming shares the runnable counter's modification order, so a waiter either sees quiescence or the last runnable sees this bit and notifies it. Keep the bit armed thereafter; drains are cold, and this avoids deregistration races between concurrent or abandoned waiters.
const NOTIFY_IDLE: usize = 1 << (usize::BITS - 1);

// Pads a value to its own 128-byte block: one cache line on Apple and other 128-byte-line cores, and an adjacent-line prefetch pair on x86-64.
#[repr(align(128))]
pub(crate) struct CachePadded<T>(pub(crate) T);
impl<T> std::ops::Deref for CachePadded<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

pub(crate) struct Shared {
    // Serialize registration with closure and distribute new tasks using a round-robin worker cursor. Task ownership itself needs only a count.
    admission: Mutex<usize>,
    pub(crate) timer_next: AtomicUsize,
    // Whether stalled workers' timers are rescued; `NativeExecutorOptions::stall_rescue`.
    pub(crate) rescue: bool,
    // Whether every task stays on its worker; `TaskPlacement::Exclusive`. Fixed before the workers start.
    pub(crate) exclusive: bool,
    // What workers' checks within a batch read (`counter`), and the measurement of its rate, which checks write only until it is stable.
    pub(crate) source: crate::counter::Source,
    #[cfg(all(target_arch = "x86_64", target_os = "linux", not(miri)))]
    pub(crate) calibration: crate::counter::Calibration,
    // Whether any worker's selector worker is affine, so that the stall monitor needs to watch (`design/selector-affinity.md`) and the steal search to check; set as workers enter their drivers.
    pub(crate) affine: std::sync::atomic::AtomicBool,
    pub(crate) monitor: crate::monitor::Monitor,
    #[cfg(test)]
    pub(crate) paused: Mutex<Option<std::time::Instant>>,
    workers_remaining: AtomicUsize,
    pub(crate) workers: Vec<WorkerState>,
    closed: crate::sync::AtomicBool,
    // Task-future ownership can retire before its final runnable returns. Shutdown waits for both.
    remaining: crate::sync::AtomicUsize,
    // Written on every task schedule, by whichever thread wakes the task, and on every runnable retirement, which then reads `closed`. Unpadded, it usually shared a cache line with `closed`, depending on where the allocation started, so that traffic made each retirement's read miss. Padding keeps it off their lines; the remaining fields still share lines with the less frequent spawn and park writes.
    outstanding: CachePadded<crate::sync::AtomicUsize>,
    changed: Event,
}
pub(crate) struct TaskService {
    pub(crate) shared: Arc<Shared>,
}

// Retire after normal worker-local timer delivery and driver destruction; also balance partial startup and unwinding.
struct WorkerRegistration(Arc<Shared>);
impl WorkerRegistration {
    fn new(shared: &Arc<Shared>) -> Self {
        shared.workers_remaining.fetch_add(1, Ordering::AcqRel);
        Self(Arc::clone(shared))
    }
}
impl Drop for WorkerRegistration {
    fn drop(&mut self) {
        // LOOM: a model that deadlocks unwinds its threads with no thread of loom's running, where any of its operations panics again and aborts the test binary.
        #[cfg(all(test, loom))]
        if std::thread::panicking() {
            return;
        }
        self.0.retire_worker();
    }
}

// The stall monitor also counts as a worker, so that shutdown waits for its last rescue. It holds only a weak reference.
struct MonitorRegistration(Weak<Shared>);
impl MonitorRegistration {
    fn new(shared: &Arc<Shared>) -> Self {
        shared.workers_remaining.fetch_add(1, Ordering::AcqRel);
        Self(Arc::downgrade(shared))
    }
}
impl Drop for MonitorRegistration {
    fn drop(&mut self) {
        if let Some(shared) = self.0.upgrade() {
            shared.retire_worker();
        }
    }
}

pub(crate) struct TaskRegistration {
    shared: Arc<Shared>,
}
impl Drop for TaskRegistration {
    fn drop(&mut self) {
        self.shared.remaining.fetch_sub(1, Ordering::AcqRel);
        self.shared.changed.notify(usize::MAX);
        if self.shared.closed.load(Ordering::Acquire) {
            self.shared.wake_all();
        }
    }
}

impl Shared {
    pub(crate) fn new(
        queues: &[crate::worker::Queues],
        timer_capacity: usize,
        rescue: bool,
    ) -> Self {
        let epoch = std::time::Instant::now();
        Self {
            admission: Mutex::new(0),
            timer_next: AtomicUsize::new(0),
            rescue,
            exclusive: false,
            source: crate::counter::Source::detect(),
            #[cfg(all(target_arch = "x86_64", target_os = "linux", not(miri)))]
            calibration: Default::default(),
            affine: std::sync::atomic::AtomicBool::new(false),
            monitor: crate::monitor::Monitor::new(rescue),
            #[cfg(test)]
            paused: Mutex::new(None),
            workers_remaining: AtomicUsize::new(0),
            workers: queues
                .iter()
                .map(|queues| {
                    WorkerState::new(
                        queues.each_ref().map(Worker::stealer),
                        timer_capacity,
                        epoch,
                    )
                })
                .collect(),
            closed: crate::sync::AtomicBool::new(false),
            remaining: crate::sync::AtomicUsize::new(0),
            outstanding: CachePadded(crate::sync::AtomicUsize::new(0)),
            changed: Event::new(),
        }
    }

    fn retire_worker(&self) {
        self.workers_remaining.fetch_sub(1, Ordering::AcqRel);
        self.changed.notify(usize::MAX);
    }

    #[inline]
    pub(crate) fn has_runnables(&self) -> bool {
        self.outstanding.load(Ordering::Acquire) & !NOTIFY_IDLE != 0
    }

    #[inline]
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn finished(&self) -> bool {
        self.closed.load(Ordering::Acquire)
            && self.remaining.load(Ordering::Acquire) == 0
            && !self.has_runnables()
    }
    /// `wake_all` after a `SeqCst` fence, for a thread that has just closed the scheduler or a worker that is leaving because it found it finished: the fence pairs with the one each worker issues after storing its sleeping flag, so either that worker's recheck observes what this thread wrote before it, or this thread's swap observes the flag and unparks it (`design/worker-progress.md`, shutdown).
    #[cold]
    #[inline(never)]
    pub(crate) fn wake_all_fenced(&self) {
        crate::sync::fence(Ordering::SeqCst);
        self.wake_all();
    }
    // Private, so that a worker leaving its loop cannot wake the others without the fence (`wake_all_fenced`).
    fn wake_all(&self) {
        for worker in &self.workers {
            worker.wake();
        }
        self.monitor.unpark();
    }
    /// This state, with tasks placed as `placement` says, before it is shared with any worker.
    pub(crate) fn placed(mut self, placement: TaskPlacement) -> Self {
        self.exclusive = placement == TaskPlacement::Exclusive;
        self
    }
    pub(crate) fn wake_idle(&self, preferred: usize) {
        crate::sync::fence(Ordering::SeqCst);
        self.wake_sleeping(preferred);
    }
    /// `wake_idle` for a caller that has issued its fence: each worker's flag, as `wake_if_sleeping` needs it after the fence, the preferred one's first, then the others' from the one after it, so that wakers that miss it do not all wake, and write the flag of, the same worker.
    ///
    /// Under exclusive placement, only the preferred worker's, since no other would take its tasks, and none for a `preferred` that names no worker, as a batch that wakes an idle worker to share it does (`run_ready_batch`).
    pub(crate) fn wake_sleeping(&self, preferred: usize) {
        if self.exclusive {
            if let Some(worker) = self.workers.get(preferred) {
                worker.wake_if_sleeping();
            }
            return;
        }
        let count = self.workers.len();
        let start = preferred.min(count);
        let _ = (start..start + count)
            .map(|index| &self.workers[index % count])
            .find(|worker| worker.wake_if_sleeping());
    }
    pub(crate) fn retire_runnable(&self) {
        if self.outstanding.fetch_sub(1, Ordering::AcqRel) == (NOTIFY_IDLE | 1) {
            // Draining waits for quiescence; intermediate retirements cannot satisfy that condition.
            self.changed.notify(usize::MAX);
        }
        if self.finished() {
            self.wake_all();
        }
    }
}
#[cfg(all(test, loom))]
impl Shared {
    /// Count a runnable as `schedule` does, for the shutdown protocol's models in `worker/loom.rs`, which retire it without a task.
    pub(crate) fn count_runnable(&self) {
        self.outstanding.fetch_add(1, Ordering::AcqRel);
    }
}
impl TaskService {
    pub(crate) fn new(
        worker_count: usize,
        timer_capacity: usize,
        rescue: bool,
        placement: TaskPlacement,
    ) -> io::Result<Self> {
        let queues: Vec<_> = (0..worker_count)
            .map(|_| std::array::from_fn(|_| Worker::new_fifo()))
            .collect();
        let service = Self {
            shared: Arc::new(Shared::new(&queues, timer_capacity, rescue).placed(placement)),
        };
        for (identifier, queue) in queues.into_iter().enumerate() {
            let shared = Arc::clone(&service.shared);
            let registration = WorkerRegistration::new(&shared);
            thread::start("base-native-task", move || {
                let _registration = registration;
                worker::run(shared, identifier, queue)
            })?;
        }
        service.start_monitor(None)?;
        Ok(service)
    }
    pub(crate) fn with_drivers<D: base_scheduler_selector::SelectorDriver>(
        drivers: Vec<D>,
        timer_capacity: usize,
        rescue: bool,
        placement: TaskPlacement,
    ) -> io::Result<Self> {
        let queues: Vec<_> = (0..drivers.len())
            .map(|_| std::array::from_fn(|_| Worker::new_fifo()))
            .collect();
        let service = Self {
            shared: Arc::new(Shared::new(&queues, timer_capacity, rescue).placed(placement)),
        };
        // Without rescue there is no monitor to host.
        let host = drivers
            .first()
            .filter(|_| rescue)
            .and_then(base_scheduler_selector::SelectorDriver::monitor_host);
        for (identifier, (queue, driver)) in queues.into_iter().zip(drivers).enumerate() {
            let shared = Arc::clone(&service.shared);
            let registration = WorkerRegistration::new(&shared);
            thread::start("base-native-task", move || {
                let _registration = registration;
                worker::run_driven(shared, identifier, queue, driver)
            })?;
        }
        service.start_monitor(host)?;
        Ok(service)
    }
    fn start_monitor(
        &self,
        host: Option<Box<dyn base_scheduler_selector::MonitorHost>>,
    ) -> io::Result<()> {
        // A test's gate applies only to the next scheduler built on its thread.
        #[cfg(test)]
        let gate = crate::monitor::START_GATE.take();
        if !self.shared.rescue {
            return Ok(());
        }
        let registration = MonitorRegistration::new(&self.shared);
        let mut passes = crate::monitor::Passes::new(Arc::downgrade(&self.shared));
        #[cfg(test)]
        {
            passes.gate = gate;
        }
        // The registration lives as long as the passes do: until the last returns `Finished`, or the host fails to start.
        let pass = move || {
            let _registration = &registration;
            passes.run()
        };
        let monitor = match host {
            Some(host) => host.start(Box::new(pass)),
            None => crate::monitor::start_thread(pass),
        }?;
        // Register the monitor's waker before the scheduler is returned, since nothing can close it or register a timer before then. If the monitor registered itself, it could be scheduled after closure and its final wake, which would find no waker; it would then park with nothing left to wake it, and shutdown would wait for it forever.
        self.shared.monitor.register(monitor);
        Ok(())
    }
    pub(crate) fn spawn<F>(&self, future: F) -> Result<NativeTask<F::Output>, SpawnError>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.admit(future, None)
    }
    /// Spawn a task preferring worker `target`, as `NativeScheduler::spawn_on_worker` describes, leaving `spawn`'s turn where it was.
    pub(crate) fn spawn_on_worker<F>(
        &self,
        target: usize,
        future: F,
    ) -> Result<NativeTask<F::Output>, SpawnError>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let count = self.shared.workers.len();
        assert!(
            target < count,
            "worker {target} is not below the worker count, {count}"
        );
        self.admit(future, Some(target))
    }
    // Register a task preferring `target`, or the next worker in turn, and schedule it there as its first wake.
    fn admit<F>(
        &self,
        future: F,
        target: Option<usize>,
    ) -> Result<NativeTask<F::Output>, SpawnError>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let mut admission = self.shared.admission.lock().unwrap();
        if self.shared.closed.load(Ordering::Acquire) {
            drop(admission);
            return Err(SpawnError::SchedulerClosed);
        }
        // Choose placement before the first poll can attach persistent I/O state. Later wakes follow the task's last polling worker, except that a worker's driver turn keeps the tasks it wakes, and, under work stealing, idle workers can still take it.
        let worker = target.unwrap_or_else(|| {
            let worker = *admission;
            *admission = (worker + 1) % self.shared.workers.len();
            worker
        });
        // Publish ownership while admission is locked, before close can let the workers exit.
        self.shared.remaining.fetch_add(1, Ordering::Release);
        let registration = TaskRegistration {
            shared: Arc::clone(&self.shared),
        };
        let shared = Arc::clone(&self.shared);
        let (runnable, task) = async_task::Builder::new()
            .metadata(TaskState {
                worker: AtomicUsize::new(worker),
                scoped: None,
            })
            .spawn(
                move |_| TaskFuture::new(future, registration),
                move |runnable| {
                    shared.outstanding.fetch_add(1, Ordering::AcqRel);
                    worker::schedule(&shared, runnable);
                },
            );
        drop(admission);
        runnable.schedule();
        Ok(NativeTask(task))
    }
    /// Spawn a scoped task, whose future need not be `'static`.
    ///
    /// # Safety
    ///
    /// Everything `future` borrows must remain valid until `token` is
    /// released, which happens once its handle and runnables have all ended.
    pub(crate) unsafe fn spawn_scoped<F>(
        &self,
        future: F,
        token: ScopeToken,
    ) -> Result<NativeScopedTask, SpawnError>
    where
        F: Future<Output = ()> + Send,
    {
        let mut admission = self.shared.admission.lock().unwrap();
        if self.shared.closed.load(Ordering::Acquire) {
            drop(admission);
            drop(future);
            drop(token);
            return Err(SpawnError::SchedulerClosed);
        }
        let worker = *admission;
        *admission = (worker + 1) % self.shared.workers.len();
        self.shared.remaining.fetch_add(1, Ordering::Release);
        let registration = TaskRegistration {
            shared: Arc::clone(&self.shared),
        };
        let shared = Arc::clone(&self.shared);
        let holders = ScopedHolders::new(token);
        let scheduled = Arc::clone(&holders);
        // SAFETY: The future is `Send` and the schedule function is `Send`,
        // `Sync` and `'static`, so only the borrowing condition applies: the
        // future's borrowed data must outlive its runnables. The caller
        // guarantees it outlives `token`, which `ScopedHolders` releases only
        // once the task's handle and every runnable have ended.
        let (runnable, task) = unsafe {
            async_task::Builder::new()
                .metadata(TaskState {
                    worker: AtomicUsize::new(worker),
                    scoped: Some(Arc::clone(&holders)),
                })
                .spawn_unchecked(
                    move |_| TaskFuture::new(future, registration),
                    move |runnable| {
                        scheduled.acquire();
                        shared.outstanding.fetch_add(1, Ordering::AcqRel);
                        worker::schedule(&shared, runnable);
                    },
                )
        };
        drop(admission);
        runnable.schedule();
        Ok(NativeScopedTask {
            task: Some(task),
            holders,
        })
    }
    pub(crate) fn close(&self) {
        // Close every timer queue first, so that anyone observing scheduler closure also observes its queues closed.
        for owner in 0..self.shared.workers.len() {
            crate::worker_timers::close(&self.shared, owner);
        }
        {
            let _admission = self.shared.admission.lock().unwrap();
            self.shared.closed.store(true, Ordering::Release);
        }
        // Without the fence, a worker going to sleep could miss closure, as this thread's swap missed its flag.
        self.shared.wake_all_fenced();
    }
    pub(crate) async fn drain(&self) {
        self.wait(true).await;
    }
    pub(crate) async fn wait(&self, all: bool) {
        loop {
            event_listener::listener!(self.shared.changed => listener);
            self.shared
                .outstanding
                .fetch_or(NOTIFY_IDLE, Ordering::AcqRel);
            // Observe registration retirement first. After close, no new registrations can appear; its release also precedes the final runnable retirement. Reading in reverse order could combine pre-publication quiescence with post-completion registration state.
            if (!all
                || (self.shared.remaining.load(Ordering::Acquire) == 0
                    && (!self.shared.is_closed()
                        || self.shared.workers_remaining.load(Ordering::Acquire) == 0)))
                && !self.shared.has_runnables()
            {
                return;
            }
            listener.await;
        }
    }
}
impl Drop for TaskService {
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(all(test, not(loom)))]
mod tests;
