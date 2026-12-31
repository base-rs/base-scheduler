// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::NativeScopedTask;
use crate::{NativeExecutorOptions, NativeTask};
#[cfg(feature = "readiness")]
use crate::{NativeOptions, ReadinessSelector};
use base_scheduler::{ScopeToken, Spawn, SpawnError, SpawnScoped};
use base_scheduler_selector::Selector;
#[cfg(feature = "readiness")]
use base_scheduler_selector::SelectorOptions;
use std::{future::Future, io};

// A default type parameter cannot be conditional, so the declaration is repeated: only the `readiness` feature supplies a default selector. Keep the two declarations identical otherwise.

/// Native task execution and timers composed with explicitly selected I/O capabilities.
///
/// The default selector uses readiness sockets and bounded synchronous I/O. Other selectors retain their own resource types and progress requirements. Only capabilities implemented by the selected type are forwarded.
#[cfg(feature = "readiness")]
pub struct NativeScheduler<S: Selector = ReadinessSelector> {
    selector: S,
    pub(crate) tasks: crate::task_service::TaskService,
}

/// Native task execution and timers composed with explicitly selected I/O capabilities.
///
/// Without the `readiness` feature there is no default selector: compose one through `with_selector` or `with_drivers`. Selectors retain their own resource types and progress requirements. Only capabilities implemented by the selected type are forwarded.
#[cfg(not(feature = "readiness"))]
pub struct NativeScheduler<S: Selector> {
    selector: S,
    pub(crate) tasks: crate::task_service::TaskService,
}

#[cfg(feature = "readiness")]
impl NativeScheduler {
    /// Create native task workers and the default readiness selector.
    pub fn new() -> io::Result<Self> {
        Self::with_options(NativeOptions::default())
    }

    /// Configure task workers, timer capacity, and the default selector's blocking services.
    pub fn with_options(options: NativeOptions) -> io::Result<Self> {
        let (selector, drivers) = ReadinessSelector::with_workers(
            SelectorOptions {
                blocking_operation_thread_count: options.blocking_operation_thread_count,
                blocking_operation_queue_length_limit: options
                    .blocking_operation_queue_length_limit,
            },
            options.worker_count,
        )?;
        Self::with_drivers(
            selector,
            drivers,
            NativeExecutorOptions {
                worker_count: options.worker_count,
                timer_capacity: options.timer_capacity,
                stall_rescue: options.stall_rescue,
                placement: options.placement,
            },
        )
    }
}

impl<S: Selector> NativeScheduler<S> {
    /// Compose an owned selector with native task execution and timers. `worker_count` and `timer_capacity` must be nonzero; I/O limits are configured when constructing the selector.
    ///
    /// The caller arranges the selector's driver and keeps it progressing through shutdown. If construction fails, the supplied selector is closed.
    pub fn with_selector(selector: S, options: NativeExecutorOptions) -> io::Result<Self> {
        let result = (|| {
            if options.worker_count == 0 || options.timer_capacity == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "worker count and timer capacity must be nonzero",
                ));
            }
            crate::task_service::TaskService::new(
                options.worker_count,
                options.timer_capacity,
                options.stall_rescue,
                options.placement,
            )
        })();
        match result {
            Ok(tasks) => Ok(Self { selector, tasks }),
            Err(error) => {
                selector.close();
                Err(error)
            }
        }
    }

    /// Compose one independently owned I/O driver per native task worker. Drivers are entered and driven by those workers; no separate I/O thread is started. Root and external operations use the selector's documented routing policy.
    ///
    /// The number of drivers must equal `options.worker_count`. Failed construction closes the selector and drops unstarted drivers. Worker shutdown continues driving accepted I/O until it retires, even after task abandonment.
    pub fn with_drivers<D: base_scheduler_selector::SelectorDriver>(
        selector: S,
        drivers: Vec<D>,
        options: NativeExecutorOptions,
    ) -> io::Result<Self> {
        let result = if options.worker_count == 0
            || options.timer_capacity == 0
            || drivers.len() != options.worker_count
        {
            Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "one driver per nonzero worker and nonzero timer capacity are required",
            ))
        } else {
            crate::task_service::TaskService::with_drivers(
                drivers,
                options.timer_capacity,
                options.stall_rescue,
                options.placement,
            )
        };
        match result {
            Ok(tasks) => Ok(Self { selector, tasks }),
            Err(error) => {
                selector.close();
                Err(error)
            }
        }
    }

    /// Access the explicitly selected I/O capabilities.
    pub fn selector(&self) -> &S {
        &self.selector
    }

    /// Stall rescue counts since construction, for benchmarks and investigations. This diagnostic interface is not stable.
    #[cfg(feature = "diagnostics")]
    pub fn rescue_statistics(&self) -> crate::RescueStatistics {
        use std::sync::atomic::Ordering;
        let counters = &self.tasks.shared.monitor.counters;
        crate::RescueStatistics {
            stuck_polls: counters.stuck_polls.load(Ordering::Relaxed),
            long_batches: counters.long_batches.load(Ordering::Relaxed),
            leaving_idle: counters.leaving_idle.load(Ordering::Relaxed),
            timers: counters.timers.load(Ordering::Relaxed),
        }
    }

    /// Number of configured task workers.
    pub fn worker_count(&self) -> usize {
        self.tasks.shared.workers.len()
    }

    /// Timer registrations that each worker's queue holds at once before it refuses one with `WouldBlock`: the configured `timer_capacity`, or more where the timer engine rounds a small reservation up. The capacity is fixed when the scheduler is built, and a timer occupies its worker's queue, so a program whose timers may all be polled on one worker, as a server's connections may, can hold at most this many at once.
    pub fn timer_capacity(&self) -> usize {
        crate::worker_timers::capacity(&self.tasks.shared)
    }

    /// Spawn a task on worker `worker`, below `worker_count`, rather than on the next worker in turn as `spawn` does, leaving `spawn`'s round-robin cursor unchanged. The spawn is the task's first wake, placed as any wake for that worker is: queued on it, in its local ready queue when called from that worker and otherwise in its inbox; but kept by the calling worker if it calls from within its driver turn, and, under `TaskPlacement::WorkStealing`, sent to another worker if `worker` is stuck. Afterwards, a wake by another worker's driver turn moves it to that worker, and under `TaskPlacement::WorkStealing` idle workers may take it. With `current_worker`, a program can place the tasks it spawns on the spawning worker; they stay there under `TaskPlacement::Exclusive` only, and only when spawned outside a driver turn, since a spawn from within one, like any wake, is kept by the driving worker. No scoped variant is provided.
    ///
    /// Fails with `SpawnError::SchedulerClosed`, dropping `future` without polling it, once the scheduler is closed.
    ///
    /// # Panics
    ///
    /// Panics if `worker` is not below `worker_count`.
    pub fn spawn_on_worker<F>(
        &self,
        worker: usize,
        future: F,
    ) -> Result<NativeTask<F::Output>, SpawnError>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.tasks.spawn_on_worker(worker, future)
    }

    /// The calling thread's worker, below `worker_count`, if it is one of this scheduler's task workers, or `None` on any other thread, such as a root future's (`block_on`), a blocking operation's, or another scheduler's worker.
    pub fn current_worker(&self) -> Option<usize> {
        crate::worker::current(&self.tasks.shared)
    }

    /// Poll a root future on this thread while workers execute spawned tasks. The root may borrow local state and need not be `Send`.
    ///
    /// # Panics
    ///
    /// Panics on a native task worker, where blocking would prevent task progress. Use `.await` inside tasks.
    pub fn block_on<F: std::future::Future>(&self, future: F) -> F::Output {
        use event_listener::Listener;
        use std::{
            pin::pin,
            sync::Arc,
            task::{Context, Poll, Wake, Waker},
        };
        struct Notification(event_listener::Event);
        impl Wake for Notification {
            fn wake(self: Arc<Self>) {
                self.0.notify(1);
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.0.notify(1);
            }
        }
        crate::worker::assert_outside_worker();
        let notification = Arc::new(Notification(event_listener::Event::new()));
        let waker = Waker::from(Arc::clone(&notification));
        let mut future = pin!(future);
        loop {
            // On the stack, so that a root that returns `Pending`, whether it waits or gives way, allocates no listener.
            event_listener::listener!(notification.0 => listener);
            match base_scheduler::budget::budget(|| {
                future.as_mut().poll(&mut Context::from_waker(&waker))
            }) {
                Poll::Ready(output) => return output,
                Poll::Pending => listener.wait(),
            }
        }
    }

    /// Stop task, timer, and selector admission without waiting. Live task owners remain valid.
    pub fn close(&self) {
        self.selector.close();
        self.tasks.close();
    }

    /// Close admission and await selector, task, and timer retirement. Coordinate task cancellation and cleanup first; a task must not await shutdown of its own scheduler.
    pub async fn shutdown(&self) {
        self.close();
        self.selector.shutdown().await;
        self.tasks.drain().await;
    }
}
impl<S: Selector> Drop for NativeScheduler<S> {
    fn drop(&mut self) {
        self.close();
    }
}
// SAFETY: `TaskService::spawn_scoped` registers the task before it is
// runnable, releases the token only once the task's handle and every runnable
// have ended, so async-task can no longer poll or drop the future, rejects a
// closed scheduler by dropping the future and token before returning, and runs
// the future inside `TaskFuture`, which contains destructor panics.
unsafe impl<S: Selector> SpawnScoped for NativeScheduler<S> {
    type ScopedHandle = NativeScopedTask;
    unsafe fn spawn_unchecked<F>(
        &self,
        future: F,
        token: ScopeToken,
    ) -> Result<NativeScopedTask, SpawnError>
    where
        F: Future<Output = ()> + Send,
    {
        // SAFETY: The caller guarantees the future's borrowed data outlives `token`.
        unsafe { self.tasks.spawn_scoped(future, token) }
    }
    fn check_blocking(&self) {
        crate::worker::assert_outside_worker();
    }
}

impl<S: Selector> Spawn for NativeScheduler<S> {
    type Handle<Output: Send + 'static> = NativeTask<Output>;
    fn spawn<F>(&self, future: F) -> Result<Self::Handle<F::Output>, SpawnError>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.tasks.spawn(future)
    }
}
#[cfg(all(test, not(loom)))]
mod tests;

#[cfg(all(test, not(loom)))]
mod driver_tests;

#[cfg(all(test, feature = "readiness", not(loom)))]
mod placement_tests;
