// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::*;
use crate::{NativeOptions, NativeScheduler, test_support};
use base_scheduler::Spawn;
use base_scheduler_conformance::ClockFixture;
use futures_channel::oneshot;
use futures_lite::future::{block_on, poll_once};
use std::{
    sync::mpsc,
    task::{Context, Wake},
};

// Collect expired timers from the calling thread, then count what remains.
fn inspect(shared: &Arc<Shared>, owner: usize) -> usize {
    expire(shared, owner, &mut buffer(), false);
    len(shared, owner)
}

impl ClockFixture for NativeScheduler {
    type Scheduler = Self;
    fn scheduler(&self) -> &Self {
        self
    }
    fn advance(&self, duration: Duration) {
        *self.tasks.shared.paused.lock().unwrap().as_mut().unwrap() += duration;
        self.registrations();
    }
    fn registrations(&self) -> usize {
        (0..self.worker_count())
            .map(|owner| inspect(&self.tasks.shared, owner))
            .sum()
    }
}

fn run(test: impl AsyncFnOnce(&NativeScheduler) + Send + 'static) {
    run_on(test_support::scheduler, test);
}
fn run_exclusive(test: impl AsyncFnOnce(&NativeScheduler) + Send + 'static) {
    run_on(test_support::exclusive_scheduler, test);
}
fn run_on(
    build: fn() -> NativeScheduler,
    test: impl AsyncFnOnce(&NativeScheduler) + Send + 'static,
) {
    test_support::run(move || {
        let scheduler = build();
        *scheduler.tasks.shared.paused.lock().unwrap() = Some(Instant::now());
        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| block_on(test(&scheduler))));
        block_on(scheduler.shutdown());
        if let Err(payload) = result {
            std::panic::resume_unwind(payload);
        }
    });
}

mod conformance {
    base_scheduler_conformance::clock_tests!(run: super::run);
}
// The same, under exclusive placement (`design/exclusive-placement.md`, requirement 5).
mod exclusive_conformance {
    base_scheduler_conformance::clock_tests!(run: super::run_exclusive);
}

mod worker_conformance {
    use super::*;
    macro_rules! case {
        ($($name:ident),* $(,)?) => {$(
            #[test]
            fn $name() {
                test_support::run(|| {
                    let scheduler = Arc::new(test_support::scheduler());
                    *scheduler.tasks.shared.paused.lock().unwrap() = Some(Instant::now());
                    let owned = Arc::clone(&scheduler);
                    let task = scheduler.spawn(async move {
                        base_scheduler_conformance::clock::$name(&*owned).await;
                    }).unwrap();
                    let result = block_on(task);
                    block_on(scheduler.shutdown());
                    result.unwrap();
                });
            }
        )*};
    }
    case!(
        registration,
        pre_cancelled,
        deadline,
        relative,
        cancellation,
        expiry_wins,
        overflow,
        timeout
    );
}

#[test]
fn worker_sleep_registration_repoll_and_drop_allocate_nothing() {
    test_support::run(|| {
        let scheduler = Arc::new(test_support::scheduler());
        let owned = Arc::clone(&scheduler);
        let task = scheduler
            .spawn(async move {
                let token = Cancellation::new();
                let deadline = owned.now() + Duration::from_secs(3600);
                let allocations = allocation_counter::measure(|| {
                    for _ in 0..32 {
                        let mut sleep = pin!(owned.sleep_until(deadline, &token));
                        for _ in 0..2 {
                            assert!(
                                sleep
                                    .as_mut()
                                    .poll(&mut Context::from_waker(Waker::noop()))
                                    .is_pending()
                            );
                        }
                    }
                });
                assert_eq!(allocations.count_total, 0, "{allocations:?}");
                assert_eq!(owned.registrations(), 0);
            })
            .unwrap();
        block_on(task).unwrap();
        block_on(scheduler.shutdown());
    });
}

#[test]
fn earlier_external_deadline_interrupts_worker_wait() {
    test_support::run(|| {
        let scheduler = test_support::scheduler();
        let never = Cancellation::never();
        let mut distant = Box::pin(scheduler.sleep(Duration::from_secs(3600), &never));
        assert!(block_on(poll_once(&mut distant)).is_none());
        assert_eq!(scheduler.registrations(), 1);
        let deadline = scheduler.now() + Duration::from_millis(10);
        scheduler
            .block_on(scheduler.sleep_until(deadline, &never))
            .unwrap();
        assert!(scheduler.now() >= deadline);
        drop(distant);
        assert_eq!(scheduler.registrations(), 0);
        block_on(scheduler.shutdown());
    });
}

#[test]
fn every_workers_queue_refuses_registrations_beyond_the_reported_capacity() {
    test_support::run(|| {
        let scheduler = NativeScheduler::with_options(NativeOptions {
            worker_count: 2,
            timer_capacity: 5,
            ..Default::default()
        })
        .unwrap();
        assert_eq!(scheduler.timer_capacity(), 5);
        let never = Cancellation::never();
        let deadline = scheduler.now() + Duration::from_secs(3600);
        // Registrations from outside the workers alternate between them, so these fill both queues.
        let mut waits: Vec<_> = (0..2 * scheduler.timer_capacity())
            .map(|_| Box::pin(scheduler.sleep_until(deadline, &never)))
            .collect();
        for wait in &mut waits {
            assert!(block_on(poll_once(wait)).is_none());
        }
        for owner in 0..2 {
            assert_eq!(inspect(&scheduler.tasks.shared, owner), 5);
        }
        // The next two go to each worker in turn, and both are refused at once.
        for _ in 0..2 {
            assert_eq!(
                block_on(scheduler.sleep_until(deadline, &never))
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::WouldBlock
            );
        }
        drop(waits);
        assert_eq!(scheduler.registrations(), 0);
        block_on(scheduler.shutdown());
    });
}

#[test]
fn full_capacity_reclaims_cancelled_timers_and_shutdown_rejects_waits() {
    test_support::run(|| {
        let scheduler = NativeScheduler::with_options(NativeOptions {
            worker_count: 1,
            timer_capacity: 1,
            ..Default::default()
        })
        .unwrap();
        let never = Cancellation::never();
        let deadline = scheduler.now() + Duration::from_secs(3600);
        // The timer engine can round reservations up to its minimum batch size; the scheduler reports what it reserved, which is where refusal starts.
        let capacity = scheduler.timer_capacity();
        assert_eq!(
            capacity,
            base_scheduler_timers::local::TimerQueue::<Waker>::with_capacity(1).capacity()
        );
        let mut waits: Vec<_> = (0..capacity)
            .map(|_| Box::pin(scheduler.sleep_until(deadline, &never)))
            .collect();
        for wait in &mut waits {
            assert!(block_on(poll_once(wait)).is_none());
        }
        assert_eq!(scheduler.registrations(), capacity);
        assert_eq!(
            block_on(scheduler.sleep_until(deadline, &never))
                .unwrap_err()
                .kind(),
            io::ErrorKind::WouldBlock
        );
        drop(waits);
        assert_eq!(scheduler.registrations(), 0);
        let mut next = Box::pin(scheduler.sleep_until(deadline, &never));
        assert!(block_on(poll_once(&mut next)).is_none());
        assert_eq!(scheduler.registrations(), 1);
        scheduler.close();
        assert_eq!(
            block_on(next).unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
        assert_eq!(
            block_on(scheduler.sleep_until(deadline, &never))
                .unwrap_err()
                .kind(),
            io::ErrorKind::BrokenPipe
        );
        block_on(scheduler.shutdown());
    });
}

#[test]
fn external_registration_and_release_reach_a_blocked_owner_immediately() {
    test_support::run(|| {
        let scheduler = test_support::scheduler();
        let (gate, started, release) = test_support::Gate::new();
        let task = scheduler
            .spawn(async move {
                gate.wait();
            })
            .unwrap();
        started.recv_timeout(Duration::from_secs(5)).unwrap();
        let never = Cancellation::never();
        let mut sleep = Box::pin(scheduler.sleep(Duration::from_secs(3600), &never));
        assert!(block_on(poll_once(&mut sleep)).is_none());
        // The owner is still blocked, so neither change can have passed through it.
        assert_eq!(len(&scheduler.tasks.shared, 0), 1);
        drop(sleep);
        assert_eq!(len(&scheduler.tasks.shared, 0), 0);
        drop(release);
        block_on(task).unwrap();
        block_on(scheduler.shutdown());
    });
}

#[derive(Default)]
struct Probe(std::sync::atomic::AtomicUsize);
impl Wake for Probe {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn external_update_installs_the_replacement_waker_while_the_owner_is_blocked() {
    test_support::run(|| {
        let scheduler = test_support::scheduler_with_rescue(false);
        let (gate, started, release) = test_support::Gate::new();
        let task = scheduler
            .spawn(async move {
                gate.wait();
            })
            .unwrap();
        started.recv_timeout(Duration::from_secs(5)).unwrap();
        let never = Cancellation::never();
        let mut sleep = Box::pin(scheduler.sleep(Duration::from_millis(20), &never));
        assert!(
            sleep
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        let probe = Arc::new(Probe::default());
        let waker = Waker::from(Arc::clone(&probe));
        assert!(
            sleep
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        std::thread::sleep(Duration::from_millis(30));
        // Expiry on any thread observes the update, although the owner never ran.
        assert_eq!(expire(&scheduler.tasks.shared, 0, &mut buffer(), true), 1);
        assert_eq!(probe.0.load(Ordering::SeqCst), 1);
        drop(release);
        block_on(task).unwrap();
        block_on(sleep).unwrap();
        block_on(scheduler.shutdown());
    });
}

#[test]
fn moving_a_sleep_to_another_worker_updates_and_releases_its_original_queue() {
    test_support::run(|| {
        let scheduler = Arc::new(
            NativeScheduler::with_options(NativeOptions {
                worker_count: 2,
                ..Default::default()
            })
            .unwrap(),
        );
        let (gate, started, release) = test_support::Gate::new();
        let (send, receive) = oneshot::channel();
        let token = Cancellation::new();
        let cancel = token.clone();
        let owned = Arc::clone(&scheduler);
        let first = scheduler
            .spawn(async move {
                let owner = worker::current(&owned.tasks.shared).unwrap();
                let mut sleep =
                    Box::pin(async move { owned.sleep(Duration::from_secs(3600), &token).await });
                assert!(
                    sleep
                        .as_mut()
                        .poll(&mut Context::from_waker(Waker::noop()))
                        .is_pending()
                );
                assert!(send.send((owner, sleep)).is_ok());
                // Keep the original worker occupied so the next task must run elsewhere.
                gate.wait();
            })
            .unwrap();
        started.recv_timeout(Duration::from_secs(5)).unwrap();
        let (owner, mut sleep) = block_on(receive).unwrap();
        let owned = Arc::clone(&scheduler);
        let second = scheduler
            .spawn(async move {
                let current = worker::current(&owned.tasks.shared).unwrap();
                assert_ne!(current, owner);
                let probe = Waker::from(Arc::new(Probe::default()));
                assert!(
                    sleep
                        .as_mut()
                        .poll(&mut Context::from_waker(&probe))
                        .is_pending()
                );
                cancel.cancel();
                assert!(matches!(
                    sleep.await,
                    Err(base_scheduler::OperationError::Cancelled(_))
                ));
                // Cancellation released the key in the original queue while its owner is still blocked.
                assert_eq!(len(&owned.tasks.shared, owner), 0);
            })
            .unwrap();
        block_on(second).unwrap();
        drop(release);
        block_on(first).unwrap();
        assert_eq!(scheduler.registrations(), 0);
        block_on(scheduler.shutdown());
    });
}

#[test]
fn calls_from_another_scheduler_use_the_explicitly_supplied_scheduler() {
    test_support::run(|| {
        let owner = Arc::new(test_support::scheduler());
        let other = test_support::scheduler();
        let owned = Arc::clone(&owner);
        let task = other
            .spawn(async move {
                owned
                    .sleep(Duration::from_millis(1), &Cancellation::never())
                    .await
                    .unwrap();
            })
            .unwrap();
        block_on(task).unwrap();
        block_on(other.shutdown());
        block_on(owner.shutdown());
    });
}

#[test]
fn timer_wakers_can_reenter_and_panic_without_stopping_workers() {
    test_support::run(|| {
        // As a wake ends, whether it ran on a worker, whether it registered a timer from within the wake, and whether it ended by panicking.
        struct Report<'a> {
            send: &'a mpsc::Sender<(bool, bool, bool)>,
            on_worker: bool,
            reentered: bool,
        }
        impl Drop for Report<'_> {
            fn drop(&mut self) {
                let _ = self
                    .send
                    .send((self.on_worker, self.reentered, std::thread::panicking()));
            }
        }
        struct Reentrant {
            scheduler: Arc<NativeScheduler>,
            report: mpsc::Sender<(bool, bool, bool)>,
        }
        impl Wake for Reentrant {
            fn wake(self: Arc<Self>) {
                let mut report = Report {
                    send: &self.report,
                    on_worker: worker::current(&self.scheduler.tasks.shared).is_some(),
                    reentered: false,
                };
                // This uses the same queue and would fail if the wake retained a TLS borrow.
                let never = Cancellation::never();
                let mut sleep = pin!(self.scheduler.sleep(Duration::from_secs(3600), &never));
                assert!(
                    sleep
                        .as_mut()
                        .poll(&mut Context::from_waker(Waker::noop()))
                        .is_pending()
                );
                report.reentered = true;
                panic!("timer waker panic");
            }
        }
        // Without rescue only the worker collects its timers, and on a paused clock only when the test advances it.
        let scheduler = Arc::new(test_support::scheduler_with_rescue(false));
        *scheduler.tasks.shared.paused.lock().unwrap() = Some(Instant::now());
        let never = Cancellation::never();
        let mut sleep = Box::pin(scheduler.sleep(Duration::from_millis(10), &never));
        assert!(
            sleep
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(scheduler.registrations(), 1);
        let (report, reported) = mpsc::channel();
        let waker = Waker::from(Arc::new(Reentrant {
            scheduler: Arc::clone(&scheduler),
            report,
        }));
        assert!(
            sleep
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(waker);
        // Advance the clock without collecting timers on this thread, as `advance` would, and without polling the sleep
        // again, which would replace its waker: the worker fires it at its next wait.
        *scheduler
            .tasks
            .shared
            .paused
            .lock()
            .unwrap()
            .as_mut()
            .unwrap() += Duration::from_millis(10);
        test_support::step("waiting for the worker to fire the reentrant waker");
        assert_eq!(
            reported.recv().unwrap(),
            (true, true, true),
            "(on a worker, reentered, panicked)"
        );
        block_on(sleep).unwrap();
        assert_eq!(scheduler.registrations(), 0);
        test_support::step("joining a task spawned after the panic");
        assert_eq!(
            block_on(scheduler.spawn(async { 42 }).unwrap()).unwrap(),
            42
        );
        block_on(scheduler.shutdown());
    });
}

#[test]
fn local_capacity_and_delayed_updates_obey_registration_ownership() {
    test_support::run(|| {
        let scheduler = Arc::new(
            NativeScheduler::with_options(NativeOptions {
                worker_count: 1,
                timer_capacity: 1,
                // The test expires a due timer through its owner; stall rescue would expire it first if the worker were descheduled for a millisecond.
                stall_rescue: false,
                ..Default::default()
            })
            .unwrap(),
        );
        let owned = Arc::clone(&scheduler);
        let task = scheduler
            .spawn(async move {
                let shared = &owned.tasks.shared;
                let never = Cancellation::never();
                let deadline = owned.now() + Duration::from_secs(3600);
                let owner = worker::current(shared).unwrap();
                let capacity = lock(&shared.workers[owner]).capacity();
                let mut waits: Vec<_> = (0..capacity)
                    .map(|_| Box::pin(owned.sleep_until(deadline, &never)))
                    .collect();
                for wait in &mut waits {
                    assert!(poll_once(wait).await.is_none());
                }
                assert_eq!(
                    owned
                        .sleep_until(deadline, &never)
                        .await
                        .unwrap_err()
                        .kind(),
                    io::ErrorKind::WouldBlock
                );
                drop(waits);
                // A migrated update can arrive after expiry but before the waiter releases its key.
                let registration = register(shared, owned.now(), Waker::noop().clone()).unwrap();
                assert_eq!(expire(shared, owner, &mut buffer(), false), 1);
                let probe = Arc::new(Probe::default());
                registration.update(Waker::from(Arc::clone(&probe)));
                assert_eq!(probe.0.load(Ordering::SeqCst), 1);
                drop(registration);
                assert_eq!(owned.registrations(), 0);
            })
            .unwrap();
        block_on(task).unwrap();
        block_on(scheduler.shutdown());
    });
}

#[test]
fn closure_rejects_registrations_and_notifies_late_updates() {
    test_support::run(|| {
        let scheduler = Arc::new(test_support::scheduler());
        let shared = &scheduler.tasks.shared;
        let registration = register(
            shared,
            scheduler.now() + Duration::from_secs(3600),
            Waker::noop().clone(),
        )
        .unwrap();
        scheduler.close();
        assert_eq!(
            register(
                shared,
                scheduler.now() + Duration::from_secs(3600),
                Waker::noop().clone()
            )
            .err()
            .unwrap()
            .kind(),
            io::ErrorKind::BrokenPipe
        );
        block_on(scheduler.shutdown());
        let probe = Arc::new(Probe::default());
        registration.update(Waker::from(Arc::clone(&probe)));
        assert_eq!(probe.0.load(Ordering::SeqCst), 1);
        drop(registration);
        assert_eq!(scheduler.registrations(), 0);
        // The registration helper handles closure between the public precheck and the queue lock.
        assert_eq!(
            block_on(wait(shared, scheduler.now() + Duration::from_secs(1)))
                .unwrap_err()
                .kind(),
            io::ErrorKind::BrokenPipe
        );
    });
}

#[test]
fn expiry_passes_collect_more_than_one_batch_and_rescuers_skip_a_locked_queue() {
    test_support::run(|| {
        let scheduler = test_support::scheduler_with_rescue(false);
        let shared = &scheduler.tasks.shared;
        // Hold the only worker, so that only this thread collects expired timers.
        let (gate, started, release) = test_support::Gate::new();
        let task = scheduler
            .spawn(async move {
                gate.wait();
            })
            .unwrap();
        started.recv_timeout(Duration::from_secs(5)).unwrap();
        let probe = Arc::new(Probe::default());
        let waker = Waker::from(Arc::clone(&probe));
        let count = BATCH * 2 + 1;
        // Every deadline precedes the epoch and publishes as zero, so only the first registration lowers it.
        let base = scheduler.now();
        let registrations: Vec<_> = (0..count)
            .rev()
            .map(|index| {
                register(
                    shared,
                    base - Duration::from_secs(10) + Duration::from_millis(index as u64),
                    waker.clone(),
                )
                .unwrap()
            })
            .collect();
        {
            let _held = lock(&shared.workers[0]);
            assert_eq!(expire(shared, 0, &mut buffer(), true), 0);
        }
        assert_eq!(expire(shared, 0, &mut buffer(), true), count);
        assert_eq!(probe.0.load(Ordering::SeqCst), count);
        // An empty queue publishes no deadline, so later passes return without reading the clock.
        assert_eq!(
            shared.workers[0].timers.deadline.load(Ordering::Relaxed),
            NO_DEADLINE
        );
        assert_eq!(expire(shared, 0, &mut buffer(), true), 0);
        drop(registrations);
        let distant: Vec<_> = (0..count)
            .map(|_| register(shared, base + Duration::from_secs(3600), waker.clone()).unwrap())
            .collect();
        assert_eq!(expire(shared, 0, &mut buffer(), true), 0);
        scheduler.close();
        drop(release);
        block_on(task).unwrap();
        block_on(scheduler.shutdown());
        assert_eq!(len(shared, 0), 0);
        assert_eq!(probe.0.load(Ordering::SeqCst), count * 2);
        drop(distant);
    });
}

#[test]
fn shutdown_waits_for_timer_callbacks_and_live_waits_can_outlast_workers() {
    test_support::run(|| {
        struct GatedWake(Arc<test_support::Gate>);
        impl Wake for GatedWake {
            fn wake(self: Arc<Self>) {
                self.0.wait();
            }
        }
        let scheduler = test_support::scheduler();
        let (gate, started, release) = test_support::Gate::new();
        let waker = Waker::from(Arc::new(GatedWake(gate)));
        let never = Cancellation::never();
        let mut sleep = Box::pin(scheduler.sleep(Duration::from_secs(3600), &never));
        assert!(
            sleep
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(scheduler.registrations(), 1);
        assert!(
            sleep
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        assert_eq!(scheduler.registrations(), 1);
        scheduler.close();
        started.recv_timeout(Duration::from_secs(5)).unwrap();
        let mut shutdown = Box::pin(scheduler.shutdown());
        assert!(block_on(poll_once(&mut shutdown)).is_none());
        drop(release);
        block_on(shutdown);
        assert_eq!(
            block_on(sleep).unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
    });
}

#[cfg(debug_assertions)]
#[test]
#[should_panic(expected = "was later than the queue's earliest")]
fn inserting_without_lowering_the_published_deadline_is_caught() {
    let queues = [std::array::from_fn(|_| crossbeam_deque::Worker::new_fifo())];
    let shared = Arc::new(Shared::new(&queues, 8, false));
    // Publish a later bound, then insert an earlier timer directly, as a faulty registration path would.
    let later = register(
        &shared,
        now(&shared) + Duration::from_secs(20),
        Waker::noop().clone(),
    )
    .unwrap();
    let _ = lock(&shared.workers[0]).try_schedule(
        now(&shared) + Duration::from_secs(10),
        Waker::noop().clone(),
    );
    drop(later);
    timeout(&shared, 0);
}

#[test]
fn a_closed_queue_with_timers_makes_its_owner_wait_no_longer() {
    let queues = [std::array::from_fn(|_| crossbeam_deque::Worker::new_fifo())];
    let shared = Arc::new(Shared::new(&queues, 8, true));
    let monitor = Arc::new(Probe::default());
    shared.monitor.register(Waker::from(Arc::clone(&monitor)));
    let earlier = register(
        &shared,
        now(&shared) + Duration::from_secs(60),
        Waker::noop().clone(),
    )
    .unwrap();
    let pending = register(
        &shared,
        now(&shared) + Duration::from_secs(3600),
        Waker::noop().clone(),
    )
    .unwrap();
    // Only the earlier registration lowered the published deadline, and so woke the monitor.
    assert_eq!(monitor.0.load(Ordering::SeqCst), 1);
    // Release leaves the earlier deadline published; the idle timeout refreshes it to the later one, which is earlier than the monitor's plan and so wakes it.
    drop(earlier);
    assert!(timeout(&shared, 0).unwrap() > Duration::from_secs(3000));
    assert_eq!(monitor.0.load(Ordering::SeqCst), 2);
    // Closure publishes the remaining timers as due, which also offers them to the stall monitor.
    close(&shared, 0);
    assert_eq!(shared.workers[0].timers.deadline.load(Ordering::Relaxed), 0);
    assert_eq!(monitor.0.load(Ordering::SeqCst), 3);
    assert_eq!(timeout(&shared, 0), Some(Duration::ZERO));
    drop(pending);
    assert_eq!(timeout(&shared, 0), None);
}

// A timer pass that fires a due timer and publishes the next, later deadline wakes the stall monitor when that deadline is still earlier than the monitor's plan. With no monitor thread here, the plan stays at no deadline, so the pass must wake it, whatever the timing.
#[test]
fn a_timer_pass_that_publishes_a_deadline_earlier_than_the_monitors_plan_wakes_it() {
    let queues = [std::array::from_fn(|_| crossbeam_deque::Worker::new_fifo())];
    let shared = Arc::new(Shared::new(&queues, 8, true));
    let monitor = Arc::new(Probe::default());
    shared.monitor.register(Waker::from(Arc::clone(&monitor)));
    let fired = Arc::new(Probe::default());
    let due = register(
        &shared,
        now(&shared) - Duration::from_secs(10),
        Waker::from(Arc::clone(&fired)),
    )
    .unwrap();
    let pending = register(
        &shared,
        now(&shared) + Duration::from_secs(3600),
        Waker::noop().clone(),
    )
    .unwrap();
    // Registering the due timer lowered the published deadline and woke the monitor; the later one lowered nothing.
    let woken = monitor.0.load(Ordering::SeqCst);
    assert_eq!(woken, 1);
    let published = || shared.workers[0].timers.deadline.load(Ordering::Relaxed);
    let before = published();
    assert_eq!(expire(&shared, 0, &mut buffer(), false), 1);
    assert_eq!(fired.0.load(Ordering::SeqCst), 1);
    // The pass published the later deadline, which the monitor's plan does not cover, and woke it once more.
    assert!(published() > before && published() != NO_DEADLINE);
    assert_eq!(monitor.0.load(Ordering::SeqCst), woken + 1);
    drop(due);
    drop(pending);
}

// The turn of worker 0 when it fired this waker, and whether it was idle then.
struct TurnProbe {
    shared: Arc<Shared>,
    fired: std::sync::Mutex<Option<(usize, bool)>>,
}
impl Wake for TurnProbe {
    fn wake(self: Arc<Self>) {
        let heartbeat = &self.shared.workers[0].heartbeat;
        let turn = (
            heartbeat.turns.load(Ordering::Relaxed),
            heartbeat.idle.load(Ordering::Relaxed),
        );
        *self.fired.lock().unwrap() = Some(turn);
    }
}

// A busy owner fires a due timer registered by another thread, without going idle, where it would compute its wait under the queue lock: the check at the top of its turn reads the deadline the registration lowered. That check is a Relaxed load with no lock, and nothing the owner does acquires what the registering thread released, so the memory model bounds no number of turns from when this thread looks at the owner's count: the store becomes visible only eventually. The bound it does give is from synchronization. This thread registers the timer and makes it due, then releases `seen`; once the owner's task acquires it, at turn `k`, everything the owner does happens after the registration, so the check at the top of turn `k + 1` reads the lowered deadline, which nothing else writes before the timer fires, and the pass that follows reads the paused clock under its mutex, after this thread set it past the deadline, and fires the timer. So it fires at turn `k + 1` at the latest.
#[test]
fn a_busy_owner_fires_a_timer_registered_by_another_thread_on_the_turn_after_it_synchronizes() {
    test_support::run(|| {
        let scheduler = test_support::scheduler_with_rescue(false);
        let shared = Arc::clone(&scheduler.tasks.shared);
        let start = Instant::now();
        *shared.paused.lock().unwrap() = Some(start);
        let turns = || shared.workers[0].heartbeat.turns.load(Ordering::Relaxed);
        // The only worker runs a task that yields until told to stop, so it is never idle, and records the turn at which it first acquires `seen`.
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let synchronized = Arc::new(std::sync::Mutex::new(None));
        let busy = {
            let stop = Arc::clone(&stop);
            let seen = Arc::clone(&seen);
            let synchronized = Arc::clone(&synchronized);
            let shared = Arc::clone(&shared);
            scheduler
                .spawn(async move {
                    let mut recorded = false;
                    while !stop.load(Ordering::Relaxed) {
                        if !recorded && seen.load(Ordering::Acquire) {
                            recorded = true;
                            *synchronized.lock().unwrap() =
                                Some(shared.workers[0].heartbeat.turns.load(Ordering::Relaxed));
                        }
                        futures_lite::future::yield_now().await;
                    }
                })
                .unwrap()
        };
        let running = turns() + 2;
        while turns() < running {
            std::thread::yield_now();
        }
        let probe = Arc::new(TurnProbe {
            shared: Arc::clone(&shared),
            fired: std::sync::Mutex::new(None),
        });
        let waker = Waker::from(Arc::clone(&probe));
        let never = Cancellation::never();
        let mut sleep =
            std::pin::pin!(scheduler.sleep_until(start + Duration::from_secs(1), &never));
        assert!(
            sleep
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        // Make it due without collecting it from this thread, as `advance` would, then let the owner synchronize with both writes.
        *shared.paused.lock().unwrap() = Some(start + Duration::from_secs(2));
        seen.store(true, Ordering::Release);
        let deadline = Instant::now() + Duration::from_secs(5);
        let (turn, idle) = loop {
            if let Some(fired) = *probe.fired.lock().unwrap() {
                break fired;
            }
            assert!(Instant::now() < deadline, "the timer did not fire");
            std::thread::yield_now();
        };
        assert!(!idle);
        // The owner may fire the timer before its task acquires `seen`, if the store is visible sooner, but never later than the turn after. If it fired later than the turn its task acquired `seen`, the task recorded that turn first, and this thread, having acquired `fired` after the owner wrote it, reads the record; with no record, the owner fired before it synchronized.
        let synchronized = *synchronized.lock().unwrap();
        if let Some(synchronized) = synchronized {
            assert!(
                turn <= synchronized.wrapping_add(1),
                "fired at turn {turn}, after the owner synchronized at turn {synchronized}"
            );
        }
        assert!(
            sleep
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_ready()
        );
        stop.store(true, Ordering::Relaxed);
        block_on(busy).unwrap();
        block_on(scheduler.shutdown());
    });
}

// A pass whose first batch is exactly full collects again, and finds that the batch emptied the queue: no deadline is published, so it ends there.
#[test]
fn a_full_batch_that_empties_the_queue_ends_the_pass() {
    test_support::run(|| {
        let scheduler = test_support::scheduler_with_rescue(false);
        let shared = &scheduler.tasks.shared;
        // Hold the only worker, so that only this thread collects expired timers.
        let (gate, started, release) = test_support::Gate::new();
        let task = scheduler
            .spawn(async move {
                gate.wait();
            })
            .unwrap();
        started.recv_timeout(Duration::from_secs(5)).unwrap();
        let probe = Arc::new(Probe::default());
        let waker = Waker::from(Arc::clone(&probe));
        // The batch is full exactly when the buffer's capacity is the batch.
        assert_eq!(buffer().capacity(), BATCH);
        let past = scheduler.now() - Duration::from_secs(10);
        let registrations: Vec<_> = (0..BATCH)
            .map(|_| register(shared, past, waker.clone()).unwrap())
            .collect();
        assert_eq!(expire(shared, 0, &mut buffer(), false), BATCH);
        assert_eq!(probe.0.load(Ordering::SeqCst), BATCH);
        assert_eq!(
            shared.workers[0].timers.deadline.load(Ordering::Relaxed),
            NO_DEADLINE
        );
        drop(registrations);
        drop(release);
        block_on(task).unwrap();
        block_on(scheduler.shutdown());
    });
}
