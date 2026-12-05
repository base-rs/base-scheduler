// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_scheduler::{Cancellation, Clock, OperationResult, defer_cancel};
use futures_lite::future::block_on;
use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

#[derive(Default)]
struct WakeCounter(AtomicUsize);

impl Wake for WakeCounter {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn counter() -> (Arc<WakeCounter>, Waker) {
    let counter = Arc::new(WakeCounter::default());
    let waker = Waker::from(Arc::clone(&counter));
    (counter, waker)
}

fn poll<F: Future>(future: Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(waker))
}

fn wakes(counter: &WakeCounter) -> usize {
    counter.0.load(Ordering::SeqCst)
}

// A clock whose time moves only when a test advances it.
struct ManualClock {
    state: Mutex<(Instant, Vec<Waker>)>,
}

impl ManualClock {
    fn new(now: Instant) -> Self {
        Self {
            state: Mutex::new((now, Vec::new())),
        }
    }

    fn advance_to(&self, now: Instant) {
        let wakers = {
            let mut state = self.state.lock().unwrap();
            state.0 = now;
            std::mem::take(&mut state.1)
        };
        wakers.into_iter().for_each(Waker::wake);
    }
}

impl Clock for ManualClock {
    fn now(&self) -> Instant {
        self.state.lock().unwrap().0
    }

    async fn sleep_until(
        &self,
        deadline: Instant,
        cancellation: &Cancellation,
    ) -> OperationResult<()> {
        cancellation.check()?;
        poll_fn(|context| {
            let mut state = self.state.lock().unwrap();
            if state.0 >= deadline {
                Poll::Ready(Ok(()))
            } else {
                state.1.push(context.waker().clone());
                Poll::Pending
            }
        })
        .await
    }
}

#[test]
fn a_stop_reaches_ordinary_descendants_and_forcing_reaches_deferred_ones() {
    let root = Cancellation::new();
    let child = root.child();
    let grandchild = child.child();
    let deferred = child.deferred_child();
    let under_deferred = deferred.child();
    let deadline = Instant::now() + Duration::from_secs(30);

    assert!(root.cancel_by(Some(deadline)));
    for signal in [&root, &child, &grandchild] {
        assert!(signal.is_cancelled());
        assert_eq!(signal.deadline(), Some(deadline));
    }
    assert!(!deferred.is_cancelled());
    assert!(!under_deferred.is_cancelled());
    assert_eq!(deferred.deadline(), None);

    assert!(root.cancel());
    for signal in [&root, &child, &grandchild, &deferred, &under_deferred] {
        assert!(signal.is_cancelled());
    }
}

#[test]
fn children_made_after_a_stop_follow_it_and_after_forcing_start_cancelled() {
    let root = Cancellation::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    root.cancel_by(Some(deadline));

    let child = root.child();
    assert!(child.is_cancelled());
    assert_eq!(child.deadline(), Some(deadline));
    let deferred = root.deferred_child();
    assert!(!deferred.is_cancelled());

    // Children made during a stop are still reached by forcing.
    assert!(root.cancel());
    assert!(child.is_cancelled());
    assert!(deferred.is_cancelled());

    assert!(root.child().is_cancelled());
    assert!(root.deferred_child().is_cancelled());
}

#[test]
fn a_deferred_child_stops_and_cancels_when_asked_itself() {
    let root = Cancellation::new();
    let deferred = root.deferred_child();
    let below = deferred.child();
    let deadline = Instant::now();

    assert!(deferred.cancel_by(Some(deadline)));
    assert!(deferred.is_cancelled());
    assert!(below.is_cancelled());
    assert_eq!(below.deadline(), Some(deadline));
    assert!(!root.is_cancelled());

    let other = root.deferred_child();
    assert!(other.cancel());
    assert!(other.is_cancelled());
    assert!(!root.is_cancelled());
}

#[test]
fn deadlines_only_move_earlier_and_descendants_keep_earlier_ones() {
    let now = Instant::now();
    let root = Cancellation::new();
    let child = root.child();
    let early = root.child();

    assert!(early.cancel_by(Some(now + Duration::from_secs(1))));
    assert!(root.cancel_by(None));
    assert_eq!(root.deadline(), None);
    assert_eq!(child.deadline(), None);
    assert_eq!(early.deadline(), Some(now + Duration::from_secs(1)));

    // A deadline replaces none, an earlier one replaces a later one, and nothing else changes it.
    assert!(root.cancel_by(Some(now + Duration::from_secs(10))));
    assert_eq!(child.deadline(), Some(now + Duration::from_secs(10)));
    assert_eq!(early.deadline(), Some(now + Duration::from_secs(1)));
    assert!(!root.cancel_by(Some(now + Duration::from_secs(20))));
    assert!(!root.cancel_by(None));
    assert!(root.cancel_by(Some(now + Duration::from_secs(5))));
    assert_eq!(root.deadline(), Some(now + Duration::from_secs(5)));
    assert_eq!(child.deadline(), Some(now + Duration::from_secs(5)));
    assert_eq!(early.deadline(), Some(now + Duration::from_secs(1)));
}

#[test]
fn cancel_escalates_a_stop_once_and_a_cancelled_signal_ignores_requests() {
    let signal = Cancellation::new();
    assert!(signal.cancel_by(None));
    assert!(!signal.cancel_by(None));
    assert!(signal.cancel());
    assert!(!signal.cancel());
    assert!(!signal.cancel_by(Some(Instant::now())));

    let direct = Cancellation::new();
    assert!(direct.cancel());
    assert!(!direct.cancel_by(None));
    assert_eq!(direct.deadline(), None);
}

#[test]
fn never_cannot_stop_and_its_deferred_children_are_independent() {
    let never = Cancellation::never();
    assert!(!never.cancel_by(Some(Instant::now())));
    assert_eq!(never.deadline(), None);
    let deferred = never.deferred_child();
    assert!(deferred.cancel_by(None));
    assert!(deferred.is_cancelled());

    let (_, waker) = counter();
    let mut stop = pin!(never.stop_requested());
    assert!(poll(stop.as_mut(), &waker).is_pending());
    let clock = ManualClock::new(Instant::now());
    let mut enforce = pin!(never.enforce_deadline(&clock));
    assert!(poll(enforce.as_mut(), &waker).is_pending());
}

#[test]
fn a_stop_wakes_plain_and_watched_waits_on_ordinary_signals_only() {
    let root = Cancellation::new();
    let child = root.child();
    let watched = child.watch();
    let deferred = root.deferred_child();
    let deferred_watched = deferred.watch();

    let (plain_count, plain_waker) = counter();
    let (watch_count, watch_waker) = counter();
    let (deferred_count, deferred_waker) = counter();
    let (deferred_watch_count, deferred_watch_waker) = counter();
    let mut plain = pin!(child.cancelled());
    let mut watch = pin!(watched.cancelled());
    let mut deferred_wait = pin!(deferred.cancelled());
    let mut deferred_watch_wait = pin!(deferred_watched.cancelled());
    assert!(poll(plain.as_mut(), &plain_waker).is_pending());
    assert!(poll(watch.as_mut(), &watch_waker).is_pending());
    assert!(poll(deferred_wait.as_mut(), &deferred_waker).is_pending());
    assert!(poll(deferred_watch_wait.as_mut(), &deferred_watch_waker).is_pending());

    root.cancel_by(None);
    assert_eq!(wakes(&plain_count), 1);
    assert_eq!(wakes(&watch_count), 1);
    assert!(poll(plain.as_mut(), &plain_waker).is_ready());
    assert!(poll(watch.as_mut(), &watch_waker).is_ready());
    assert_eq!(wakes(&deferred_count), 0);
    assert_eq!(wakes(&deferred_watch_count), 0);
    assert!(poll(deferred_wait.as_mut(), &deferred_waker).is_pending());
    assert!(poll(deferred_watch_wait.as_mut(), &deferred_watch_waker).is_pending());

    root.cancel();
    assert_eq!(wakes(&deferred_count), 1);
    assert_eq!(wakes(&deferred_watch_count), 1);
    assert!(poll(deferred_wait.as_mut(), &deferred_waker).is_ready());
    assert!(poll(deferred_watch_wait.as_mut(), &deferred_watch_waker).is_ready());
}

#[test]
fn deferred_work_observes_an_ancestors_stop_without_following_it() {
    let root = Cancellation::new();
    let stop = root.child();
    let io = stop.deferred_child();
    let nested = io.deferred_child();
    let ordinary_below = io.child();

    let (io_count, io_waker) = counter();
    let (nested_count, nested_waker) = counter();
    let (below_count, below_waker) = counter();
    let mut io_wait = pin!(io.stop_requested());
    let mut nested_wait = pin!(nested.stop_requested());
    let mut below_wait = pin!(ordinary_below.stop_requested());
    assert!(poll(io_wait.as_mut(), &io_waker).is_pending());
    assert!(poll(nested_wait.as_mut(), &nested_waker).is_pending());
    assert!(poll(below_wait.as_mut(), &below_waker).is_pending());

    root.cancel_by(None);
    assert_eq!(wakes(&io_count), 1);
    assert_eq!(wakes(&nested_count), 1);
    assert!(poll(io_wait.as_mut(), &io_waker).is_ready());
    assert!(poll(nested_wait.as_mut(), &nested_waker).is_ready());
    assert!(!io.is_cancelled());
    assert!(!nested.is_cancelled());
    // An ordinary child of deferred work follows that work, not the stop it defers.
    assert_eq!(wakes(&below_count), 0);
    assert!(poll(below_wait.as_mut(), &below_waker).is_pending());

    // Waits that start after the stop are ready at once.
    let (_, waker) = counter();
    assert!(poll(pin!(io.stop_requested()), &waker).is_ready());
    assert!(poll(pin!(root.deferred_child().stop_requested()), &waker).is_ready());

    root.cancel();
    assert!(poll(below_wait.as_mut(), &below_waker).is_ready());
}

#[test]
fn a_deferred_childs_own_stop_and_forcing_complete_its_stop_wait() {
    let (_, waker) = counter();
    let root = Cancellation::new();
    let stopped = root.deferred_child();
    let mut wait = pin!(stopped.stop_requested());
    assert!(poll(wait.as_mut(), &waker).is_pending());
    stopped.cancel_by(None);
    assert!(poll(wait.as_mut(), &waker).is_ready());

    let forced = root.deferred_child();
    let mut wait = pin!(forced.stop_requested());
    assert!(poll(wait.as_mut(), &waker).is_pending());
    root.cancel();
    assert!(poll(wait.as_mut(), &waker).is_ready());
}

#[test]
fn a_stop_racing_a_deferred_wait_on_another_thread_is_observed() {
    for _ in 0..200 {
        let root = Cancellation::new();
        let io = root.child().deferred_child();
        let barrier = Arc::new(Barrier::new(2));
        let stopper = {
            let root = root.clone();
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                root.cancel_by(None);
            })
        };
        barrier.wait();
        block_on(io.stop_requested());
        stopper.join().unwrap();
        assert!(!io.is_cancelled());
    }
}

#[test]
fn defer_cancel_notifies_deferred_work_when_a_stop_is_requested() {
    let root = Cancellation::new();
    let io = root.child().deferred_child();
    let notified = AtomicUsize::new(0);
    let (_, waker) = counter();
    let mut wrapped = pin!(defer_cancel(
        &io,
        poll_fn(|_| {
            if io.is_cancelled() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }),
        || {
            notified.fetch_add(1, Ordering::SeqCst);
        },
    ));
    assert!(poll(wrapped.as_mut(), &waker).is_pending());
    root.cancel_by(None);
    assert!(poll(wrapped.as_mut(), &waker).is_pending());
    assert_eq!(notified.load(Ordering::SeqCst), 1);
    root.cancel();
    assert!(poll(wrapped.as_mut(), &waker).is_ready());
    assert_eq!(notified.load(Ordering::SeqCst), 1);
}

#[test]
fn enforce_deadline_forces_the_stop_at_its_deadline() {
    let start = Instant::now();
    let clock = ManualClock::new(start);
    let server = Cancellation::new();
    let connections = server.child();
    let io = connections.deferred_child();
    let (count, waker) = counter();
    let mut enforce = pin!(connections.enforce_deadline(&clock));

    // Without a stop, and then with a stop but no deadline, it waits.
    assert!(poll(enforce.as_mut(), &waker).is_pending());
    server.cancel_by(None);
    assert!(wakes(&count) >= 1);
    assert!(poll(enforce.as_mut(), &waker).is_pending());

    server.cancel_by(Some(start + Duration::from_secs(30)));
    assert!(poll(enforce.as_mut(), &waker).is_pending());
    clock.advance_to(start + Duration::from_secs(29));
    assert!(poll(enforce.as_mut(), &waker).is_pending());
    assert!(!io.is_cancelled());

    clock.advance_to(start + Duration::from_secs(30));
    assert!(poll(enforce.as_mut(), &waker).is_ready());
    assert!(io.is_cancelled());
    // The owner forced its own signal, not the one above it.
    assert!(!server.cancel_by(None));
    assert!(server.cancel());
}

#[test]
fn enforce_deadline_waits_for_an_earlier_deadline_when_it_moves() {
    let start = Instant::now();
    let clock = ManualClock::new(start);
    let signal = Cancellation::new();
    let (_, waker) = counter();
    signal.cancel_by(Some(start + Duration::from_secs(30)));
    let mut enforce = pin!(signal.enforce_deadline(&clock));
    assert!(poll(enforce.as_mut(), &waker).is_pending());

    signal.cancel_by(Some(start + Duration::from_secs(5)));
    clock.advance_to(start + Duration::from_secs(5));
    assert!(poll(enforce.as_mut(), &waker).is_ready());
    assert!(!signal.cancel());
}

#[test]
fn enforce_deadline_returns_when_someone_else_forces_the_signal() {
    let clock = ManualClock::new(Instant::now());
    let signal = Cancellation::new();
    let (count, waker) = counter();
    let mut enforce = pin!(signal.enforce_deadline(&clock));
    assert!(poll(enforce.as_mut(), &waker).is_pending());
    signal.cancel();
    assert_eq!(wakes(&count), 1);
    assert!(poll(enforce.as_mut(), &waker).is_ready());

    // An already-forced signal returns at once.
    assert!(poll(pin!(signal.enforce_deadline(&clock)), &waker).is_ready());
}

#[test]
fn enforce_deadline_forces_at_once_when_its_clock_fails() {
    struct ClosedClock;
    impl Clock for ClosedClock {
        fn now(&self) -> Instant {
            Instant::now()
        }

        async fn sleep_until(&self, _: Instant, _: &Cancellation) -> OperationResult<()> {
            Err(std::io::Error::other("scheduler closed").into())
        }
    }

    let signal = Cancellation::new();
    signal.cancel_by(Some(Instant::now() + Duration::from_secs(3600)));
    block_on(signal.enforce_deadline(&ClosedClock));
    assert!(!signal.cancel());
}

#[test]
fn a_stop_racing_ordinary_and_watched_waits_on_another_thread_is_observed() {
    for _ in 0..200 {
        let root = Cancellation::new();
        let plain = root.child();
        let watched = root.child().watch();
        let barrier = Arc::new(Barrier::new(2));
        let stopper = {
            let root = root.clone();
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                root.cancel_by(Some(Instant::now()));
            })
        };
        barrier.wait();
        block_on(plain.cancelled());
        block_on(watched.cancelled());
        stopper.join().unwrap();
    }
}

// A waker that runs token operations when woken, as a waker may re-enter the signal.
struct Reentrant(Cancellation, AtomicUsize);

impl Wake for Reentrant {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.1.fetch_add(1, Ordering::SeqCst);
        let child = self.0.child();
        let deferred = self.0.deferred_child();
        child.cancel_by(Some(Instant::now()));
        deferred.cancel();
        self.0.cancel_by(Some(Instant::now()));
        self.0.cancel();
    }
}

#[test]
fn wakers_can_reenter_token_operations_during_a_stop_and_its_escalation() {
    let root = Cancellation::new();
    let child = root.child();
    let io = root.deferred_child();
    let reentrant = Arc::new(Reentrant(root.clone(), AtomicUsize::new(0)));
    let waker = Waker::from(Arc::clone(&reentrant));
    let mut stop = pin!(child.cancelled());
    let mut force = pin!(io.cancelled());
    assert!(poll(stop.as_mut(), &waker).is_pending());
    assert!(poll(force.as_mut(), &waker).is_pending());

    // The stop wakes the first wait, whose waker forces the family from inside the wake.
    assert!(root.cancel_by(None));
    assert!(reentrant.1.load(Ordering::SeqCst) >= 2);
    assert!(io.is_cancelled());
    assert!(!root.cancel());
}

#[test]
fn a_child_made_during_a_stop_follows_its_deadline_moving_earlier() {
    let now = Instant::now();
    let root = Cancellation::new();
    root.cancel_by(Some(now + Duration::from_secs(30)));
    let child = root.child();
    let grandchild = child.child();
    assert!(root.cancel_by(Some(now + Duration::from_secs(5))));
    assert_eq!(child.deadline(), Some(now + Duration::from_secs(5)));
    assert_eq!(grandchild.deadline(), Some(now + Duration::from_secs(5)));
}

#[test]
fn a_child_stopping_by_its_parent_can_still_be_forced_alone() {
    let root = Cancellation::new();
    let child = root.child();
    let io = child.deferred_child();
    root.cancel_by(None);
    assert!(child.cancel());
    assert!(io.is_cancelled());
    assert!(!child.cancel());
    // The parent is still only stopping.
    assert!(root.cancel());
}

#[test]
fn a_stop_does_not_reach_deferred_work_below_an_ordinary_child_of_deferred_work() {
    let (_, waker) = counter();
    let root = Cancellation::new();
    let outer = root.deferred_child();
    let middle = outer.child();
    let inner = middle.deferred_child();
    let mut inner_wait = pin!(inner.stop_requested());
    assert!(poll(inner_wait.as_mut(), &waker).is_pending());

    root.cancel_by(None);
    assert!(poll(pin!(outer.stop_requested()), &waker).is_ready());
    assert!(poll(inner_wait.as_mut(), &waker).is_pending());

    // A stop of the ordinary child it defers does reach it.
    middle.cancel_by(None);
    assert!(poll(inner_wait.as_mut(), &waker).is_ready());
    assert!(!inner.is_cancelled());
}

#[test]
fn enforce_deadline_forces_at_an_earlier_deadline_before_the_old_one() {
    let start = Instant::now();
    let clock = ManualClock::new(start);
    let signal = Cancellation::new();
    let (_, waker) = counter();
    signal.cancel_by(Some(start + Duration::from_secs(30)));
    let mut enforce = pin!(signal.enforce_deadline(&clock));
    assert!(poll(enforce.as_mut(), &waker).is_pending());
    signal.cancel_by(Some(start + Duration::from_secs(5)));
    assert!(poll(enforce.as_mut(), &waker).is_pending());
    clock.advance_to(start + Duration::from_secs(10));
    assert!(poll(enforce.as_mut(), &waker).is_ready());
    assert!(!signal.cancel());
}

#[test]
fn enforce_deadline_on_a_deferred_child_ignores_an_ancestors_deadline_until_forced() {
    let start = Instant::now();
    let clock = ManualClock::new(start);
    let root = Cancellation::new();
    let io = root.deferred_child();
    let (_, waker) = counter();
    let mut enforce = pin!(io.enforce_deadline(&clock));
    root.cancel_by(Some(start + Duration::from_secs(1)));
    clock.advance_to(start + Duration::from_secs(2));
    assert!(poll(enforce.as_mut(), &waker).is_pending());
    assert!(!io.is_cancelled());
    root.cancel();
    assert!(poll(enforce.as_mut(), &waker).is_ready());
}

// A waker that forces a signal when woken.
struct ForceOnWake(Mutex<Option<Cancellation>>);

impl Wake for ForceOnWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if let Some(signal) = self.0.lock().unwrap().take() {
            signal.cancel();
        }
    }
}

#[test]
fn an_enforcer_woken_when_a_stale_wait_is_dropped_can_force_its_signal() {
    let signal = Cancellation::new();
    // Cancelled only when the stop is forced.
    let forced = signal.deferred_child();
    let clock = ManualClock::new(Instant::now());
    let (_, waker) = counter();
    // A wait notified by the stop and then dropped without being polled again.
    let mut stale = Box::pin(signal.cancelled());
    assert!(poll(stale.as_mut(), &waker).is_pending());
    signal.cancel_by(Some(Instant::now() + Duration::from_secs(3600)));
    let forcing = Waker::from(Arc::new(ForceOnWake(Mutex::new(Some(signal.clone())))));
    let mut enforce = pin!(signal.enforce_deadline(&clock));
    assert!(poll(enforce.as_mut(), &forcing).is_pending());
    drop(stale);
    assert!(!forced.is_cancelled());
    // A later deadline change wakes the enforcer, whose waker forces the signal.
    signal.cancel_by(Some(Instant::now()));
    assert!(forced.is_cancelled());
    assert!(poll(enforce.as_mut(), &waker).is_ready());
}

struct CancelOnDrop(Cancellation);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        let child = self.0.child();
        self.0.cancel_by(None);
        assert!(self.0.cancel());
        assert!(child.is_cancelled());
    }
}

thread_local! {
    static CANCEL_AT_EXIT: std::cell::RefCell<Option<CancelOnDrop>> = const { std::cell::RefCell::new(None) };
}

#[test]
fn signals_can_be_stopped_and_forced_by_thread_local_destructors() {
    std::thread::spawn(|| {
        let signal = Cancellation::new();
        // Registered before delivery's own thread-local, so destroyed after it.
        CANCEL_AT_EXIT.with(|slot| *slot.borrow_mut() = Some(CancelOnDrop(signal)));
        Cancellation::new().cancel();
    })
    .join()
    .unwrap();
}

#[test]
fn enforce_deadline_releases_its_waker_when_dropped_or_already_cancelled() {
    let clock = ManualClock::new(Instant::now());
    let signal = Cancellation::new();
    let (count, waker) = counter();
    for _ in 0..16 {
        let mut enforce = pin!(signal.enforce_deadline(&clock));
        assert!(poll(enforce.as_mut(), &waker).is_pending());
        assert!(poll(enforce.as_mut(), &waker).is_pending());
    }
    // Only this test's own handle remains: every dropped call released its clone.
    assert_eq!(Arc::strong_count(&count), 2);

    signal.cancel();
    assert!(poll(pin!(signal.enforce_deadline(&clock)), &waker).is_ready());
    assert_eq!(Arc::strong_count(&count), 2);
}
