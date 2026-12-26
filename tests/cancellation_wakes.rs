// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// A signal wakes its waiters after releasing every lock, so a waker may poll or
// drop any wait within `wake`, on the signal that woke it or another. Each test
// runs on a thread with a deadline, so a wake that takes a lock still held by
// the delivery, and hangs, fails the test.

use base_scheduler::{Cancellation, Clock, HeapBufferPool, OperationResult};
use futures_lite::future::block_on;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex, mpsc};
use std::task::{Context, RawWaker, RawWakerVTable, Wake, Waker};
use std::time::{Duration, Instant};

type Waiting<T> = Pin<Box<dyn Future<Output = T> + Send>>;

// A place for a pending future, which a wake takes from.
type Slot<T> = Arc<Mutex<Option<Waiting<T>>>>;

fn slot<T>(future: Option<Waiting<T>>) -> Slot<T> {
    Arc::new(Mutex::new(future))
}

// Run `test` on a thread, failing if it does not return within a minute.
fn within_a_minute(test: impl FnOnce() + Send + 'static) {
    let (sender, receiver) = mpsc::channel();
    let thread = std::thread::spawn(move || {
        test();
        sender.send(()).unwrap();
    });
    match receiver.recv_timeout(Duration::from_secs(60)) {
        Ok(()) => thread.join().unwrap(),
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            std::panic::resume_unwind(thread.join().unwrap_err())
        }
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("a wake hung"),
    }
}

// A waker that runs `code` when first woken.
struct Runs(Mutex<Option<Box<dyn FnOnce() + Send>>>);

impl Wake for Runs {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let code = self.0.lock().unwrap().take();
        if let Some(code) = code {
            code();
        }
    }
}

fn runs(code: impl FnOnce() + Send + 'static) -> Waker {
    Waker::from(Arc::new(Runs(Mutex::new(Some(Box::new(code))))))
}

// Poll `future` once through `waker`, as a task would before waiting.
fn pending<T>(mut future: Waiting<T>, waker: &Waker) -> Waiting<T> {
    assert!(
        future
            .as_mut()
            .poll(&mut Context::from_waker(waker))
            .is_pending()
    );
    future
}

fn cancelled(signal: &Cancellation) -> Waiting<()> {
    let signal = signal.clone();
    Box::pin(async move { signal.cancelled().await })
}

fn stop_requested(signal: &Cancellation) -> Waiting<()> {
    let signal = signal.clone();
    Box::pin(async move { signal.stop_requested().await })
}

// For each wait that registers on a signal's own list, a waker woken by the
// signal drops one such wait and polls another to completion.
#[test]
fn a_wake_can_poll_and_drop_other_waits_on_the_signal_that_woke_it() {
    within_a_minute(|| {
        // The signal, from its root, how the root wakes it, and the wait.
        type Case = (
            fn(&Cancellation) -> Cancellation,
            fn(&Cancellation),
            fn(&Cancellation) -> Waiting<()>,
        );
        let cases: [Case; 4] = [
            (
                Cancellation::child,
                |root| assert!(root.cancel()),
                cancelled,
            ),
            (
                Cancellation::child,
                |root| assert!(root.cancel_by(None)),
                cancelled,
            ),
            (
                Cancellation::child,
                |root| assert!(root.cancel_by(None)),
                stop_requested,
            ),
            (
                Cancellation::deferred_child,
                |root| assert!(root.cancel_by(None)),
                stop_requested,
            ),
        ];
        for (make, wake, wait) in cases {
            let root = Cancellation::new();
            let signal = make(&root);
            let dropped = slot(Some(pending(wait(&signal), Waker::noop())));
            let polled = slot(Some(pending(wait(&signal), Waker::noop())));
            let completed = Arc::new(AtomicBool::new(false));
            let waker = runs({
                let (dropped, polled, completed) =
                    (dropped.clone(), polled.clone(), completed.clone());
                move || {
                    let other = dropped.lock().unwrap().take();
                    drop(other);
                    let mut other = polled.lock().unwrap().take().unwrap();
                    let ready = other
                        .as_mut()
                        .poll(&mut Context::from_waker(Waker::noop()))
                        .is_ready();
                    completed.store(ready, Ordering::SeqCst);
                }
            });
            let woken = pending(wait(&signal), &waker);
            wake(&root);
            assert!(dropped.lock().unwrap().is_none(), "the wake did not run");
            assert!(completed.load(Ordering::SeqCst));
            block_on(woken);
        }
    });
}

// A waker woken by a signal returns a pool's slot, and the pool's wake, within
// the signal's delivery, drops a pending acquisition given the same signal.
#[test]
fn a_pool_wake_within_a_delivery_can_drop_an_acquire_on_the_delivering_signal() {
    within_a_minute(|| {
        fn acquiring(
            pool: &HeapBufferPool,
            cancellation: &Cancellation,
            waker: &Waker,
        ) -> Waiting<bool> {
            let (pool, cancellation) = (pool.clone(), cancellation.clone());
            pending(
                Box::pin(async move { pool.acquire(&cancellation).await.is_ok() }),
                waker,
            )
        }
        let pool = HeapBufferPool::new(1, 8).unwrap();
        let held = Arc::new(Mutex::new(pool.try_acquire()));
        let signal = Cancellation::new();
        // The first acquisition, which the returned slot wakes, drops the
        // second, which waits on the signal as well as the pool.
        let other = slot(None);
        let first = acquiring(
            &pool,
            &Cancellation::never(),
            &runs({
                let other = other.clone();
                move || {
                    let other = other.lock().unwrap().take();
                    drop(other);
                }
            }),
        );
        *other.lock().unwrap() = Some(acquiring(&pool, &signal, Waker::noop()));
        let woken = pending(
            cancelled(&signal),
            &runs({
                let held = held.clone();
                move || {
                    let lease = held.lock().unwrap().take();
                    drop(lease);
                }
            }),
        );
        signal.cancel();
        assert!(held.lock().unwrap().is_none(), "the slot was not returned");
        assert!(
            other.lock().unwrap().is_none(),
            "the pool's wake did not run"
        );
        assert!(block_on(first));
        block_on(woken);
    });
}

// Two threads deliver two signals at once, and each delivery's wake, while the
// other's is under way, drops a wait on the other signal.
#[test]
fn two_threads_delivering_two_signals_can_each_drop_a_wait_on_the_other() {
    within_a_minute(|| {
        let signals = [Cancellation::new(), Cancellation::new()];
        let both = Arc::new(Barrier::new(2));
        // On each signal, a wait that the other signal's wake drops.
        let others = [
            slot(Some(pending(cancelled(&signals[0]), Waker::noop()))),
            slot(Some(pending(cancelled(&signals[1]), Waker::noop()))),
        ];
        let woken: Vec<_> = (0..2)
            .map(|index| {
                let (both, other) = (both.clone(), others[1 - index].clone());
                let waker = runs(move || {
                    both.wait();
                    let other = other.lock().unwrap().take();
                    drop(other);
                });
                pending(cancelled(&signals[index]), &waker)
            })
            .collect();
        std::thread::scope(|scope| {
            for signal in &signals {
                scope.spawn(move || assert!(signal.cancel()));
            }
        });
        assert!(others.iter().all(|other| other.lock().unwrap().is_none()));
        woken.into_iter().for_each(block_on);
    });
}

// A clock whose sleeps never end; `enforce_deadline` sleeps only with a deadline.
struct Unused;

impl Clock for Unused {
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn sleep_until(
        &self,
        _: Instant,
        _: &Cancellation,
    ) -> impl Future<Output = OperationResult<()>> + Send {
        std::future::pending()
    }
}

// A waker that drops a pending future when woken or when its last clone is dropped.
struct DropsWhenDropped(Mutex<Option<Waiting<()>>>);

impl Wake for DropsWhenDropped {
    fn wake(self: Arc<Self>) {
        drop(self.0.lock().unwrap().take());
    }
}

impl Drop for DropsWhenDropped {
    fn drop(&mut self) {
        drop(self.0.lock().unwrap().take());
    }
}

// An `enforce_deadline` call polled through another waker drops the waker it
// replaces, which drops a deferred child's `stop_requested` wait: the call's
// registration and the wait's list have separate locks.
#[test]
fn an_enforcer_waker_dropped_when_replaced_can_drop_a_stop_wait() {
    within_a_minute(|| {
        let root = Cancellation::new();
        let deferred = root.deferred_child();
        let waiting = pending(stop_requested(&deferred), Waker::noop());
        let mut enforcing: Waiting<()> = {
            let deferred = deferred.clone();
            Box::pin(async move { deferred.enforce_deadline(&Unused).await })
        };
        let dropping = Waker::from(Arc::new(DropsWhenDropped(Mutex::new(Some(waiting)))));
        enforcing = pending(enforcing, &dropping);
        drop(dropping);
        drop(pending(enforcing, Waker::noop()));
    });
}

// A waker cloned under a watch's lock, as its first wait registers, lets another
// thread cancel the signal, then drops a plain wait on it: the cancelling thread
// releases the signal's list before it takes the watch's wakers.
#[test]
fn a_watch_waker_clone_can_drop_a_wait_while_another_thread_cancels() {
    struct Hook {
        cancel: Mutex<Option<mpsc::Sender<()>>>,
        waiting: Mutex<Option<Waiting<()>>>,
    }
    static HOOK: Mutex<Option<Arc<Hook>>> = Mutex::new(None);
    unsafe fn clone(_: *const ()) -> RawWaker {
        let hook = HOOK.lock().unwrap().clone().unwrap();
        if let Some(cancel) = hook.cancel.lock().unwrap().take() {
            cancel.send(()).unwrap();
            // Long enough for the cancel to reach the watch's lock, if the test
            // is to show anything; never long enough to fail it.
            std::thread::sleep(Duration::from_millis(100));
            drop(hook.waiting.lock().unwrap().take());
        }
        RawWaker::new(std::ptr::null(), &VTABLE)
    }
    unsafe fn ignore(_: *const ()) {}
    static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, ignore, ignore, ignore);
    within_a_minute(|| {
        let signal = Cancellation::new();
        let (cancel, cancelling) = mpsc::channel();
        *HOOK.lock().unwrap() = Some(Arc::new(Hook {
            cancel: Mutex::new(Some(cancel)),
            waiting: Mutex::new(Some(pending(cancelled(&signal), Waker::noop()))),
        }));
        let watched = signal.watch();
        let canceller = std::thread::spawn(move || {
            cancelling.recv().unwrap();
            signal.cancel();
        });
        // SAFETY: The vtable's functions ignore the data.
        let waker = unsafe { Waker::new(std::ptr::null(), &VTABLE) };
        let _ = watched.poll_watched(&mut Context::from_waker(&waker));
        canceller.join().unwrap();
        assert!(
            HOOK.lock()
                .unwrap()
                .take()
                .unwrap()
                .waiting
                .lock()
                .unwrap()
                .is_none()
        );
    });
}

// Counts its wakes.
struct Counting(AtomicUsize);

impl Wake for Counting {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

struct Panicking;

impl Wake for Panicking {
    fn wake(self: Arc<Self>) {
        panic!("the waker woke");
    }
}

// A waker that panics while a stop is delivered, the first of more waits than a
// notification takes at a time, still has the waits taken with it woken, and
// forcing the signal then wakes the waits behind them and its watch, which the
// panic left.
#[test]
fn a_waker_panicking_during_a_stop_leaves_the_rest_woken_or_listed() {
    let root = Cancellation::new();
    let counts: Vec<_> = (0..70)
        .map(|_| Arc::new(Counting(AtomicUsize::new(0))))
        .collect();
    let mut waits = vec![pending(cancelled(&root), &Waker::from(Arc::new(Panicking)))];
    for count in &counts[1..] {
        waits.push(pending(cancelled(&root), &Waker::from(count.clone())));
    }
    let watched = root.watch();
    let watch = Arc::new(Counting(AtomicUsize::new(0)));
    let watching: Waiting<()> = Box::pin(async move { watched.cancelled().await });
    let _watching = pending(watching, &Waker::from(watch.clone()));
    let stop = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| root.cancel_by(None)));
    assert!(stop.is_err());
    let wakes = |count: &Counting| count.0.load(Ordering::SeqCst);
    let woken = counts[1..].iter().filter(|count| wakes(count) == 1).count();
    // Its batch, but not every wait.
    assert!((1..counts.len() - 1).contains(&woken), "{woken} woken");
    assert_eq!(wakes(&watch), 0);
    root.cancel();
    assert!(counts[1..].iter().all(|count| wakes(count) == 1));
    assert_eq!(wakes(&watch), 1);
}

// Records the order of its wakes.
struct Ordered(usize, Arc<Mutex<Vec<usize>>>);

impl Wake for Ordered {
    fn wake(self: Arc<Self>) {
        self.1.lock().unwrap().push(self.0);
    }
}

// A signal wakes its waits in the order they started waiting, however many.
#[test]
fn a_signal_wakes_its_waits_in_the_order_they_waited() {
    let root = Cancellation::new();
    let woken = Arc::new(Mutex::new(Vec::new()));
    let waits: Vec<_> = (0..100)
        .map(|index| {
            let waker = Waker::from(Arc::new(Ordered(index, woken.clone())));
            pending(cancelled(&root), &waker)
        })
        .collect();
    root.cancel();
    assert_eq!(*woken.lock().unwrap(), (0..100).collect::<Vec<_>>());
    drop(waits);
}
