// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// A signal wakes its waiters after releasing every lock, so a waker may poll or
// drop any wait within `wake`, on the signal that woke it or another. Each test
// runs on a thread with a deadline, so a wake that takes a lock still held by
// the delivery, and hangs, fails the test.

use base_scheduler::{Cancellation, HeapBufferPool};
use futures_lite::future::block_on;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier, Mutex, mpsc};
use std::task::{Context, Wake, Waker};
use std::time::Duration;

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
