// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use std::{
    cell::RefCell,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc, Mutex,
        mpsc::{self, RecvTimeoutError},
    },
    time::{Duration, Instant},
};

// Turns a hang into a failure: a test fails once it has made no progress for this long (`step`, `retry`). It bounds the
// wait for one step, not the whole test, so a test that keeps making progress on a loaded host is not failed for being
// slow; and it bounds no expected speed, so it is far longer than any step needs.
const WATCHDOG: Duration = Duration::from_secs(15);

// The step a test under `run` last named; when it last made progress; how many retries it is inside, and the outermost one's label.
struct Progress {
    step: String,
    at: Instant,
    retrying: usize,
    retry: Option<String>,
}

thread_local! {
    // The progress of the test running under `run` on this thread.
    static STEP: RefCell<Option<Arc<Mutex<Progress>>>> = const { RefCell::new(None) };
}

pub(crate) fn run(test: impl FnOnce() + Send + 'static) {
    let step = Arc::new(Mutex::new(Progress {
        step: String::from("starting"),
        at: Instant::now(),
        retrying: 0,
        retry: None,
    }));
    let current = Arc::clone(&step);
    let (done, completion) = mpsc::channel();
    std::thread::spawn(move || {
        STEP.set(Some(current));
        let _ = done.send(catch_unwind(AssertUnwindSafe(test)));
    });
    watch(&completion, &step, WATCHDOG);
}

// Wait for the test's outcome, naming its last step, and its retry if any, if it makes no progress for `watchdog` first.
fn watch(
    completion: &mpsc::Receiver<std::thread::Result<()>>,
    progress: &Mutex<Progress>,
    watchdog: Duration,
) {
    loop {
        let since = progress.lock().unwrap().at.elapsed();
        match completion.recv_timeout(watchdog.saturating_sub(since)) {
            Ok(result) => {
                if let Err(payload) = result {
                    std::panic::resume_unwind(payload);
                }
                return;
            }
            Err(RecvTimeoutError::Timeout) => {
                // Released before the panic, so that the test thread, which goes on running, finds the lock unpoisoned.
                let expired = {
                    let progress = progress.lock().unwrap();
                    (progress.at.elapsed() >= watchdog).then(|| match &progress.retry {
                        Some(retry) => format!("{}, in a retry: {retry}", progress.step),
                        None => progress.step.clone(),
                    })
                };
                if let Some(step) = expired {
                    panic!(
                        "native test watchdog expired: no progress for {watchdog:?} while {step}"
                    );
                }
            }
            Err(RecvTimeoutError::Disconnected) => {
                unreachable!("`run` sends the test's outcome before its thread exits")
            }
        }
    }
}

/// Name what the test running under `run` on this thread is about to wait for, so that a hang reaching the watchdog reports where it stopped. Naming a step is progress, outside a `retry`: the watchdog counts from the latest.
pub(crate) fn step(label: impl Into<String>) {
    progress(|progress| {
        progress.step = label.into();
        if progress.retrying == 0 {
            progress.at = Instant::now();
        }
    });
}

/// Start a retry that repeats until an attempt succeeds, however many that takes, naming `label` as its step. The steps its attempts name still say where a hang stopped, but are not progress: the watchdog bounds the whole retry from its start, so a retry that never succeeds fails.
pub(crate) fn retry(label: impl Into<String>) -> Retry {
    let label = label.into();
    step(label.clone());
    progress(|progress| {
        progress.retrying += 1;
        progress.retry.get_or_insert(label);
    });
    Retry(())
}
/// A retry under way, which ends when dropped.
pub(crate) struct Retry(());
impl Drop for Retry {
    fn drop(&mut self) {
        progress(|progress| {
            progress.retrying -= 1;
            if progress.retrying == 0 {
                progress.retry = None;
            }
        });
    }
}

fn progress(update: impl FnOnce(&mut Progress)) {
    STEP.with_borrow(|step| {
        update(
            &mut step
                .as_ref()
                .expect("steps are named by a test running under `run`")
                .lock()
                .unwrap(),
        )
    });
}
pub(crate) fn scheduler() -> crate::NativeScheduler {
    scheduler_with_rescue(true)
}
// Without stall rescue, a test that blocks the only worker controls when its timers are collected.
pub(crate) fn scheduler_with_rescue(stall_rescue: bool) -> crate::NativeScheduler {
    crate::NativeScheduler::with_options(crate::NativeOptions {
        worker_count: 1,
        blocking_operation_thread_count: 4,
        stall_rescue,
        ..Default::default()
    })
    .unwrap()
}
// Four workers under exclusive placement, for the conformance suites: tasks spread over the workers, and none taken by another.
pub(crate) fn exclusive_scheduler() -> crate::NativeScheduler {
    crate::NativeScheduler::with_options(crate::NativeOptions {
        worker_count: 4,
        blocking_operation_thread_count: 4,
        placement: crate::TaskPlacement::Exclusive,
        ..Default::default()
    })
    .unwrap()
}

pub(crate) struct Gate {
    entered: mpsc::Sender<()>,
    released: std::sync::Mutex<mpsc::Receiver<()>>,
}
pub(crate) struct Release(mpsc::Sender<()>);
impl Drop for Release {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}
impl Gate {
    pub(crate) fn new() -> (std::sync::Arc<Self>, mpsc::Receiver<()>, Release) {
        let (entered, started) = mpsc::channel();
        let (release, released) = mpsc::channel();
        (
            std::sync::Arc::new(Self {
                entered,
                released: std::sync::Mutex::new(released),
            }),
            started,
            Release(release),
        )
    }
    pub(crate) fn wait(&self) {
        self.entered.send(()).unwrap();
        self.released
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(10))
            .expect("native operation gate deadline exceeded");
    }
}

#[test]
fn watchdog_propagates_assertion_panics() {
    assert!(catch_unwind(|| run(|| panic!("test assertion"))).is_err());
}

#[test]
fn watchdog_names_the_step_a_hung_test_reached() {
    let (outcome, completion) = mpsc::channel();
    let last = Mutex::new(Progress {
        step: String::from("waiting for a release"),
        at: Instant::now(),
        retrying: 0,
        retry: None,
    });
    let payload = catch_unwind(AssertUnwindSafe(|| {
        watch(&completion, &last, Duration::ZERO)
    }))
    .unwrap_err();
    let message = payload.downcast_ref::<String>().unwrap();
    assert!(
        message.ends_with("while waiting for a release"),
        "{message}"
    );
    // Within a retry it names the retry as well.
    let retrying = Mutex::new(Progress {
        step: String::from("an attempt"),
        at: Instant::now(),
        retrying: 1,
        retry: Some(String::from("retrying")),
    });
    let payload = catch_unwind(AssertUnwindSafe(|| {
        watch(&completion, &retrying, Duration::ZERO)
    }))
    .unwrap_err();
    drop(outcome);
    let message = payload.downcast_ref::<String>().unwrap();
    assert!(
        message.ends_with("while an attempt, in a retry: retrying"),
        "{message}"
    );
    // The watchdog releases the lock before it panics, so the test thread, which goes on running, can still name steps.
    assert!(!last.is_poisoned() && !retrying.is_poisoned());
    // Steps name what the test thread under `run` waits for, and when.
    run(|| {
        let before = Instant::now();
        step("checking a step");
        STEP.with_borrow(|step| {
            let progress = step.as_ref().unwrap().lock().unwrap();
            assert_eq!(progress.step, "checking a step");
            assert!(progress.at >= before);
        });
    });
}

#[test]
fn watchdog_outlasts_its_length_while_a_test_makes_progress() {
    // A step named an hour from now stands for a test that keeps naming steps: however late this thread sends the
    // outcome, the watchdog has seen progress within its length, so only the wait itself depends on the host.
    let (outcome, completion) = mpsc::channel();
    let fresh = Mutex::new(Progress {
        step: String::from("making progress"),
        at: Instant::now() + Duration::from_secs(3600),
        retrying: 0,
        retry: None,
    });
    let started = Instant::now();
    let sender = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(50));
        outcome.send(Ok(())).unwrap();
    });
    watch(&completion, &fresh, Duration::from_millis(10));
    assert!(started.elapsed() >= Duration::from_millis(50));
    sender.join().unwrap();
}

#[test]
fn steps_within_a_retry_are_not_progress() {
    run(|| {
        let read = || {
            STEP.with_borrow(|step| {
                let progress = step.as_ref().unwrap().lock().unwrap();
                (
                    progress.step.clone(),
                    progress.at,
                    progress.retrying,
                    progress.retry.clone(),
                )
            })
        };
        let outer = retry("retrying");
        let (_, started, _, _) = read();
        let inner = retry("retrying within it");
        step("an attempt");
        // The outermost retry names it.
        assert_eq!(
            read(),
            (
                String::from("an attempt"),
                started,
                2,
                Some(String::from("retrying"))
            )
        );
        drop(inner);
        drop(outer);
        let before = Instant::now();
        step("after the retries");
        let (label, at, retrying, retry) = read();
        assert_eq!(
            (label.as_str(), retrying, retry),
            ("after the retries", 0, None)
        );
        assert!(at >= before);
    });
}
