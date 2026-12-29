// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::support::WakeCounter;
use base_scheduler::{Cancellation, Clock, OperationError, OperationResult, TimeoutError};
use futures_lite::future::{block_on, poll_once};
use std::{
    cell::{Cell, RefCell},
    error::Error,
    future::{Future, pending, poll_fn, ready},
    marker::PhantomPinned,
    pin::{Pin, pin},
    ptr,
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

// One controlled timer, with all storage allocated before polling.
struct TestClock {
    state: Mutex<State>,
}

struct State {
    now: Instant,
    reads: usize,
    deadline: Option<Instant>,
    waker: Option<Waker>,
}

impl TestClock {
    fn new() -> Self {
        let clock = Self {
            state: Mutex::new(State {
                now: Instant::now(),
                reads: 0,
                deadline: None,
                waker: None,
            }),
        };
        // Some platforms initialize a mutex's native storage on its first lock.
        drop(clock.state.lock().unwrap());
        clock
    }

    fn advance(&self, duration: Duration) {
        let wake = {
            let mut state = self.state.lock().unwrap();
            state.now += duration;
            state.waker.take()
        };
        if let Some(wake) = wake {
            wake.wake();
        }
    }
}

struct Registration<'a>(&'a TestClock);

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().unwrap();
        state.deadline = None;
        state.waker = None;
    }
}

impl Clock for TestClock {
    fn now(&self) -> Instant {
        let mut state = self.state.lock().unwrap();
        state.reads += 1;
        state.now
    }

    async fn sleep_until(
        &self,
        deadline: Instant,
        cancellation: &Cancellation,
    ) -> OperationResult<()> {
        cancellation.check()?;
        let _registration = Registration(self);
        let mut cancelled = pin!(cancellation.cancelled());
        poll_fn(|context| {
            let mut state = self.state.lock().unwrap();
            if state.now >= deadline {
                return Poll::Ready(Ok(()));
            }
            if cancelled.as_mut().poll(context).is_ready() {
                return Poll::Ready(Err(base_scheduler::Cancelled.into()));
            }
            state.deadline = Some(deadline);
            state.waker = Some(context.waker().clone());
            Poll::Pending
        })
        .await
    }
}

struct DropFlag<'a>(&'a AtomicBool);

impl Drop for DropFlag<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

// An operation which may not move once polled: each poll records its address in `address` and checks that it is the
// first poll's, and the third completes with the number of polls.
struct Fixed<'a> {
    address: &'a AtomicUsize,
    polls: Cell<usize>,
    _pinned: PhantomPinned,
}

impl<'a> Fixed<'a> {
    fn new(address: &'a AtomicUsize) -> Self {
        Self {
            address,
            polls: Cell::new(0),
            _pinned: PhantomPinned,
        }
    }
}

impl Future for Fixed<'_> {
    type Output = usize;
    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<usize> {
        let address = ptr::from_ref(&*self).addr();
        let first = self.address.swap(address, Ordering::Relaxed);
        assert!(
            first == 0 || first == address,
            "the operation moved after its first poll"
        );
        let polls = self.polls.get() + 1;
        self.polls.set(polls);
        if polls < 3 {
            context.waker().wake_by_ref();
            Poll::Pending
        } else {
            Poll::Ready(polls)
        }
    }
}

// The same contract holds for `timeout` and `timeout_local`; each module runs it against one.
macro_rules! timeout_semantics {
    ($module:ident, $timeout:ident) => {
        mod $module {
            use super::*;

            #[test]
            fn ready_operations_preserve_outputs_without_reading_the_clock_or_allocating() {
                let clock = TestClock::new();
                let allocations = allocation_counter::measure(|| {
                    for duration in [Duration::ZERO, Duration::MAX] {
                        let mut timeout = pin!(clock.$timeout(duration, ready(Err::<(), _>("queue closed"))));
                        assert!(matches!(
                            timeout
                                .as_mut()
                                .poll(&mut Context::from_waker(Waker::noop())),
                            Poll::Ready(Ok(Err("queue closed")))
                        ));
                    }
                });
                assert_eq!(allocations.count_total, 0);
                let state = clock.state.lock().unwrap();
                assert_eq!(state.reads, 0);
                assert!(state.deadline.is_none());
            }

            #[test]
            fn the_operation_is_polled_in_place_inside_the_timeout() {
                let clock = TestClock::new();
                let address = AtomicUsize::new(0);
                let mut timeout = pin!(clock.$timeout(Duration::from_secs(5), Fixed::new(&address)));
                let mut context = Context::from_waker(Waker::noop());
                assert!(timeout.as_mut().poll(&mut context).is_pending());
                // A pending operation polls the timer, which registers its deadline.
                assert!(clock.state.lock().unwrap().deadline.is_some());
                let start = ptr::from_ref(&*timeout).addr();
                let inside = start..start + size_of_val(&*timeout);
                assert!(inside.contains(&address.load(Ordering::Relaxed)));
                assert!(timeout.as_mut().poll(&mut context).is_pending());
                assert!(matches!(timeout.as_mut().poll(&mut context), Poll::Ready(Ok(3))));
            }

            #[test]
            #[should_panic(expected = "after completion")]
            fn polling_a_completed_timeout_panics() {
                let clock = TestClock::new();
                let mut timeout = pin!(clock.$timeout(Duration::from_secs(5), ready(1)));
                let mut context = Context::from_waker(Waker::noop());
                assert!(matches!(timeout.as_mut().poll(&mut context), Poll::Ready(Ok(1))));
                let _ = timeout.as_mut().poll(&mut context);
            }

            #[test]
            fn timeout_is_lazy_and_dropping_an_unpolled_timeout_drops_its_operation() {
                let clock = TestClock::new();
                let dropped = AtomicBool::new(false);
                let guard = DropFlag(&dropped);
                let timeout = clock.$timeout(Duration::from_secs(5), async move {
                    let _guard = guard;
                    pending::<()>().await;
                });
                assert_eq!(clock.state.lock().unwrap().reads, 0);
                assert!(!dropped.load(Ordering::Relaxed));
                drop(timeout);
                assert!(dropped.load(Ordering::Relaxed));
                assert_eq!(clock.state.lock().unwrap().reads, 0);
            }

            #[test]
            fn relative_timeout_registers_only_when_polled_and_expires_in_its_clock_domain() {
                let clock = TestClock::new();
                let dropped = AtomicBool::new(false);
                let mut timeout = pin!(clock.$timeout(Duration::from_secs(5), async {
                    let _guard = DropFlag(&dropped);
                    pending::<()>().await;
                }));
                clock.advance(Duration::from_secs(20));
                let start = clock.now();
                assert!(block_on(poll_once(&mut timeout)).is_none());
                assert_eq!(
                    clock.state.lock().unwrap().deadline,
                    Some(start + Duration::from_secs(5))
                );
                clock.advance(Duration::from_secs(4));
                assert!(block_on(poll_once(&mut timeout)).is_none());
                clock.advance(Duration::from_secs(1));
                assert!(matches!(block_on(&mut timeout), Err(TimeoutError::Elapsed)));
                // Cleanup happens on completion, even if the completed wrapper remains alive.
                assert!(dropped.load(Ordering::Relaxed));
                assert!(clock.state.lock().unwrap().deadline.is_none());
            }

            #[test]
            fn operation_completion_wins_expiry_and_releases_the_timer_before_returning() {
                let clock = TestClock::new();
                let (send, receive) = futures_channel::oneshot::channel();
                let mut timeout = pin!(clock.$timeout(Duration::from_secs(5), receive));
                assert!(block_on(poll_once(&mut timeout)).is_none());
                send.send(String::from("message")).unwrap();
                clock.advance(Duration::from_secs(5));
                assert_eq!(block_on(&mut timeout).unwrap().unwrap(), "message");
                assert!(clock.state.lock().unwrap().deadline.is_none());
            }

            #[test]
            fn abandoning_a_pending_timeout_releases_both_waits() {
                let clock = TestClock::new();
                let cancellation = Cancellation::new();
                let dropped = AtomicBool::new(false);
                let probe = Arc::new(WakeCounter::default());
                let waker = Waker::from(Arc::clone(&probe));
                {
                    let mut timeout = pin!(clock.$timeout(Duration::from_secs(5), async {
                        let _guard = DropFlag(&dropped);
                        cancellation.cancelled().await;
                    }));
                    assert!(
                        timeout
                            .as_mut()
                            .poll(&mut Context::from_waker(&waker))
                            .is_pending()
                    );
                    assert!(clock.state.lock().unwrap().deadline.is_some());
                }
                assert!(dropped.load(Ordering::Relaxed));
                assert!(clock.state.lock().unwrap().deadline.is_none());
                cancellation.cancel();
                clock.advance(Duration::from_secs(5));
                assert_eq!(probe.0.load(Ordering::Relaxed), 0);
            }

            #[test]
            fn timeout_composition_and_timer_cleanup_do_not_allocate() {
                let clock = TestClock::new();
                let allocations = allocation_counter::measure(|| {
                    let (send, receive) = (AtomicBool::new(false), AtomicBool::new(false));
                    let operation = poll_fn(|_| {
                        if send.load(Ordering::Relaxed) {
                            receive.store(true, Ordering::Relaxed);
                            Poll::Ready(42)
                        } else {
                            Poll::Pending
                        }
                    });
                    let mut timeout = pin!(clock.$timeout(Duration::from_secs(5), operation));
                    let mut context = Context::from_waker(Waker::noop());
                    assert!(timeout.as_mut().poll(&mut context).is_pending());
                    assert!(timeout.as_mut().poll(&mut context).is_pending());
                    send.store(true, Ordering::Relaxed);
                    assert!(matches!(
                        timeout.as_mut().poll(&mut context),
                        Poll::Ready(Ok(42))
                    ));
                    assert!(receive.load(Ordering::Relaxed));
                });
                assert_eq!(allocations.count_total, 0);
                assert!(clock.state.lock().unwrap().deadline.is_none());
            }

            #[test]
            fn zero_duration_expires_a_pending_operation_and_overflow_is_a_clock_error() {
                let clock = TestClock::new();
                assert!(matches!(
                    block_on(clock.$timeout(Duration::ZERO, pending::<()>())),
                    Err(TimeoutError::Elapsed)
                ));
                let dropped = AtomicBool::new(false);
                let error = block_on(clock.$timeout(Duration::MAX, async {
                    let _guard = DropFlag(&dropped);
                    pending::<()>().await;
                }))
                .unwrap_err();
                assert!(matches!(
                    error,
                    TimeoutError::Clock(OperationError::Io(error))
                        if error.kind() == std::io::ErrorKind::InvalidInput
                ));
                assert!(dropped.load(Ordering::Relaxed));
                assert!(clock.state.lock().unwrap().deadline.is_none());
            }
        }
    };
}

timeout_semantics!(send, timeout);
timeout_semantics!(local, timeout_local);

#[test]
fn timeout_errors_report_expiry_and_preserve_the_clock_error_chain() {
    let elapsed = TimeoutError::Elapsed;
    assert_eq!(elapsed.to_string(), "operation timed out");
    assert!(elapsed.source().is_none());
    let error = TimeoutError::Clock(std::io::Error::other("clock closed").into());
    assert_eq!(error.to_string(), "timeout clock failed: clock closed");
    assert_eq!(error.source().unwrap().to_string(), "clock closed");
    assert_eq!(
        error.source().unwrap().source().unwrap().to_string(),
        "clock closed"
    );
}

#[test]
fn generic_clock_timeouts_are_send_and_can_borrow_the_operation() {
    fn send_future(_: impl Future + Send) {}
    fn generic<C: Clock>(clock: &C) {
        let mut value = 42;
        send_future(clock.timeout(Duration::from_secs(5), async { &mut value }));
    }
    generic(&TestClock::new());
}

#[test]
fn local_timeouts_accept_operations_holding_non_send_state_across_await() {
    let clock = TestClock::new();
    let shared = Rc::new(Cell::new(0));
    let operation = {
        let shared = Rc::clone(&shared);
        async move {
            let mut yielded = false;
            poll_fn(|context| {
                if yielded {
                    Poll::Ready(())
                } else {
                    yielded = true;
                    context.waker().wake_by_ref();
                    Poll::Pending
                }
            })
            .await;
            shared.set(shared.get() + 1);
            Rc::strong_count(&shared)
        }
    };
    let result = block_on(clock.timeout_local(Duration::from_secs(5), operation));
    assert_eq!(result.unwrap(), 2);
    assert_eq!(shared.get(), 1);
    assert!(clock.state.lock().unwrap().deadline.is_none());
}

#[test]
fn local_timeouts_can_borrow_local_non_send_state() {
    let clock = TestClock::new();
    let log = RefCell::new(Vec::new());
    let counter = Cell::new(0);
    let result = block_on(clock.timeout_local(Duration::from_secs(5), async {
        counter.set(counter.get() + 1);
        log.borrow_mut().push("borrowed");
        counter.get()
    }));
    assert_eq!(result.unwrap(), 1);
    assert_eq!(*log.borrow(), ["borrowed"]);
    let mut timeout = pin!(clock.timeout_local(Duration::ZERO, async {
        counter.set(counter.get() + 1);
        pending::<()>().await;
    }));
    assert!(matches!(block_on(&mut timeout), Err(TimeoutError::Elapsed)));
    assert_eq!(counter.get(), 2);
}

#[test]
fn local_timeouts_accept_non_send_outputs() {
    let clock = TestClock::new();
    assert_eq!(
        *block_on(clock.timeout_local(Duration::ZERO, async { Rc::new(7) })).unwrap(),
        7
    );
}

// The implementation before `timeout` and `timeout_local` shared `race`, run against the shared semantics as an
// independent reference.
trait ReferenceTimeout {
    fn reference_timeout<FutureType: Future>(
        &self,
        duration: Duration,
        operation: FutureType,
    ) -> impl Future<Output = Result<FutureType::Output, TimeoutError>>;
}

impl ReferenceTimeout for TestClock {
    // An independent composition of the same race, whose behaviour the timeouts must match.
    #[allow(clippy::manual_async_fn)]
    fn reference_timeout<FutureType: Future>(
        &self,
        duration: Duration,
        operation: FutureType,
    ) -> impl Future<Output = Result<FutureType::Output, TimeoutError>> {
        async move {
            let mut operation = pin!(operation);
            let never = Cancellation::never();
            let mut timer = pin!(async { self.sleep(duration, &never).await });
            poll_fn(move |context| {
                if let Poll::Ready(output) = operation.as_mut().poll(context) {
                    return Poll::Ready(Ok(output));
                }
                timer.as_mut().poll(context).map(|result| {
                    Err(match result {
                        Ok(()) => TimeoutError::Elapsed,
                        Err(error) => TimeoutError::Clock(error),
                    })
                })
            })
            .await
        }
    }
}

timeout_semantics!(reference, reference_timeout);

// A large operation, so that a second copy of it in a timeout's state is unmistakable.
struct Large([u8; 4096]);

impl Future for Large {
    type Output = u8;
    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<u8> {
        Poll::Ready(self.0[0])
    }
}

// A clock whose `sleep` counts its calls, which do work as soon as they are made.
struct CountingClock(AtomicUsize);

impl Clock for CountingClock {
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn sleep_until(
        &self,
        _: Instant,
        _: &Cancellation,
    ) -> impl Future<Output = OperationResult<()>> + Send {
        pending()
    }

    fn sleep(
        &self,
        _: Duration,
        _: &Cancellation,
    ) -> impl Future<Output = OperationResult<()>> + Send {
        self.0.fetch_add(1, Ordering::Relaxed);
        pending()
    }
}

#[test]
fn the_timer_is_created_only_when_the_operation_is_first_pending() {
    let clock = CountingClock(AtomicUsize::new(0));
    let mut context = Context::from_waker(Waker::noop());
    let mut ready_timeout = pin!(clock.timeout(Duration::from_secs(5), ready(1)));
    let mut ready_local = pin!(clock.timeout_local(Duration::from_secs(5), ready(2)));
    assert!(matches!(
        ready_timeout.as_mut().poll(&mut context),
        Poll::Ready(Ok(1))
    ));
    assert!(matches!(
        ready_local.as_mut().poll(&mut context),
        Poll::Ready(Ok(2))
    ));
    assert_eq!(clock.0.load(Ordering::Relaxed), 0);
    let address = AtomicUsize::new(0);
    let mut pending_timeout = pin!(clock.timeout(Duration::from_secs(5), Fixed::new(&address)));
    for _ in 0..2 {
        assert!(pending_timeout.as_mut().poll(&mut context).is_pending());
    }
    assert_eq!(clock.0.load(Ordering::Relaxed), 1);
}

#[test]
fn timeout_futures_hold_the_operation_once_beside_the_timer() {
    let clock = TestClock::new();
    let duration = Duration::from_secs(5);
    let never = Cancellation::never();
    let timer = clock.sleep(duration, &never);
    // The operation once and the timer, with what creates the timer (the clock and the duration) and the state's
    // discriminant, padded to the timer's alignment.
    let limit = size_of::<Large>()
        + size_of_val(&timer)
        + size_of::<(&TestClock, Duration)>()
        + align_of_val(&timer);
    assert!(size_of_val(&clock.timeout(duration, Large([0; 4096]))) <= limit);
    assert!(size_of_val(&clock.timeout_local(duration, Large([0; 4096]))) <= limit);
}
