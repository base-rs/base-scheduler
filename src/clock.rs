// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{Cancellation, OperationResult, TimeoutError};
use std::{
    future::Future,
    io,
    pin::Pin,
    task::{Context, Poll},
    time::{Duration, Instant},
};

/// Monotonic time and cooperative waits in one scheduler's clock domain.
///
/// Obtain current time through this trait rather than `Instant::now()` or `Instant::elapsed()` so simulated and paused clocks remain substitutable. Deadlines from independently advancing clock domains are not interchangeable.
pub trait Clock: Send + Sync {
    /// Observe this scheduler's monotonic, nondecreasing clock.
    fn now(&self) -> Instant;

    /// Wait until an absolute deadline, or until cancellation is observed.
    ///
    /// Futures are lazy. Pre-cancelled waits return cancellation without registering a timer, including for elapsed deadlines. Otherwise an elapsed deadline completes without waiting; the workspace's backends charge it one unit of their cooperative budget ([`crate::budget`], or Tokio's on the Tokio adapter), and, refused by a spent budget, it gives way once. Once waiting, expiry wins if expiry and cancellation are observed together. Dropping the future releases its timer registration.
    fn sleep_until(
        &self,
        deadline: Instant,
        cancellation: &Cancellation,
    ) -> impl Future<Output = OperationResult<()>> + Send;

    /// Wait for a duration measured from the first poll, not construction. An unrepresentable deadline returns `io::ErrorKind::InvalidInput`.
    fn sleep(
        &self,
        duration: Duration,
        cancellation: &Cancellation,
    ) -> impl Future<Output = OperationResult<()>> + Send {
        async move {
            cancellation.check()?;
            let deadline = self.now().checked_add(duration).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "sleep deadline is out of range",
                )
            })?;
            self.sleep_until(deadline, cancellation).await
        }
    }

    /// Await an operation for at most a relative duration, preserving its output inside `Ok`.
    ///
    /// The operation is polled first on every poll and wins if both it and the timer are ready, including with a zero duration. The timer starts when the operation first returns `Pending`; an immediately ready operation reads no clock and registers no timer. Constructing an unpolled timeout polls neither future.
    ///
    /// Expiry returns [`TimeoutError::Elapsed`]; timer failures, including an unrepresentable deadline, return [`TimeoutError::Clock`]. The losing future is dropped before returning. Expiry or timer failure drops the operation without requesting cooperative cancellation or awaiting backend retirement. Accepted I/O can continue after abandonment; callers remain responsible for protocol state and cleanup. This wrapper cannot preempt a long-running poll. The timer is polled outside the [cooperative budget](crate::budget), so a timeout still fires around an operation that returns `Pending` only because the task's budget is spent. On the Tokio adapter, a timer already due still spends Tokio's own budget, so after its operation has given way it fires at most one poll later.
    ///
    /// ```
    /// use base_scheduler::{Clock, TimeoutError};
    /// use std::{future::Future, time::Duration};
    ///
    /// async fn receive<C: Clock>(
    ///     clock: &C,
    ///     operation: impl Future<Output = Result<String, &'static str>> + Send,
    /// ) {
    ///     match clock.timeout(Duration::from_secs(5), operation).await {
    ///         Ok(Ok(item)) => println!("Received: {item}"),
    ///         Ok(Err(error)) => eprintln!("Receive failed: {error}"),
    ///         Err(TimeoutError::Elapsed) => eprintln!("Receive timed out"),
    ///         Err(TimeoutError::Clock(error)) => eprintln!("Timer failed: {error}"),
    ///     }
    /// }
    /// ```
    fn timeout<FutureType>(
        &self,
        duration: Duration,
        operation: FutureType,
    ) -> impl Future<Output = Result<FutureType::Output, TimeoutError>> + Send
    where
        FutureType: Future + Send,
    {
        race(self, duration, operation)
    }

    /// As [`Clock::timeout`], for operations that are not `Send`. The returned future is not promised to be `Send`.
    ///
    /// Use it where an operation holds non-`Send` state across `.await`, such as an `Rc` or a non-`Send` application closure polled on the current thread. Semantics are otherwise identical to [`Clock::timeout`].
    ///
    /// ```
    /// use base_scheduler::{Clock, TimeoutError};
    /// use std::{rc::Rc, time::Duration};
    ///
    /// async fn bounded<C: Clock>(clock: &C) -> Result<usize, TimeoutError> {
    ///     let shared = Rc::new(42);
    ///     clock
    ///         .timeout_local(Duration::from_secs(5), async move {
    ///             std::future::ready(()).await;
    ///             *shared
    ///         })
    ///         .await
    /// }
    /// ```
    fn timeout_local<FutureType>(
        &self,
        duration: Duration,
        operation: FutureType,
    ) -> impl Future<Output = Result<FutureType::Output, TimeoutError>>
    where
        FutureType: Future,
    {
        race(self, duration, operation)
    }
}

// The cancellation a timeout's timer waits with.
static NEVER: Cancellation = Cancellation::never();

// Shared by `Clock::timeout` and `Clock::timeout_local`; the result is `Send` exactly when the operation is, since the
// clock is `Sync` and its sleep future is `Send`.
fn race<ClockType, FutureType>(
    clock: &ClockType,
    duration: Duration,
    operation: FutureType,
) -> impl Future<Output = Result<FutureType::Output, TimeoutError>>
where
    ClockType: Clock + ?Sized,
    FutureType: Future,
{
    Race(Some(Running {
        timer: None,
        start: move || clock.sleep(duration, &NEVER),
        operation,
    }))
}

// The operation and its timer, each held once and polled in place until either completes, when both are dropped
// before the result returns. The timer is created by `start` when the operation is first pending. An `async` block
// would keep the operation it captures and the copy it pins as separate fields; `tests/cancellation/timeouts.rs`
// checks the size.
struct Race<OperationType, StartType, TimerType>(
    Option<Running<OperationType, StartType, TimerType>>,
);

// Fields drop in declaration order: the timer, then the operation.
struct Running<OperationType, StartType, TimerType> {
    timer: Option<TimerType>,
    start: StartType,
    operation: OperationType,
}

impl<OperationType, StartType, TimerType> Future for Race<OperationType, StartType, TimerType>
where
    OperationType: Future,
    StartType: Fn() -> TimerType,
    TimerType: Future<Output = OperationResult<()>>,
{
    type Output = Result<OperationType::Output, TimeoutError>;
    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: The operation and the timer are structurally pinned and
        // `start` is not: nothing outside this module reaches the fields, which
        // are only dropped in place, by `Pin::set` here or with `Race`. Neither
        // `Race` nor `Running` has a `Drop` implementation, and `Race` is
        // `Unpin` only when every field is.
        let running = unsafe {
            self.as_mut().get_unchecked_mut().0.as_mut().map(|running| {
                (
                    Pin::new_unchecked(&mut running.operation),
                    Pin::new_unchecked(&mut running.timer),
                    &running.start,
                )
            })
        };
        let Some((operation, mut timer, start)) = running else {
            panic!("a timeout polled after completion");
        };
        let output = match operation.poll(context) {
            Poll::Ready(output) => Ok(output),
            Poll::Pending => {
                let polled = loop {
                    match timer.as_mut().as_pin_mut() {
                        // The operation may have given way because the task's budget is spent; the timer must still fire.
                        Some(timer) => break crate::budget::unconstrained(|| timer.poll(context)),
                        None => timer.set(Some(start())),
                    }
                };
                match polled {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Ok(())) => Err(TimeoutError::Elapsed),
                    Poll::Ready(Err(error)) => Err(TimeoutError::Clock(error)),
                }
            }
        };
        self.set(Race(None));
        Poll::Ready(output)
    }
}
