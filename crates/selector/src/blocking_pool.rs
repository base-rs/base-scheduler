// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::BlockingTask;
use base_scheduler::{BlockingError, Cancellation, OperationError, OperationResult, TaskError};
use event_listener::Event;
use futures_channel::oneshot;
use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock};
use std::task::{Poll, Waker};
use std::thread;

/// The most operations a scheduler's cleanup pool admits, queued and running: socket and file closes, shutdowns and file advice. Cleanup runs on one thread, so operations that block, such as a close under `SO_LINGER` or on a slow file system, wait in this queue rather than holding the callers that submitted them. Every submitter awaits admission and none submits from `Drop`, so a full queue makes callers wait rather than lose work. The bound is the blocking pools' former default capacity.
pub(crate) const CLEANUP_OPERATION_COUNT_LIMIT: usize = 64;

/// Whether a job runs, or is withdrawn by a waiter that was cancelled or saw the pool close before a thread took it.
#[derive(Clone, Copy)]
enum Start {
    Run,
    Withdraw,
}

struct Job {
    run: Box<dyn FnOnce(Start) + Send + 'static>,
    submitted: bool,
}

/// An admission waiting for an operation to finish. It holds its job, so the thread that finishes an operation moves the oldest waiter's job into the queue, behind those admitted before it, and wakes the waiter, and the pool never idles while one waits.
struct Waiter {
    identifier: u64,
    job: Job,
    waker: Waker,
}

// Field order also releases captures before notifying completion when shutdown discards a queued operation.
struct Operation<F, Output> {
    operation: F,
    completion: oneshot::Sender<Result<Output, TaskError>>,
}

impl<F: FnOnce() -> Output, Output> Operation<F, Output> {
    fn run(self, cancelled: bool) {
        let result = if cancelled {
            drop(self.operation);
            Err(TaskError::Cancelled)
        } else {
            catch_unwind(AssertUnwindSafe(self.operation)).map_err(TaskError::Panicked)
        };
        let _ = self.completion.send(result);
    }
}

struct State {
    closed: bool,
    outstanding: usize,
    queue: VecDeque<Job>,
    /// Waiting admissions, oldest first, in increasing identifier order. A waiter exists only while every admitted operation is outstanding.
    waiters: VecDeque<Waiter>,
    next_waiter: u64,
}

impl State {
    fn waiter(&self, identifier: u64) -> Option<usize> {
        self.waiters
            .binary_search_by_key(&identifier, |waiter| waiter.identifier)
            .ok()
    }
}

struct Shared {
    state: Mutex<State>,
    work: Condvar,
    /// Notified when the last outstanding operation finishes, for `drain`.
    capacity: Event,
    /// One more than the identifier of the newest waiter handed a place, so that a woken waiter learns it was admitted without the lock. Waiters leave the line in order, and only a waiter withdraws itself, so every waiter below this that has not withdrawn was handed a place.
    handed_off: AtomicU64,
}

/// A scheduler-owned service, independent of its future workers and I/O selector.
pub(crate) struct BlockingPool {
    shared: Arc<Shared>,
    thread_count: usize,
    operation_count_limit: usize,
    started: OnceLock<io::Result<()>>,
    #[cfg(test)]
    pub(crate) fail_start_at: Option<usize>,
}

impl BlockingPool {
    /// A pool of `thread_count` threads, started together on first use, that admits at most `operation_count_limit` operations, queued and running. Further admissions wait in first-in-first-out order, and a finishing operation hands its place to the oldest.
    pub(crate) fn new(thread_count: usize, operation_count_limit: usize) -> Self {
        let capacity = Event::new();
        // Waiting uses inline listeners; initialize their shared state during setup.
        capacity.notify(0);
        Self {
            shared: Arc::new(Shared {
                state: Mutex::new(State {
                    closed: false,
                    outstanding: 0,
                    queue: VecDeque::new(),
                    waiters: VecDeque::new(),
                    next_waiter: 0,
                }),
                work: Condvar::new(),
                capacity,
                handed_off: AtomicU64::new(0),
            }),
            thread_count,
            operation_count_limit,
            started: OnceLock::new(),
            #[cfg(test)]
            fail_start_at: None,
        }
    }

    fn start(&self) -> Result<(), BlockingError> {
        self.start_with(|shared, identifier| {
            #[cfg(test)]
            if self.fail_start_at == Some(identifier) {
                return Err(io::Error::other("injected thread startup failure"));
            }
            thread::Builder::new()
                .name(format!("base-native-{identifier}"))
                .spawn(move || work(shared))
                .map(drop)
        })
    }

    fn start_with(
        &self,
        mut spawn: impl FnMut(Arc<Shared>, usize) -> io::Result<()>,
    ) -> Result<(), BlockingError> {
        self.started
            .get_or_init(|| {
                for identifier in 0..self.thread_count {
                    if let Err(error) = spawn(Arc::clone(&self.shared), identifier) {
                        // A partial startup must release any threads already waiting for work.
                        self.close();
                        return Err(error);
                    }
                }
                Ok(())
            })
            .as_ref()
            .copied()
            .map_err(|error| BlockingError::Io(io::Error::new(error.kind(), error.to_string())))
    }

    pub(crate) async fn spawn<F, Output>(
        &self,
        operation: F,
        cancellation: &Cancellation,
    ) -> Result<BlockingTask<Output>, BlockingError>
    where
        F: FnOnce() -> Output + Send + 'static,
        Output: Send + 'static,
    {
        self.admit(cancellation, false, || {
            let (sender, result) = oneshot::channel();
            let cancellation = cancellation.clone();
            let operation = Operation {
                operation,
                completion: sender,
            };
            (
                Job {
                    run: Box::new(move |start| {
                        if let Start::Withdraw = start {
                            return;
                        }
                        // The completion receiver already owns abandonment state.
                        let cancelled =
                            operation.completion.is_canceled() || cancellation.is_cancelled();
                        operation.run(cancelled)
                    }),
                    submitted: false,
                },
                BlockingTask { result },
            )
        })
        .await
        .map_err(|(error, _)| error)
    }

    /// Admit work whose execution survives waiter abandonment and pool closure. Only scheduler-owned cleanup uses this path.
    pub(crate) async fn submit<F, Output>(
        &self,
        operation: F,
    ) -> Result<oneshot::Receiver<Result<Output, TaskError>>, BlockingError>
    where
        F: FnOnce() -> Output + Send + 'static,
        Output: Send + 'static,
    {
        self.admit(&Cancellation::never(), false, || {
            let (completion, result) = oneshot::channel();
            let operation = Operation {
                operation,
                completion,
            };
            (
                Job {
                    run: Box::new(move |start| {
                        if let Start::Run = start {
                            operation.run(false)
                        }
                    }),
                    submitted: true,
                },
                result,
            )
        })
        .await
        .map_err(|(error, _)| error)
    }

    /// Accepted I/O always retires, returning the original input even on queued cancellation.
    pub(crate) async fn execute<Input, Output>(
        &self,
        input: Input,
        cancellation: &Cancellation,
        operation: impl FnOnce(&mut Input) -> io::Result<Output> + Send + 'static,
    ) -> (OperationResult<Output>, Input)
    where
        Input: Send + 'static,
        Output: Send + 'static,
    {
        match self.execute_submit(input, cancellation, operation).await {
            Ok(completion) => completion.await,
            Err((error, input)) => (Err(error), input),
        }
    }

    pub(crate) async fn execute_submit<Input, Output>(
        &self,
        input: Input,
        cancellation: &Cancellation,
        operation: impl FnOnce(&mut Input) -> io::Result<Output> + Send + 'static,
    ) -> Result<
        impl Future<Output = (OperationResult<Output>, Input)> + Send + 'static,
        (OperationError, Input),
    >
    where
        Input: Send + 'static,
        Output: Send + 'static,
    {
        self.execute_submit_retiring(input, cancellation, operation, |_| {}, false)
            .await
    }

    pub(crate) async fn execute_submit_retiring<Input, Output>(
        &self,
        input: Input,
        cancellation: &Cancellation,
        operation: impl FnOnce(&mut Input) -> io::Result<Output> + Send + 'static,
        retire: impl FnOnce(&mut Input) + Send + 'static,
        refund_when_waiting: bool,
    ) -> Result<
        impl Future<Output = (OperationResult<Output>, Input)> + Send + 'static,
        (OperationError, Input),
    >
    where
        Input: Send + 'static,
        Output: Send + 'static,
    {
        let mut input = Some(input);
        let admitted = self
            .admit(cancellation, refund_when_waiting, || {
                let mut input = input
                    .take()
                    .expect("admission constructs exactly one operation");
                let cancellation = cancellation.clone();
                let (completion, result) = oneshot::channel();
                let job = Job {
                    submitted: true,
                    run: Box::new(move |start| {
                        if let Start::Withdraw = start {
                            // Return the input to the waiter, which reports its own admission error in place of this one.
                            let _ =
                                completion.send(Ok((Err(base_scheduler::Cancelled.into()), input)));
                            return;
                        }
                        let result = catch_unwind(AssertUnwindSafe(|| {
                            let result = cancellation
                                .check()
                                .map_err(OperationError::from)
                                .and_then(|()| operation(&mut input).map_err(OperationError::from));
                            retire(&mut input);
                            (result, input)
                        }));
                        let _ = completion.send(result);
                    }),
                };
                (job, result)
            })
            .await;
        match admitted {
            Ok(result) => Ok(finish_io(result)),
            Err((error, withdrawn)) => {
                let input = match withdrawn {
                    // A withdrawn job has already sent its input back.
                    Some(mut result) => match result.try_recv() {
                        Ok(Some(Ok((_, input)))) => input,
                        _ => unreachable!("a withdrawn operation returns its input"),
                    },
                    None => input.expect("failed admission retains its input"),
                };
                Err((admission_error(error), input))
            }
        }
    }

    /// Admit an operation, waiting in line while every admitted operation is outstanding. On failure, returns the error and, for a job that was made and then withdrawn, its output.
    async fn admit<Output>(
        &self,
        cancellation: &Cancellation,
        refund_when_waiting: bool,
        make_job: impl FnOnce() -> (Job, Output),
    ) -> Result<Output, (BlockingError, Option<Output>)> {
        let mut make_job = Some(make_job);
        // Once the call joins the line: its place, and the output it returns when admitted.
        let mut waiting: Option<(Waiting<'_>, Output)> = None;
        let mut cancelled = pin!(None);
        poll_fn(|context| {
            let mut joined = false;
            loop {
                let Some((place, _)) = &waiting else {
                    if cancellation.is_cancelled() {
                        return Poll::Ready(Err((BlockingError::Cancelled, None)));
                    }
                    let mut state = self.shared.state.lock().unwrap();
                    if state.closed {
                        return Poll::Ready(Err((BlockingError::SchedulerClosed, None)));
                    }
                    if state.outstanding < self.operation_count_limit {
                        // Initialize without the queue lock: startup failure closes the pool.
                        if self.started.get().is_none() {
                            drop(state);
                            if let Err(error) = self.start() {
                                return Poll::Ready(Err((error, None)));
                            }
                            continue;
                        }
                        let (job, result) = make_job.take().expect("admission makes one job")();
                        state.outstanding += 1;
                        state.queue.push_back(job);
                        drop(state);
                        self.shared.work.notify_one();
                        return Poll::Ready(Ok(result));
                    }
                    // A caller that kept a unit for an admission at once gets it back: this one waits.
                    if refund_when_waiting {
                        base_scheduler::budget::refund();
                    }
                    // Join the line holding the job and this waker, in one lock, so that the thread that finishes an operation can queue the job and wake this call.
                    let (job, result) = make_job.take().expect("admission makes one job")();
                    let identifier = state.next_waiter;
                    state.next_waiter += 1;
                    state.waiters.push_back(Waiter {
                        identifier,
                        job,
                        waker: context.waker().clone(),
                    });
                    drop(state);
                    waiting = Some((
                        Waiting {
                            shared: &self.shared,
                            identifier,
                            waiting: true,
                        },
                        result,
                    ));
                    cancelled.set(Some(cancellation.cancelled()));
                    joined = true;
                    continue;
                };
                let withdrawn = if place.handed_off() {
                    None
                } else {
                    let identifier = place.identifier;
                    let cancel = cancelled
                        .as_mut()
                        .as_pin_mut()
                        .unwrap()
                        .poll(context)
                        .is_ready();
                    // The waker was registered as the call joined the line.
                    if joined && !cancel {
                        return Poll::Pending;
                    }
                    // Woken by cancellation, closure, or spuriously: check the line under the lock. A waiter no longer in it was handed a place after the check above.
                    let mut state = self.shared.state.lock().unwrap();
                    let position = state.waiter(identifier);
                    if let Some(index) = position
                        && !cancel
                        && !state.closed
                    {
                        // Drop the replaced waker outside the lock: it may own a task whose future holds another admission of this pool.
                        let replaced = std::mem::replace(
                            &mut state.waiters[index].waker,
                            context.waker().clone(),
                        );
                        drop(state);
                        drop(replaced);
                        return Poll::Pending;
                    }
                    position.map(|index| {
                        let error = if cancel {
                            BlockingError::Cancelled
                        } else {
                            BlockingError::SchedulerClosed
                        };
                        (state.waiters.remove(index).unwrap(), error)
                    })
                };
                let (mut place, result) = waiting.take().unwrap();
                place.waiting = false;
                return match withdrawn {
                    None => Poll::Ready(Ok(result)),
                    Some((waiter, error)) => {
                        // Withdraw, and drop the waiter's waker, outside the lock: the job's captures and the waker may reenter the scheduler.
                        let Waiter { job, waker, .. } = waiter;
                        (job.run)(Start::Withdraw);
                        drop(waker);
                        Poll::Ready(Err((error, Some(result))))
                    }
                };
            }
        })
        .await
    }

    pub(crate) async fn drain(&self) {
        if self.shared.state.lock().unwrap().outstanding == 0 {
            return;
        }
        loop {
            event_listener::listener!(self.shared.capacity => listener);
            // Retirement before registration is observed here; later retirement notifies us.
            if self.shared.state.lock().unwrap().outstanding == 0 {
                return;
            }
            listener.await;
        }
    }

    pub(crate) fn close(&self) {
        let (queue, wakers) = {
            let mut state = self.shared.state.lock().unwrap();
            state.closed = true;
            let (submitted, abandoned): (VecDeque<_>, VecDeque<_>) =
                std::mem::take(&mut state.queue)
                    .into_iter()
                    .partition(|job| job.submitted);
            state.queue = submitted;
            // Waiters withdraw their own jobs once woken, or when dropped.
            let wakers: Vec<Waker> = state
                .waiters
                .iter()
                .map(|waiter| waiter.waker.clone())
                .collect();
            (abandoned, wakers)
        };
        for waker in wakers {
            crate::panic::contain(|| waker.wake());
        }
        self.shared.capacity.notify(usize::MAX);
        self.shared.work.notify_all();
        // Destroy closures and wake their result waiters outside the queue lock. Destructors may reenter the scheduler or panic.
        for job in queue {
            crate::panic::discard(job);
            self.shared.state.lock().unwrap().outstanding -= 1;
            self.shared.capacity.notify(usize::MAX);
        }
    }
}

/// Removes a waiter whose admission future is dropped before a thread takes its job.
struct Waiting<'a> {
    shared: &'a Shared,
    identifier: u64,
    waiting: bool,
}

impl Waiting<'_> {
    fn handed_off(&self) -> bool {
        self.shared.handed_off.load(Ordering::Acquire) > self.identifier
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        if !self.waiting || self.handed_off() {
            return;
        }
        let waiter = {
            let mut state = self.shared.state.lock().unwrap();
            state
                .waiter(self.identifier)
                .and_then(|index| state.waiters.remove(index))
        };
        // Drop the job's captures and the waker outside the lock, as the future it came from would have; either may reenter the scheduler.
        drop(waiter);
    }
}

impl Drop for BlockingPool {
    fn drop(&mut self) {
        self.close();
    }
}

fn work(shared: Arc<Shared>) {
    let mut finished = false;
    loop {
        // Retire the finished operation and take the next in one lock.
        let (job, admitted, drained, closed) = {
            let mut state = shared.state.lock().unwrap();
            let (mut admitted, mut drained) = (None, false);
            if std::mem::take(&mut finished) {
                let waiter = if state.closed {
                    None
                } else {
                    state.waiters.pop_front()
                };
                match waiter {
                    // Hand this operation's place to the oldest waiter: its job joins the queue behind those admitted before it, and the count stays.
                    Some(waiter) => {
                        shared
                            .handed_off
                            .store(waiter.identifier + 1, Ordering::Release);
                        state.queue.push_back(waiter.job);
                        admitted = Some(waiter.waker);
                    }
                    None => {
                        state.outstanding -= 1;
                        drained = state.outstanding == 0;
                    }
                }
            }
            let job = loop {
                if let Some(job) = state.queue.pop_front() {
                    break Some(job);
                }
                // Notify outside the lock before sleeping.
                if state.closed || drained {
                    break None;
                }
                state = wait(&shared.work, state);
            };
            (job, admitted, drained, state.closed)
        };
        // The handed-off waiter takes its handle as its job is queued.
        if let Some(waker) = admitted {
            crate::panic::contain(|| waker.wake());
        }
        if drained {
            shared.capacity.notify(usize::MAX);
        }
        match job {
            Some(job) => {
                // Catch abandoned-result and capture destructor panics as well as user execution panics, so capacity is always returned and the worker survives.
                crate::panic::contain(|| (job.run)(Start::Run));
                finished = true;
            }
            None if closed => return,
            None => {}
        }
    }
}

/// How long an idle worker waits before waiting again, on Apple platforms. There, the default pthread condition variable stops waking anyone, permanently, once one waiter has been passed over for 2^23 newer waits (<https://github.com/ioquatix/macos-pthread-cond-hang>). A worker that times out waits again with a new sequence number, so it can only fall that far behind if the pool waits more than 2^23 times a second.
#[cfg(target_vendor = "apple")]
const IDLE_WAIT: std::time::Duration = std::time::Duration::from_secs(1);

fn wait<'a>(work: &Condvar, state: MutexGuard<'a, State>) -> MutexGuard<'a, State> {
    #[cfg(target_vendor = "apple")]
    {
        work.wait_timeout(state, IDLE_WAIT).unwrap().0
    }
    #[cfg(not(target_vendor = "apple"))]
    {
        work.wait(state).unwrap()
    }
}

#[cfg(test)]
mod tests;

pub(crate) fn admission_error(error: BlockingError) -> OperationError {
    match error {
        BlockingError::Cancelled => base_scheduler::Cancelled.into(),
        BlockingError::SchedulerClosed => {
            io::Error::new(io::ErrorKind::BrokenPipe, "scheduler is closed").into()
        }
        BlockingError::Io(error) => error.into(),
    }
}

async fn finish_io<T>(result: oneshot::Receiver<std::thread::Result<T>>) -> T {
    match result.await.expect("accepted I/O must report completion") {
        Ok(result) => result,
        Err(payload) => std::panic::resume_unwind(payload),
    }
}
