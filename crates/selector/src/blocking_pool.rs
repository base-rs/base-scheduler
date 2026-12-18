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
    /// The waker of an admission that waited in line, woken once, after the job runs or is discarded, so that its waiter is not woken at the start as well.
    waker: Option<Waker>,
}

/// An admission waiting for an operation to finish. It holds its job, so the thread that finishes an operation takes the oldest waiter's job directly and the pool never idles while one waits. The waiter is not woken when its job starts, only once it finishes: until then its caller could do nothing with the handle, as a running operation cannot be interrupted.
struct Waiter {
    identifier: u64,
    job: Job,
    waker: Option<Waker>,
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
    /// A pool of `thread_count` threads, started together on first use, that admits at most `operation_count_limit` operations, queued and running. Further admissions wait in first-in-first-out order, and a finishing operation hands its place to the oldest, whose admission completes once its job has run. Where the limit equals the thread count, as for blocking work, the job starts at the hand-off; in the cleanup pool it may first wait in the queue.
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
        self.admit(cancellation, || {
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
                    waker: None,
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
        self.admit(&Cancellation::never(), || {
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
                    waker: None,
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
        self.execute_submit_retiring(input, cancellation, operation, |_| {})
            .await
    }

    pub(crate) async fn execute_submit_retiring<Input, Output>(
        &self,
        input: Input,
        cancellation: &Cancellation,
        operation: impl FnOnce(&mut Input) -> io::Result<Output> + Send + 'static,
        retire: impl FnOnce(&mut Input) + Send + 'static,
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
            .admit(cancellation, || {
                let mut input = input
                    .take()
                    .expect("admission constructs exactly one operation");
                let cancellation = cancellation.clone();
                let (completion, result) = oneshot::channel();
                let job = Job {
                    submitted: true,
                    waker: None,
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
        make_job: impl FnOnce() -> (Job, Output),
    ) -> Result<Output, (BlockingError, Option<Output>)> {
        let (identifier, result) = loop {
            if cancellation.is_cancelled() {
                return Err((BlockingError::Cancelled, None));
            }
            let mut state = self.shared.state.lock().unwrap();
            if state.closed {
                return Err((BlockingError::SchedulerClosed, None));
            }
            if state.outstanding < self.operation_count_limit {
                // Initialize without the queue lock: startup failure closes the pool.
                if self.started.get().is_none() {
                    drop(state);
                    self.start().map_err(|error| (error, None))?;
                    continue;
                }
                let (job, result) = make_job();
                state.outstanding += 1;
                state.queue.push_back(job);
                drop(state);
                self.shared.work.notify_one();
                return Ok(result);
            }
            // Wait in line holding the job, so the thread that finishes an operation can start it at once.
            let (job, result) = make_job();
            let identifier = state.next_waiter;
            state.next_waiter += 1;
            state.waiters.push_back(Waiter {
                identifier,
                job,
                waker: None,
            });
            break (identifier, result);
        };
        let mut waiting = Waiting {
            shared: &self.shared,
            identifier,
            waiting: true,
        };
        let mut cancelled = pin!(cancellation.cancelled());
        let withdrawn = poll_fn(|context| {
            let cancel = cancelled.as_mut().poll(context).is_ready();
            let mut state = self.shared.state.lock().unwrap();
            let Some(index) = state.waiter(identifier) else {
                // A finishing operation handed its place to this waiter and queued its job, which has started; it wakes this waiter once it finishes, but an earlier poll, such as on cancellation, takes the handle now.
                return Poll::Ready(None);
            };
            if cancel || state.closed {
                let waiter = state.waiters.remove(index).unwrap();
                let error = if cancel {
                    BlockingError::Cancelled
                } else {
                    BlockingError::SchedulerClosed
                };
                return Poll::Ready(Some((waiter.job, error)));
            }
            let waker = &mut state.waiters[index].waker;
            match waker {
                Some(waker) => waker.clone_from(context.waker()),
                None => *waker = Some(context.waker().clone()),
            }
            Poll::Pending
        })
        .await;
        waiting.waiting = false;
        match withdrawn {
            None => Ok(result),
            Some((job, error)) => {
                // Withdraw outside the lock: the job's captures may reenter the scheduler.
                (job.run)(Start::Withdraw);
                Err((error, Some(result)))
            }
        }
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
                .iter_mut()
                .filter_map(|waiter| waiter.waker.take())
                .collect();
            (abandoned, wakers)
        };
        for waker in wakers {
            crate::panic::contain(|| waker.wake());
        }
        self.shared.capacity.notify(usize::MAX);
        self.shared.work.notify_all();
        // Destroy closures and wake their result waiters outside the queue lock. Destructors may reenter the scheduler or panic.
        for mut job in queue {
            let waker = job.waker.take();
            crate::panic::discard(job);
            self.shared.state.lock().unwrap().outstanding -= 1;
            self.shared.capacity.notify(usize::MAX);
            // An admitted waiter resolves to its handle, which reports the discarded job as cancelled.
            if let Some(waker) = waker {
                crate::panic::contain(|| waker.wake());
            }
        }
    }
}

/// Removes a waiter whose admission future is dropped before a thread takes its job.
struct Waiting<'a> {
    shared: &'a Shared,
    identifier: u64,
    waiting: bool,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        if !self.waiting {
            return;
        }
        let job = {
            let mut state = self.shared.state.lock().unwrap();
            state
                .waiter(self.identifier)
                .and_then(|index| state.waiters.remove(index))
                .map(|waiter| waiter.job)
        };
        // Drop the job's captures outside the lock, as the future it came from would have.
        drop(job);
    }
}

impl Drop for BlockingPool {
    fn drop(&mut self) {
        self.close();
    }
}

fn work(shared: Arc<Shared>) {
    loop {
        let job = {
            let mut state = shared.state.lock().unwrap();
            loop {
                if let Some(job) = state.queue.pop_front() {
                    break job;
                }
                if state.closed {
                    return;
                }
                state = wait(&shared.work, state);
            }
        };
        // Catch abandoned-result and capture destructor panics as well as user execution panics, so capacity is always returned and the worker survives.
        let Job { run, waker, .. } = job;
        crate::panic::contain(|| run(Start::Run));
        let drained = {
            let mut state = shared.state.lock().unwrap();
            let waiter = if state.closed {
                None
            } else {
                state.waiters.pop_front()
            };
            match waiter {
                // Hand this operation's place to the oldest waiter: its job runs next, and the count stays. The waiter is woken when the job finishes, not now.
                Some(waiter) => {
                    let mut job = waiter.job;
                    job.waker = waiter.waker;
                    state.queue.push_back(job);
                    false
                }
                None => {
                    state.outstanding -= 1;
                    state.outstanding == 0
                }
            }
        };
        // The finished job's waiter, if it waited in line, takes its handle with the result already delivered.
        if let Some(waker) = waker {
            crate::panic::contain(|| waker.wake());
        }
        if drained {
            shared.capacity.notify(usize::MAX);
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
