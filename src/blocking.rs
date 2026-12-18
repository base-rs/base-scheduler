// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{BlockingError, Cancellation, TaskError};
use std::future::Future;

/// Optional scheduler capability for owned blocking operations on blocking threads.
pub trait Blocking {
    /// The owning completion handle returned by [`spawn_blocking`](Self::spawn_blocking), resolving to the closure's output or a [`TaskError`].
    type Handle<Output>: Future<Output = Result<Output, TaskError>> + Send + 'static
    where
        Output: Send + 'static;

    /// Submit a blocking operation, a closure, returning its owning completion handle no earlier than the operation starts.
    ///
    /// Implementations bound how many blocking operations run at once, each on a thread of its own, and no operation waits in a queue after admission. A call within the bound submits its operation at once. A call beyond the bound waits here, in line, holding its closure: waiting calls start in the order they began waiting, each as an operation finishes, and a waiting call may complete only once its operation has finished, with a handle that is already resolved, since until then its caller could do nothing with the handle. Admission is lazy: an unpolled future submits nothing. Cancelling a waiting call before its operation starts, or dropping its future then, removes it from the line and drops its closure without running it; cancellation returns `BlockingError::Cancelled`. A worker checks cancellation again before starting, and reports an operation it skips as `TaskError::Cancelled` through the handle. Once the operation has started, cancellation never interrupts it or replaces its result: the call returns the handle, and dropping the call's future discards the result as dropping the handle does. The closure may capture a cancellation clone to cooperate while running.
    ///
    /// Moving the handle transfers ownership. Dropping it before the operation starts requests that it be skipped, but cannot interrupt a running operation, which counts against the bound until it finishes. Await the handle before shutting down services the operation needs. Panics in an operation are reported as `TaskError::Panicked`.
    fn spawn_blocking<F, Output>(
        &self,
        operation: F,
        cancellation: &Cancellation,
    ) -> impl Future<Output = Result<Self::Handle<Output>, BlockingError>> + Send
    where
        F: FnOnce() -> Output + Send + 'static,
        Output: Send + 'static;
}
