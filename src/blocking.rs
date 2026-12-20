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

    /// Submit a blocking operation, a closure, returning its owning completion handle once the operation is admitted.
    ///
    /// Implementations bound how many blocking operations are outstanding, running or queued to start, and start them in the order they were admitted. A call within the bound is admitted at once; a call beyond it waits here, in admission, and waiting calls are admitted in the order they began waiting, each as an outstanding operation finishes. A call is admitted before its operation starts, and its future is then ready with the handle, so the operation may wait for its caller, such as on a channel the caller sends to once it has the handle. Admission is lazy: an unpolled future submits nothing. Cancelling a waiting call, or dropping its future, removes it from the line and drops its closure without running it; cancellation returns `BlockingError::Cancelled`. A worker checks cancellation again before starting, and reports an operation it skips as `TaskError::Cancelled` through the handle; once the operation has started, cancellation never interrupts it or replaces its result. The closure may capture a cancellation clone to cooperate while running.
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
