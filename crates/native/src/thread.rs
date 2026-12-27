// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use std::{io, sync::Arc, task::Waker, thread};

#[cfg(test)]
thread_local! {
    pub(crate) static FAIL_AFTER: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

/// A waker that unparks `thread`.
pub(crate) fn waker(thread: thread::Thread) -> Waker {
    Waker::from(Arc::new(Unparker(thread)))
}

struct Unparker(thread::Thread);

impl std::task::Wake for Unparker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
    // Without cloning the `Arc`, as workers wake the monitor through a shared reference.
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

/// Start a named thread, returning its handle.
pub(crate) fn start(name: &str, run: impl FnOnce() + Send + 'static) -> io::Result<thread::Thread> {
    #[cfg(test)]
    if let Some(remaining) = FAIL_AFTER.get() {
        FAIL_AFTER.set(remaining.checked_sub(1));
        if remaining == 0 {
            return Err(io::Error::other("injected thread startup failure"));
        }
    }
    thread::Builder::new()
        .name(name.into())
        .spawn(run)
        .map(|handle| handle.thread().clone())
}
