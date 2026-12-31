// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::sync::thread;
use std::{io, sync::Arc, task::Waker};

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
        .map(|handle| {
            let thread = handle.thread().clone();
            #[cfg(all(test, loom))]
            STARTED.with(|started| started.borrow_mut().push(handle));
            thread
        })
}

// The threads a loom model has started, which it joins before it drops what
// they shared: loom requires every access to one of its objects to happen
// before the object is dropped, and the standard library's `Arc` tells it
// nothing.
#[cfg(all(test, loom))]
crate::sync::thread_local! {
    static STARTED: std::cell::RefCell<Vec<thread::JoinHandle<()>>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// In a loom model, join every thread started on this one.
#[cfg(all(test, loom))]
pub(crate) fn join_started() {
    for handle in STARTED.with(|started| started.take()) {
        handle.join().unwrap();
    }
}
