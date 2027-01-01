// Released under the MIT License.
// Copyright, 2026-2027, by Samuel Williams.

// Synchronization primitives for code that loom checks: the standard
// library's, or loom's when the crate's own tests are built with `--cfg loom`,
// a dev-dependency. Built as a dependency, as for Native's models, the crate
// keeps the standard library's under `--cfg loom` too. The cell takes loom's
// closure interface in both, so that loom can track each access. `model` holds
// what loom models share. The queue uses them, as do the cancellation's event
// and the scoped spawn's join, which parks through `thread`; other modules can,
// by importing from here rather than from `std`.

#[cfg(not(all(test, loom)))]
pub(crate) use std::sync::{
    Arc, Mutex, MutexGuard,
    atomic::{AtomicBool, AtomicUsize, Ordering, fence},
};

#[cfg(not(all(test, loom)))]
pub(crate) use std::thread;

#[cfg(all(test, loom))]
pub(crate) use loom::thread;

#[cfg(all(test, loom))]
pub(crate) use loom::sync::{
    Arc, Mutex, MutexGuard,
    atomic::{AtomicBool, AtomicUsize, Ordering, fence},
};

#[cfg(all(test, loom))]
pub(crate) use loom::cell::UnsafeCell;

#[cfg(not(all(test, loom)))]
#[derive(Debug)]
pub(crate) struct UnsafeCell<T>(std::cell::UnsafeCell<T>);

#[cfg(not(all(test, loom)))]
impl<T> UnsafeCell<T> {
    #[inline(always)]
    pub(crate) const fn new(value: T) -> Self {
        Self(std::cell::UnsafeCell::new(value))
    }

    #[inline(always)]
    pub(crate) fn with<R>(&self, f: impl FnOnce(*const T) -> R) -> R {
        f(self.0.get())
    }

    #[inline(always)]
    pub(crate) fn with_mut<R>(&self, f: impl FnOnce(*mut T) -> R) -> R {
        f(self.0.get())
    }
}

// What loom models share: an executor for a loom thread, and a bounded
// exploration. Run models with
// `RUSTFLAGS="--cfg loom" cargo test --release --lib <module>::loom`.
#[cfg(all(test, loom))]
pub(crate) mod model {
    use super::Arc;
    use loom::sync::Notify;
    use std::future::Future;
    use std::pin::pin;
    use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};

    // Drive `future` on this loom thread. Unlike loom's own `block_on`, whose
    // waker's clones may carry another copy of its vtable, every waker it makes
    // shares one, so that `will_wake` holds for them as it does for a real
    // executor's.
    pub(crate) fn block_on<F: Future>(future: F) -> F::Output {
        let mut future = pin!(future);
        let notify = Arc::new(Notify::new());
        // SAFETY: The raw waker owns a count of the `Arc`, as the vtable expects.
        let waker = unsafe { Waker::from_raw(raw_waker(Arc::into_raw(notify.clone()))) };
        let mut context = Context::from_waker(&waker);
        loop {
            if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
                return output;
            }
            notify.wait();
        }
    }

    static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake_by_ref, drop_waker);

    fn raw_waker(notify: *const Notify) -> RawWaker {
        RawWaker::new(notify.cast(), &VTABLE)
    }

    unsafe fn clone(data: *const ()) -> RawWaker {
        // SAFETY: `data` is a counted `Arc<Notify>`.
        unsafe { Arc::increment_strong_count(data.cast::<Notify>()) };
        raw_waker(data.cast())
    }

    unsafe fn wake(data: *const ()) {
        // SAFETY: As for `clone`; this consumes the count.
        unsafe { Arc::from_raw(data.cast::<Notify>()) }.notify();
    }

    unsafe fn wake_by_ref(data: *const ()) {
        // SAFETY: As for `clone`.
        unsafe { &*data.cast::<Notify>() }.notify();
    }

    unsafe fn drop_waker(data: *const ()) {
        // SAFETY: As for `wake`.
        drop(unsafe { Arc::from_raw(data.cast::<Notify>()) });
    }

    // Explore `body` with at most `preemptions` forced switches between threads
    // in each interleaving, bounding models of three threads to minutes.
    pub(crate) fn model(preemptions: usize, body: impl Fn() + Sync + Send + 'static) {
        let mut builder = loom::model::Builder::new();
        builder.preemption_bound = Some(preemptions);
        builder.check(body);
    }
}
