// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// The primitives the implementation uses; its loom model provides loom's.
mod sync {
    pub(super) use std::sync::{
        Mutex,
        atomic::{AtomicPtr, AtomicUsize, Ordering},
    };

    // The standard library's cell, with loom's interface.
    pub(super) struct UnsafeCell<T>(std::cell::UnsafeCell<T>);
    impl<T> UnsafeCell<T> {
        pub(super) const fn new(value: T) -> Self {
            Self(std::cell::UnsafeCell::new(value))
        }
        pub(super) fn with<R>(&self, f: impl FnOnce(*const T) -> R) -> R {
            f(self.0.get())
        }
        pub(super) fn with_mut<R>(&self, f: impl FnOnce(*mut T) -> R) -> R {
            f(self.0.get())
        }
    }
}

mod implementation;
pub(crate) use implementation::Listener;
pub(super) use implementation::Notification;

#[cfg(test)]
mod model;
#[cfg(test)]
mod tests;
