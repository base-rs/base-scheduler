// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// The primitives of the workers' wake and sleep protocols: the standard
// library's, or loom's when the crate's tests are built with `--cfg loom`, a
// dev-dependency, so that the models in `worker/loom.rs` run the worker loop
// itself on loom's threads. Only what those protocols synchronize through comes
// from here: each worker's sleeping flag, the count of outstanding runnables,
// whether the scheduler has closed, the count of live task futures, the
// fences that pair them with the queues, the threads that park and unpark,
// and the thread-locals that tell a worker's own wakes from others. The queues,
// the tasks and the remaining atomics stay the standard library's, which loom
// runs as indivisible, sequentially consistent steps. Run the models with
// `RUSTFLAGS="--cfg loom" cargo test --release -p base-scheduler-native
// --no-default-features --lib worker::loom`.

#[cfg(not(all(test, loom)))]
pub(crate) use std::{
    sync::atomic::{AtomicBool, AtomicBool as SleepingFlag, AtomicUsize, fence},
    thread,
};

#[cfg(all(test, loom))]
pub(crate) use loom::sync::atomic::{AtomicBool, AtomicUsize, fence};

// LOOM: a worker's sleeping flag, whose owner's stores a model can run as
// swaps (`swap_sleeping_stores`), to avoid a false deadlock in loom 0.7.2.
//
// Loom keeps an atomic's modification order as a partial order and lets a
// read-modify-write read any store that no other store follows, without
// checking the reading thread's happens-before. When the owner's plain store
// is concurrent with a waker's swap, both can end up last, and a later swap
// that happens after the owner's next store can still read the waker's older
// value. C11 forbids that outcome, because each read-modify-write reads the
// store just before it in a total modification order. Here the owner would
// look awake to `wake_all` after it parked, and the model would report a
// deadlock that cannot happen. `loom_reads_a_store_coherence_forbids` in
// `worker/loom.rs` reproduces it with three threads. When every write after
// the flag's creation is a read-modify-write, loom's modification order stays
// total, and that outcome goes away. Models with one worker do not reach it
// and keep the real stores.
//
// The swap costs those models some of what they check. It reads the flag, so
// the owner's `SeqCst` fence after it acquires the waker whose swap it read,
// which the real store does not: a model running swaps cannot catch a waker
// that relies on its swap, instead of a fence of its own, to order its writes
// before the owner's recheck, as `TaskService::close` did. It uses `Release`,
// as loom treats a `SeqCst` store, so that the swap itself acquires nothing,
// and it continues a release sequence, which the real store does not.
//
// The real stores stay stores: a swap would change the idle path's code on
// AArch64, from `stlrb` to a call to an outlined swap on the default Linux
// target.
#[cfg(all(test, loom))]
pub(crate) struct SleepingFlag(AtomicBool);

#[cfg(all(test, loom))]
std::thread_local! {
    // Loom runs a model's threads on the test's own, so this holds for all of
    // them.
    static SWAPPED_STORES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Run the sleeping flags' stores as swaps in the models this thread checks
/// from now on, or as stores again.
#[cfg(all(test, loom))]
pub(crate) fn swap_sleeping_stores(swapped: bool) {
    SWAPPED_STORES.set(swapped);
}

#[cfg(all(test, loom))]
impl SleepingFlag {
    pub(crate) fn new(value: bool) -> Self {
        Self(AtomicBool::new(value))
    }

    pub(crate) fn load(&self, ordering: std::sync::atomic::Ordering) -> bool {
        self.0.load(ordering)
    }

    pub(crate) fn swap(&self, value: bool, ordering: std::sync::atomic::Ordering) -> bool {
        self.0.swap(value, ordering)
    }

    pub(crate) fn store(&self, value: bool, ordering: std::sync::atomic::Ordering) {
        if SWAPPED_STORES.get() {
            self.0.swap(value, std::sync::atomic::Ordering::Release);
        } else {
            self.0.store(value, ordering);
        }
    }
}

// Loom's thread-locals, one for each of its threads, which all run on one of
// the process's: declared as the standard library's are, whose `const`
// initializers loom's macro does not take.
#[cfg(all(test, loom))]
macro_rules! local_key {
    ($($(#[$attribute:meta])* static $name:ident: $type:ty = const { $initial:expr };)*) => {
        ::loom::thread_local! {
            $($(#[$attribute])* static $name: $type = $initial;)*
        }
    };
}
#[cfg(all(test, loom))]
pub(crate) use local_key as thread_local;

#[cfg(all(test, loom))]
pub(crate) mod thread {
    pub(crate) use loom::thread::{Builder, JoinHandle, Thread, current, park, yield_now};

    // Loom has no timed park. The models schedule no timers, so a worker's
    // wait has no deadline.
    pub(crate) fn park_timeout(_: std::time::Duration) {
        unreachable!("a loom model's workers have no timers to wait for");
    }

    // The standard library's thread-local cell accessors, which loom's keys
    // lack, for the worker's flags.
    pub(crate) trait LocalCell<T> {
        fn get(&'static self) -> T;
        fn set(&'static self, value: T);
        fn replace(&'static self, value: T) -> T;
    }

    impl<T: Copy + 'static> LocalCell<T> for loom::thread::LocalKey<std::cell::Cell<T>> {
        fn get(&'static self) -> T {
            self.with(std::cell::Cell::get)
        }
        fn set(&'static self, value: T) {
            self.with(|cell| cell.set(value));
        }
        fn replace(&'static self, value: T) -> T {
            self.with(|cell| cell.replace(value))
        }
    }
}
