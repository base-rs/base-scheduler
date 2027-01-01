// Released under the MIT License.
// Copyright, 2027, by Samuel Williams.

// Loom models of the scope's join: whatever order a scope's tasks finish in,
// relative to the root and to each other, `scope` returns only after every
// task's future has been destroyed, and everything a task did happens before
// the code after `scope`. The tasks borrow loom cells from the model's stack,
// so loom reports any access that the join does not order before the caller's.
// Each model is exhaustive, without a preemption bound: the two with three
// threads take seconds. Run with
// `RUSTFLAGS="--cfg loom" cargo test --release --lib spawn_scoped::loom`.

use super::{ScopeToken, SpawnScoped};
use crate::SpawnError;
use crate::sync::UnsafeCell;
use crate::sync::model::block_on;
use loom::{model, thread};
use std::future::{Future, poll_fn};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::pin::Pin;
use std::sync::{Mutex, Once};
use std::task::{Context, Poll};

type Erased = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

// A backend that runs each scoped task to completion on its own loom thread,
// then destroys it and releases its token. Its list of threads is the standard
// library's, which loom does not track: nothing yields while it is locked.
#[derive(Default)]
struct Threads {
    started: Mutex<Vec<thread::JoinHandle<()>>>,
}

impl Threads {
    // Join every task's thread, once the model has checked what follows the
    // scope, so that the join orders nothing those checks rely on.
    fn join(&self) {
        // Joined one at a time, since a task may still be starting another,
        // and without the lock, which that task would need.
        loop {
            let next = self.started.lock().unwrap().pop();
            let Some(handle) = next else { break };
            handle.join().unwrap();
        }
    }
}

// SAFETY: Each task's future is polled and destroyed on its own thread before
// that thread releases the task's token, and nothing else holds the future.
unsafe impl SpawnScoped for Threads {
    type ScopedHandle = ();

    unsafe fn spawn_unchecked<F>(&self, future: F, token: ScopeToken) -> Result<(), SpawnError>
    where
        F: Future<Output = ()> + Send,
    {
        // SAFETY: The caller keeps what `future` borrows valid until `token` is
        // released, which the thread does only after destroying the future.
        let future = unsafe {
            std::mem::transmute::<Pin<Box<dyn Future<Output = ()> + Send + '_>>, Erased>(Box::pin(
                future,
            ))
        };
        let handle = thread::spawn(move || {
            block_on(future);
            drop(token);
        });
        self.started.lock().unwrap().push(handle);
        Ok(())
    }
}

// Data on the model's stack that a task writes and the scope's caller reads.
#[derive(Default)]
struct Record(UnsafeCell<usize>);

// SAFETY: Loom checks that every access to the cell happens before or after
// every other: one task writes it, then the scope's caller reads it.
unsafe impl Sync for Record {}

impl Record {
    // The count recorded, read as the scope's caller does once `scope` has
    // returned.
    fn count(&self) -> usize {
        // SAFETY: Loom reports the read if a task's write is not ordered before it.
        self.0.with(|count| unsafe { *count })
    }
}

// A task's future that completes when first polled, and records its own
// destruction in borrowed data, after the task has delivered its output.
struct Recording<'a>(&'a Record);

impl Future for Recording<'_> {
    type Output = ();
    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
        Poll::Ready(())
    }
}

impl Drop for Recording<'_> {
    fn drop(&mut self) {
        // SAFETY: Each record is written by one task, then read after the scope;
        // loom reports the write if nothing orders it before the read.
        self.0.0.with_mut(|count| unsafe { *count += 1 });
    }
}

// The root awaits its task's output and returns, while the task's thread may
// not yet have destroyed its future: the scope waits for that destruction.
#[test]
fn a_scope_waits_for_an_awaited_task_to_be_destroyed() {
    model(|| {
        let threads = Threads::default();
        let borrowed = Record::default();
        threads.scope(async |scope| {
            scope.spawn(Recording(&borrowed)).unwrap().await.unwrap();
        });
        assert_eq!(borrowed.count(), 1);
        threads.join();
    });
}

// The root drops its task's handle without awaiting it, racing the task's
// completion, and returns at once: the scope waits for the task, whichever of
// the two takes the abandoned output.
#[test]
fn a_scope_waits_for_a_task_whose_handle_was_dropped() {
    model(|| {
        let threads = Threads::default();
        let borrowed = Record::default();
        threads.scope(async |scope| {
            drop(scope.spawn(Recording(&borrowed)).unwrap());
        });
        assert_eq!(borrowed.count(), 1);
        threads.join();
    });
}

// The root joins two tasks' handles, so a task that has delivered its output
// may wake the root's waker only after the root has returned and the scope is
// waiting, while the task's token is still live: the root's thread, which the
// waker unparks, is the scope's, so the join must check the count again after
// an unpark that the final release did not make.
#[test]
fn a_scope_keeps_waiting_when_a_task_wakes_the_root_late() {
    model(|| {
        let threads = Threads::default();
        let (first, second) = (Record::default(), Record::default());
        threads.scope(async |scope| {
            let mut tasks = [
                Some(scope.spawn(Recording(&first)).unwrap()),
                Some(scope.spawn(Recording(&second)).unwrap()),
            ];
            poll_fn(|context| {
                for slot in &mut tasks {
                    if let Some(task) = slot
                        && let Poll::Ready(output) = Pin::new(task).poll(context)
                    {
                        output.unwrap();
                        *slot = None;
                    }
                }
                if tasks.iter().all(Option::is_none) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;
        });
        assert_eq!((first.count(), second.count()), (1, 1));
        threads.join();
    });
}

// A task spawns another into the scope, while the root may already have
// returned and the scope may be waiting, then ends without awaiting it: the
// count rises from a task's thread, and the scope waits for both.
#[test]
fn a_scope_waits_for_a_task_spawned_by_another_task() {
    model(|| {
        let threads = Threads::default();
        let (first, second) = (Record::default(), Record::default());
        threads.scope(async |scope| {
            let (first, second) = (&first, &second);
            drop(
                scope
                    .spawn(async move {
                        drop(scope.spawn(Recording(second)).unwrap());
                        drop(Recording(first));
                    })
                    .unwrap(),
            );
        });
        assert_eq!((first.count(), second.count()), (1, 1));
        threads.join();
    });
}

const UNOBSERVED: &str = "a scoped task panicked and its panic was not observed";

// Keep the scope's expected panic out of the test output, which would
// otherwise repeat it for every interleaving.
fn quiet_unobserved_panics() {
    static QUIET: Once = Once::new();
    QUIET.call_once(|| {
        let report = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            if info.payload().downcast_ref::<&str>() != Some(&UNOBSERVED) {
                report(info);
            }
        }));
    });
}

// A task panics while the root drops its handle: whichever of the two finds
// the panic unobserved, the root's thread or the task's, the scope sees its
// record once it has joined the task, and panics.
#[test]
fn a_scope_reports_a_panic_its_task_handle_did_not_observe() {
    quiet_unobserved_panics();
    model(|| {
        let threads = Threads::default();
        let unwound = catch_unwind(AssertUnwindSafe(|| {
            threads.scope(async |scope| {
                // Unwound without the panic hook, which would report it for
                // every interleaving.
                drop(scope.spawn(async { resume_unwind(Box::new(())) }).unwrap());
            })
        }));
        let panic = unwound.expect_err("the scope did not report the task's panic");
        assert_eq!(panic.downcast_ref::<&str>(), Some(&UNOBSERVED));
        threads.join();
    });
}
