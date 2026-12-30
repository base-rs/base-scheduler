// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A cooperative budget, in the manner of tokio's `coop`.
//!
//! An executor runs each task poll inside [`budget`], which gives the thread [`BUDGET_COUNT`] units. An operation
//! spends one, with [`poll_proceed`], before each attempt that can complete at once, and keeps it only if the attempt
//! makes progress: an attempt that would block, and so waits, gets it back, as in tokio's `coop`. Once the units are
//! spent, the operation wakes its task and returns `Pending`, and so does every later charged operation in the same
//! task poll, except that a refused due sleep or timer wait completes when polled again. A task whose operations are
//! always ready therefore still gives way to timers, the driver and other tasks, and its own timeouts still fire, while
//! a task whose operations wait spends nothing and parks. Outside a budget, as under another executor, the thread is
//! unconstrained.
//!
//! An operation whose caller treats `Pending` as "would block" must not be charged inside that caller's probe: the
//! caller charges each probe and polls it under [`unconstrained`], or it would wait for readiness it already has, and
//! retry, without end.

use std::{
    cell::Cell,
    future::Future,
    marker::PhantomData,
    pin::Pin,
    task::{Context, Poll},
};

#[cfg(test)]
mod tests;

/// The units each task poll is given: the charged operations it may complete before it gives way.
pub const BUDGET_COUNT: u32 = 128;

// Outside any budget. A charge still spends a unit, so that the hot path is one compare and one decrement, but 2^64
// charges on one thread outside a budget would take centuries.
const UNCONSTRAINED: u64 = u64::MAX;

thread_local! {
    static REMAINING: Cell<u64> = const { Cell::new(UNCONSTRAINED) };
}

// Restores the enclosing budget, also when the poll unwinds.
struct Restore(u64);

impl Drop for Restore {
    #[inline(always)]
    fn drop(&mut self) {
        REMAINING.with(|remaining| remaining.set(self.0));
    }
}

/// Run one task poll with a fresh budget, restoring the enclosing one afterwards, also when the poll unwinds.
#[inline(always)]
pub fn budget<R>(poll: impl FnOnce() -> R) -> R {
    let _restore = Restore(REMAINING.with(|remaining| remaining.replace(u64::from(BUDGET_COUNT))));
    poll()
}

/// Run `poll` without a budget, restoring the enclosing one afterwards. A timeout polls its timer this way, so that it
/// fires after its operation gave way.
#[inline(always)]
pub fn unconstrained<R>(poll: impl FnOnce() -> R) -> R {
    let _restore = Restore(REMAINING.with(|remaining| remaining.replace(UNCONSTRAINED)));
    poll()
}

/// A unit spent by [`poll_proceed`] on one attempt. [`made_progress`](Self::made_progress) keeps it spent; dropping it
/// instead gives it back, as an attempt that would block does before it waits.
///
/// It belongs to the thread's budget, so it is not `Send`: it lives within the poll that spent it.
#[must_use = "an attempt that completes must call `made_progress`; dropping the unit gives it back"]
pub struct Progress(PhantomData<*const ()>);

impl Progress {
    /// The attempt completed: keep the unit spent.
    #[inline(always)]
    pub fn made_progress(self) {
        std::mem::forget(self);
    }
}

impl Drop for Progress {
    // The attempt would block. Saturating, so that a unit given back outside the budget it came from cannot overflow
    // an unconstrained thread's count.
    #[inline(always)]
    fn drop(&mut self) {
        REMAINING.with(|remaining| remaining.set(remaining.get().saturating_add(1)));
    }
}

/// Spend one unit on an attempt that can complete at once, or, when none remain, wake the task and return `Pending`.
#[inline(always)]
pub fn poll_proceed(context: &mut Context<'_>) -> Poll<Progress> {
    REMAINING.with(|remaining| {
        let units = remaining.get();
        if units != 0 {
            remaining.set(units - 1);
            Poll::Ready(Progress(PhantomData))
        } else {
            exhausted(context)
        }
    })
}

/// Give back one unit for an attempt that kept it with [`Progress::made_progress`] and then waited after all, in the
/// same task poll that spent it: for an operation that learns it waits only deeper in a call that cannot hold the
/// guard, as the guard is not `Send`. Outside a budget it does nothing.
#[inline(always)]
pub fn refund() {
    REMAINING.with(|remaining| remaining.set(remaining.get().saturating_add(1)));
}

#[cold]
#[inline(never)]
fn exhausted(context: &mut Context<'_>) -> Poll<Progress> {
    context.waker().wake_by_ref();
    Poll::Pending
}

/// Await `operation` as one attempt that can complete at once: spend a unit before its first poll, giving way first
/// when none remain, keep it if that poll completes the operation, also with an error, and give it back if the
/// operation then waits.
///
/// For an attempt that can be made inline, take [`poll_proceed`]'s guard and settle it there instead: a whole async
/// body wrapped in `charge` measured dearer on its success path than the same body with the guard inside it.
#[inline(always)]
pub fn charge<F: Future>(operation: F) -> Charge<F> {
    Charge {
        operation,
        first: true,
    }
}

/// The future [`charge`] returns. A named future rather than an `async fn`, so that its success path is the charge and
/// the operation's poll alone.
#[must_use = "futures do nothing unless polled"]
pub struct Charge<F> {
    operation: F,
    first: bool,
}

impl<F: Future> Future for Charge<F> {
    type Output = F::Output;
    #[inline(always)]
    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<F::Output> {
        // SAFETY: `operation` is structurally pinned and `first` is not. Nothing outside this module reaches the
        // fields, and nothing here moves out of them: `operation` is only polled through this pin and dropped in
        // place with `Charge`. `Charge` has no `Drop` implementation and is not `repr(packed)`, and it is `Unpin`
        // only when `operation` is.
        let (operation, first) = unsafe {
            let this = self.get_unchecked_mut();
            (Pin::new_unchecked(&mut this.operation), &mut this.first)
        };
        if !*first {
            return operation.poll(context);
        }
        let progress = std::task::ready!(poll_proceed(context));
        *first = false;
        let poll = operation.poll(context);
        if poll.is_ready() {
            progress.made_progress();
        }
        poll
    }
}
