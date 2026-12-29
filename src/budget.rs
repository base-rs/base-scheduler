// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A cooperative budget, in the manner of tokio's `coop`.
//!
//! An executor runs each task poll inside [`budget`], which gives the thread [`BUDGET_COUNT`] units. Each operation
//! that can complete without waiting calls [`poll_proceed`] once, before its first attempt. Once the units are spent,
//! the operation wakes its task and returns `Pending`, and so does every later charged operation in the same task poll,
//! except that a refused due sleep or timer wait completes when polled again.
//! A task whose operations are always ready therefore still gives way to timers, the driver and other tasks, and its
//! own timeouts still fire. Outside a budget, as under another executor, the thread is unconstrained.
//!
//! An operation whose caller treats `Pending` as "would block" must not be charged inside that caller's probe: it
//! charges once at its top and polls the probe under [`unconstrained`], or the caller would wait for readiness it
//! already has, and retry, without end.

use std::{
    cell::Cell,
    future::poll_fn,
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

/// Spend one unit, or, when none remain, wake the task and return `Pending`.
#[inline(always)]
pub fn poll_proceed(context: &mut Context<'_>) -> Poll<()> {
    REMAINING.with(|remaining| {
        let units = remaining.get();
        if units != 0 {
            remaining.set(units - 1);
            Poll::Ready(())
        } else {
            exhausted(context)
        }
    })
}

#[cold]
#[inline(never)]
fn exhausted(context: &mut Context<'_>) -> Poll<()> {
    context.waker().wake_by_ref();
    Poll::Pending
}

/// Spend one unit, giving way first when none remain.
#[inline(always)]
pub async fn proceed() {
    poll_fn(poll_proceed).await
}
