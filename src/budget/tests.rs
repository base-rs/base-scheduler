// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::*;
use std::{
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Wake, Waker},
};

// Counts its wakes.
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

fn counting() -> (Arc<Wakes>, Waker) {
    let wakes = Arc::new(Wakes(AtomicUsize::new(0)));
    (Arc::clone(&wakes), Waker::from(Arc::clone(&wakes)))
}

// Spends units until a charge is refused, and returns how many were granted, up to `limit`.
fn granted(context: &mut Context<'_>, limit: usize) -> usize {
    (0..limit)
        .take_while(|_| poll_proceed(context).is_ready())
        .count()
}

#[test]
fn a_thread_outside_any_budget_is_never_refused() {
    let (wakes, waker) = counting();
    let mut context = Context::from_waker(&waker);
    assert_eq!(granted(&mut context, 10_000), 10_000);
    assert_eq!(wakes.0.load(Ordering::Relaxed), 0);
}

#[test]
fn a_thread_outside_any_budget_cannot_run_out_in_practice() {
    let (_wakes, waker) = counting();
    let mut context = Context::from_waker(&waker);
    assert!(poll_proceed(&mut context).is_ready());
    // At one charge a nanosecond, 2^63 units last almost three centuries; 2^32 would last four seconds.
    assert!(REMAINING.with(Cell::get) >= 1 << 63);
    // An unconstrained poll inside a budget is just as unlimited.
    budget(|| unconstrained(|| assert!(REMAINING.with(Cell::get) >= 1 << 63)));
}

#[test]
fn a_budget_grants_its_units_then_refuses_and_wakes_until_it_ends() {
    let (wakes, waker) = counting();
    let mut context = Context::from_waker(&waker);
    budget(|| {
        assert_eq!(granted(&mut context, 10_000), BUDGET_COUNT as usize);
        assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
        // Strict: an exhausted poll stays exhausted, waking the task on each refusal.
        assert!(poll_proceed(&mut context).is_pending());
        assert_eq!(wakes.0.load(Ordering::Relaxed), 2);
    });
    // The next poll gets a fresh budget, and after it the thread is unconstrained again.
    budget(|| assert_eq!(granted(&mut context, 10_000), BUDGET_COUNT as usize));
    assert_eq!(granted(&mut context, 10_000), 10_000);
}

#[test]
fn a_nested_budget_restores_the_enclosing_one() {
    let (_wakes, waker) = counting();
    let mut context = Context::from_waker(&waker);
    budget(|| {
        assert_eq!(granted(&mut context, 3), 3);
        budget(|| assert_eq!(granted(&mut context, 10_000), BUDGET_COUNT as usize));
        assert_eq!(granted(&mut context, 10_000), BUDGET_COUNT as usize - 3);
    });
}

#[test]
fn a_budget_is_restored_when_its_poll_unwinds() {
    let (_wakes, waker) = counting();
    let mut context = Context::from_waker(&waker);
    budget(|| {
        assert!(poll_proceed(&mut context).is_ready());
        let unwound = catch_unwind(AssertUnwindSafe(|| {
            budget(|| {
                assert_eq!(granted(&mut context, 10_000), BUDGET_COUNT as usize);
                panic!("unwinding out of a budget");
            })
        }));
        assert!(unwound.is_err());
        assert_eq!(granted(&mut context, 10_000), BUDGET_COUNT as usize - 1);
    });
}

#[test]
fn an_unconstrained_poll_proceeds_inside_an_exhausted_budget() {
    let (wakes, waker) = counting();
    let mut context = Context::from_waker(&waker);
    budget(|| {
        assert_eq!(granted(&mut context, 10_000), BUDGET_COUNT as usize);
        assert_eq!(unconstrained(|| granted(&mut context, 10_000)), 10_000);
        assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
        // The enclosing budget is still spent.
        assert!(poll_proceed(&mut context).is_pending());
    });
}

#[test]
fn proceed_gives_way_once_the_budget_is_spent() {
    let (wakes, waker) = counting();
    let mut context = Context::from_waker(&waker);
    let mut refused = pin!(proceed());
    budget(|| {
        for _ in 0..BUDGET_COUNT {
            assert!(pin!(proceed()).poll(&mut context).is_ready());
        }
        assert!(refused.as_mut().poll(&mut context).is_pending());
        assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
    });
    // Polled again in a later task poll, the refused future proceeds.
    assert!(budget(|| refused.as_mut().poll(&mut context)).is_ready());
}
