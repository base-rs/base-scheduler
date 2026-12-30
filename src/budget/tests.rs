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

// Spends units on attempts that complete, until a charge is refused, and returns how many were granted, up to `limit`.
fn granted(context: &mut Context<'_>, limit: usize) -> usize {
    (0..limit)
        .take_while(|_| {
            poll_proceed(context)
                .map(Progress::made_progress)
                .is_ready()
        })
        .count()
}

fn remaining() -> u64 {
    REMAINING.with(Cell::get)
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
    assert!(
        poll_proceed(&mut context)
            .map(Progress::made_progress)
            .is_ready()
    );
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
        assert!(
            poll_proceed(&mut context)
                .map(Progress::made_progress)
                .is_ready()
        );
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
fn an_attempt_that_would_block_gives_its_unit_back() {
    let (wakes, waker) = counting();
    let mut context = Context::from_waker(&waker);
    budget(|| {
        // Far more attempts than units, each of which would block, spend nothing.
        for _ in 0..10 * BUDGET_COUNT {
            let Poll::Ready(progress) = poll_proceed(&mut context) else {
                panic!("an attempt was refused although every earlier one gave its unit back");
            };
            drop(progress);
        }
        assert_eq!(remaining(), u64::from(BUDGET_COUNT));
        assert_eq!(wakes.0.load(Ordering::Relaxed), 0);
        assert_eq!(granted(&mut context, 10_000), BUDGET_COUNT as usize);
    });
}

#[test]
fn a_unit_given_back_outside_its_budget_cannot_overflow() {
    let (_wakes, waker) = counting();
    let mut context = Context::from_waker(&waker);
    let Poll::Ready(progress) = budget(|| poll_proceed(&mut context)) else {
        panic!("a fresh budget refused its first attempt");
    };
    // The thread is unconstrained again, with every unit.
    assert_eq!(remaining(), UNCONSTRAINED);
    drop(progress);
    assert_eq!(remaining(), UNCONSTRAINED);
}

// Completes on its `polls`th poll; earlier polls wake the task and wait.
fn completes_on(polls: usize) -> impl Future<Output = usize> {
    let mut polled = 0;
    std::future::poll_fn(move |context| {
        polled += 1;
        if polled < polls {
            context.waker().wake_by_ref();
            Poll::Pending
        } else {
            Poll::Ready(polled)
        }
    })
}

#[test]
fn a_charged_operation_keeps_its_unit_only_if_its_first_poll_completes() {
    let (_wakes, waker) = counting();
    let mut context = Context::from_waker(&waker);
    budget(|| {
        assert_eq!(
            pin!(charge(completes_on(1))).poll(&mut context),
            Poll::Ready(1)
        );
        assert_eq!(remaining(), u64::from(BUDGET_COUNT) - 1);
        let mut waiting = pin!(charge(completes_on(2)));
        assert!(waiting.as_mut().poll(&mut context).is_pending());
        assert_eq!(remaining(), u64::from(BUDGET_COUNT) - 1);
        // Completing after its wait, it spends nothing more.
        assert_eq!(waiting.as_mut().poll(&mut context), Poll::Ready(2));
        assert_eq!(remaining(), u64::from(BUDGET_COUNT) - 1);
    });
}

#[test]
fn a_charged_operation_gives_way_once_the_budget_is_spent() {
    let (wakes, waker) = counting();
    let mut context = Context::from_waker(&waker);
    let mut refused = pin!(charge(completes_on(1)));
    budget(|| {
        for _ in 0..BUDGET_COUNT {
            assert!(pin!(charge(completes_on(1))).poll(&mut context).is_ready());
        }
        assert!(refused.as_mut().poll(&mut context).is_pending());
        assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
    });
    // Polled again in a later task poll, the refused operation is polled for the first time, and completes.
    assert_eq!(
        budget(|| refused.as_mut().poll(&mut context)),
        Poll::Ready(1)
    );
}

// An operation that borrows its own state across each `Pending`, as an async block does: `!Unpin`, so that `Charge`'s
// projection is checked against a pinned future that refers to itself. Waits `yields` polls, then completes with 7.
async fn self_referential(yields: usize) -> u8 {
    let local = [7u8; 4];
    let borrowed = &local;
    let mut left = yields;
    std::future::poll_fn(|context| {
        if left == 0 {
            Poll::Ready(())
        } else {
            left -= 1;
            context.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
    borrowed[0]
}

#[test]
fn charge_pins_a_self_referential_operation() {
    let (_wakes, waker) = counting();
    let mut context = Context::from_waker(&waker);
    budget(|| {
        // Pending through the charged first poll, given back, then Ready through the pass-through.
        let mut waiting = pin!(charge(self_referential(2)));
        assert!(waiting.as_mut().poll(&mut context).is_pending());
        assert_eq!(remaining(), u64::from(BUDGET_COUNT));
        assert!(waiting.as_mut().poll(&mut context).is_pending());
        assert_eq!(waiting.as_mut().poll(&mut context), Poll::Ready(7));
        assert_eq!(remaining(), u64::from(BUDGET_COUNT));
        // Ready on its charged first poll keeps the unit.
        assert_eq!(
            pin!(charge(self_referential(0))).poll(&mut context),
            Poll::Ready(7)
        );
        assert_eq!(remaining(), u64::from(BUDGET_COUNT) - 1);
        // Dropped in place while its operation is suspended, holding its borrow.
        let mut dropped = Box::pin(charge(self_referential(1)));
        assert!(dropped.as_mut().poll(&mut context).is_pending());
        drop(dropped);
    });
    // Refused first, then polled in a later budget: Pending, then Ready.
    let mut refused = Box::pin(charge(self_referential(1)));
    budget(|| {
        while granted(&mut context, 1) == 1 {}
        assert!(refused.as_mut().poll(&mut context).is_pending());
    });
    budget(|| {
        assert!(refused.as_mut().poll(&mut context).is_pending());
        assert_eq!(remaining(), u64::from(BUDGET_COUNT));
        assert_eq!(refused.as_mut().poll(&mut context), Poll::Ready(7));
    });
}

#[test]
fn a_refund_gives_back_one_unit_and_nothing_outside_a_budget() {
    let (_wakes, waker) = counting();
    let mut context = Context::from_waker(&waker);
    budget(|| {
        let Poll::Ready(progress) = poll_proceed(&mut context) else {
            panic!("a fresh budget refused its first attempt");
        };
        progress.made_progress();
        assert_eq!(remaining(), u64::from(BUDGET_COUNT) - 1);
        refund();
        assert_eq!(remaining(), u64::from(BUDGET_COUNT));
    });
    refund();
    assert_eq!(remaining(), UNCONSTRAINED);
}
