// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::TokioScheduler;
use base_scheduler::{Cancellation, Clock, OperationResult};
use std::{
    future::{Future, poll_fn},
    pin::pin,
    task::Poll,
    time::Instant,
};

/// Spends tokio's budget for a deadline that has passed before the first poll, as tokio's own sleep does. Refused, it
/// gives way once and completes when polled again, so that it still fires beside an operation that spends the budget
/// on every poll.
pub(crate) async fn elapsed() {
    let mut refused = false;
    poll_fn(|context| {
        if refused {
            return Poll::Ready(());
        }
        match tokio::task::coop::poll_proceed(context) {
            Poll::Ready(progress) => {
                progress.made_progress();
                Poll::Ready(())
            }
            Poll::Pending => {
                refused = true;
                Poll::Pending
            }
        }
    })
    .await
}

impl Clock for TokioScheduler {
    fn now(&self) -> Instant {
        let _scope = self.runtime.enter();
        tokio::time::Instant::now().into_std()
    }
    async fn sleep_until(
        &self,
        deadline: Instant,
        cancellation: &Cancellation,
    ) -> OperationResult<()> {
        cancellation.check()?;
        self.check_open()?;
        if self.now() >= deadline {
            elapsed().await;
            return Ok(());
        }
        // A sleep that waits is not charged: tokio's own sleep spends tokio's budget whenever it is polled, so, polled
        // after an operation that spends the budget on every poll, as a timeout's timer is, it would never fire.
        let sleep = {
            let _scope = self.runtime.enter();
            tokio::task::coop::unconstrained(tokio::time::sleep_until(
                tokio::time::Instant::from_std(deadline),
            ))
        };
        #[cfg(test)]
        let _registration = tests::Registration::new(&self.timers);
        let mut sleep = pin!(sleep);
        let mut cancelled = pin!(cancellation.cancelled());
        poll_fn(|context| {
            let _scope = self.runtime.enter();
            if sleep.as_mut().poll(context).is_ready() {
                return Poll::Ready(Ok(()));
            }
            if cancelled.as_mut().poll(context).is_ready() {
                return Poll::Ready(Err(base_scheduler::Cancelled.into()));
            }
            Poll::Pending
        })
        .await
    }
}

#[cfg(test)]
mod tests;
