// Released under the MIT License.
// Copyright, 2026-2027, by Samuel Williams.

use crate::Cancellation;
use crate::cancellation::Recycled;
use std::collections::VecDeque;

/// A pool of one parent's finished children, renewed for new work by its single owner: every method takes `&mut self`.
///
/// An owner that gives each of a run of jobs a child of one signal, such as an HTTP/2 connection's driver giving each of its streams one, takes each job's signal from [`child`](Self::child) and gives it back to [`recycle`](Self::recycle) once the job is done. `child` [renews](Cancellation::renew) the oldest spare, which takes no lock and allocates nothing, where a new child takes two locks and an allocation, and dropping it a third lock. A spare still held, as by a handler that has not dropped its clone, goes to the back to be tried again later, or is dropped if the pool is full, and the job gets a new child instead. `child` tries one spare only, so it never scans.
///
/// At most `spare_count_limit` spares are kept: when the pool is full, `recycle` drops the oldest. Spares keep their places among the parent's children, so the parent's cancellation and stop requests reach them, and the children renewed from them, as they would new children. Each spare holds its node, about 200 bytes, until it is renewed or dropped, or the pool is dropped.
///
/// ```
/// use base_scheduler::{Cancellation, CancellationPool};
///
/// let connection = Cancellation::new();
/// let mut streams = CancellationPool::new(connection.clone(), 128);
/// let stream = streams.child();
/// let handler = stream.clone();
/// streams.recycle(stream);
/// // The handler still holds the first stream's signal, so the next stream gets a new child.
/// let next = streams.child();
/// drop(handler);
/// streams.recycle(next);
/// // Now the first is renewed: fresh, and still a child of the connection.
/// let renewed = streams.child();
/// assert!(!renewed.is_cancelled());
/// connection.cancel();
/// assert!(renewed.is_cancelled());
/// ```
pub struct CancellationPool {
    parent: Cancellation,
    // Oldest first.
    spares: VecDeque<Cancellation>,
    spare_count_limit: usize,
}

impl CancellationPool {
    /// Create an empty pool of `parent`'s children, which keeps at most `spare_count_limit` spares. A limit of zero keeps none: [`child`](Self::child) makes a new child each time, and [`recycle`](Self::recycle) drops what it is given.
    pub fn new(parent: Cancellation, spare_count_limit: usize) -> Self {
        Self {
            parent,
            spares: VecDeque::new(),
            spare_count_limit,
        }
    }

    /// A child of the pool's parent for new work: the oldest spare, renewed, or a new child of the parent.
    ///
    /// It tries one spare. A spare that is still held goes to the back to be tried again later, unless the pool is full: then it is dropped, so that a signal held for good, as by a long-lived task, cannot keep a slot forever. A spare cancelled or stopped meanwhile, as by its parent, is dropped, since it can never be renewed. Either way the parent's new child is returned, which starts cancelled or stopping if the parent is. Renewing allocates nothing.
    #[inline]
    pub fn child(&mut self) -> Cancellation {
        if let Some(mut spare) = self.spares.pop_front() {
            if spare.renew() {
                return spare;
            }
            // Pushed back from a full pool, a spare held for good, as by a long-lived task,
            // would keep a slot forever; dropped, while held, it is a decrement.
            if !spare.is_cancelled() && self.spares.len() + 1 < self.spare_count_limit {
                self.spares.push_back(spare);
            }
        }
        self.parent.child()
    }

    /// Keep a finished child of the pool's parent for new work, dropping the oldest spare when the pool is full. Clones of it may still be held: it is renewed only once they are gone.
    ///
    /// A cancelled or stopping child, such as a reset stream's, is dropped, since it can never be renewed. Only a plain, unwatched, active child of the pool's parent, as [`child`](Self::child) gives out, is kept: another parent's child, a deferred child, a watched value or [`never`](Cancellation::never) is dropped too, and fails a debug assertion, since `child` would hand out another parent's child or a deferred child as this parent's, and could never renew a watched value or `never`. Keeping a spare allocates only while the pool grows towards its largest size.
    #[inline]
    pub fn recycle(&mut self, signal: Cancellation) {
        match signal.recycled_for(&self.parent) {
            Recycled::Spare => {
                if self.spares.len() == self.spare_count_limit {
                    // Full: the oldest goes. With a limit of zero there is none, and nothing is kept.
                    if self.spares.pop_front().is_none() {
                        return;
                    }
                }
                self.spares.push_back(signal);
            }
            Recycled::Finished => {}
            Recycled::Foreign => debug_assert!(
                false,
                "a recycled signal must be a plain, unwatched child of the pool's parent, as `child` gives out"
            ),
        }
    }
}

#[cfg(test)]
mod tests;
