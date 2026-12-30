// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use std::{
    future::Future,
    io,
    pin::Pin,
    sync::{Mutex, MutexGuard, PoisonError},
    task::{Context, Poll, Waker},
};

/// Wakes the reads waiting on a socket when the scheduler shuts the socket's reads down.
///
/// Windows reports a read shutdown to no read already waiting, as neither its readiness reactor nor the receive in flight sees it, while every receive that begins after it fails with `WSAESHUTDOWN`. Waking a waiting read so that it receives again therefore completes it. A shutdown made through another handle to the socket is not seen here.
#[derive(Debug, Default)]
pub(crate) struct ReadShutdown(Mutex<Waiters>);

/// Whether the reads are shut down, and the wakers of the waits parked until they are, in slots that each wait keeps until it is dropped; the slots are reused, so parking allocates only when more waits park at once than ever before.
#[derive(Debug, Default)]
struct Waiters {
    shut: bool,
    wakers: Vec<Option<Waker>>,
}

impl ReadShutdown {
    fn waiters(&self) -> MutexGuard<'_, Waiters> {
        // A waker that panicked while being cloned leaves only its own slot stale.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether the scheduler has shut the socket's reads down.
    pub(crate) fn is_shut(&self) -> bool {
        self.waiters().shut
    }

    /// Record that the socket's reads are shut down, and wake every wait parked until they are.
    pub(crate) fn shut(&self) {
        let wakers = {
            let mut waiters = self.waiters();
            waiters.shut = true;
            std::mem::take(&mut waiters.wakers)
        };
        wakers.into_iter().flatten().for_each(Waker::wake);
    }

    /// Wait for `ready`, or until the reads are shut down, which sets `seen`. An operation passes the same `seen` to each of its waits, so after a shutdown it attempts once more on the shutdown alone, then waits for readiness again, instead of attempting without end while its syscall still would block.
    ///
    /// The wait borrows `ready`, which its caller pins, so that it adds only a few words to the caller's future. A wait whose readiness completes at its first poll never parks here.
    pub(crate) fn or_ready<'a, F>(
        &'a self,
        ready: Pin<&'a mut F>,
        seen: &'a mut bool,
    ) -> OrReady<'a, F>
    where
        F: Future<Output = io::Result<()>>,
    {
        OrReady {
            shutdown: self,
            ready,
            seen,
            slot: UNPARKED,
        }
    }
}

/// The future [`ReadShutdown::or_ready`] returns.
pub(crate) struct OrReady<'a, F> {
    shutdown: &'a ReadShutdown,
    ready: Pin<&'a mut F>,
    seen: &'a mut bool,
    /// This wait's slot among the parked wakers once it has parked, and `UNPARKED` until then.
    slot: usize,
}

const UNPARKED: usize = usize::MAX;

impl<F: Future<Output = io::Result<()>>> Future for OrReady<'_, F> {
    type Output = io::Result<()>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if let Poll::Ready(result) = this.ready.as_mut().poll(context) {
            return Poll::Ready(result);
        }
        if *this.seen {
            return Poll::Pending;
        }
        this.park(context)
    }
}

impl<F> OrReady<'_, F> {
    // Kept out of line, with `release`, so that a wait whose readiness completes carries none of the locking.
    #[inline(never)]
    fn park(&mut self, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut replaced = None;
        let mut waiters = self.shutdown.waiters();
        if waiters.shut {
            *self.seen = true;
            return Poll::Ready(Ok(()));
        }
        match waiters.wakers.get_mut(self.slot).and_then(Option::as_mut) {
            // A waker replaced is dropped after the lock is released.
            Some(waker) => {
                if !waker.will_wake(context.waker()) {
                    replaced = Some(std::mem::replace(waker, context.waker().clone()));
                }
            }
            None => {
                let waker = Some(context.waker().clone());
                self.slot = match waiters.wakers.iter().position(Option::is_none) {
                    Some(slot) => {
                        waiters.wakers[slot] = waker;
                        slot
                    }
                    None => {
                        waiters.wakers.push(waker);
                        waiters.wakers.len() - 1
                    }
                };
            }
        }
        drop(waiters);
        drop(replaced);
        Poll::Pending
    }

    #[inline(never)]
    fn release(&self) {
        // The shutdown takes every slot, so a wait it woke finds none.
        let waker = self
            .shutdown
            .waiters()
            .wakers
            .get_mut(self.slot)
            .and_then(Option::take);
        drop(waker);
    }
}

impl<F> Drop for OrReady<'_, F> {
    fn drop(&mut self) {
        if self.slot != UNPARKED {
            self.release();
        }
    }
}

#[cfg(test)]
mod tests;
