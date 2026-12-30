// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A minimal executor for one future on the calling thread, which parks the thread while the future waits and counts
//! the wakes that unpark it: the cost of waking a waiting queue's task without a scheduler's own.

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};

struct Unpark {
    thread: Thread,
    wakes: AtomicU64,
}

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::Relaxed);
        self.thread.unpark();
    }
}

/// Run `future` to completion on this thread, returning its output and how many times it was woken.
pub fn block_on<F: Future>(future: F) -> (F::Output, u64) {
    let unpark = Arc::new(Unpark {
        thread: thread::current(),
        wakes: AtomicU64::new(0),
    });
    let waker = Waker::from(Arc::clone(&unpark));
    let mut context = Context::from_waker(&waker);
    let mut future = pin!(future);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return (output, unpark.wakes.load(Ordering::Relaxed));
        }
        thread::park();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::poll_fn;

    #[test]
    fn a_future_that_waits_is_polled_again_once_woken() {
        let mut polls = 0;
        let (output, wakes) = block_on(poll_fn(|context| {
            polls += 1;
            match polls {
                // Woken by value, then by reference, each from another thread.
                1 => {
                    let waker = context.waker().clone();
                    thread::spawn(move || waker.wake()).join().unwrap();
                    Poll::Pending
                }
                2 => {
                    let waker = context.waker().clone();
                    thread::spawn(move || waker.wake_by_ref()).join().unwrap();
                    Poll::Pending
                }
                _ => Poll::Ready(polls),
            }
        }));
        assert_eq!((output, wakes), (3, 2));
    }
}
