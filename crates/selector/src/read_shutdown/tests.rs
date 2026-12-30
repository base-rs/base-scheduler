// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::*;
use std::{
    cell::Cell,
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::Wake,
};

#[derive(Default)]
struct Wakes(AtomicUsize);
impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}
impl Wakes {
    fn count(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

// A readiness wait that stays pending until `ready` holds a result, counting its polls.
fn pending_until<'a>(
    ready: &'a Cell<Option<io::Result<()>>>,
    polls: &'a AtomicUsize,
) -> impl Future<Output = io::Result<()>> + 'a {
    std::future::poll_fn(move |_| {
        polls.fetch_add(1, Ordering::Relaxed);
        match ready.take() {
            Some(result) => Poll::Ready(result),
            None => Poll::Pending,
        }
    })
}

fn poll<F: Future + Unpin>(future: &mut F, wakes: &Arc<Wakes>) -> Poll<F::Output> {
    Pin::new(future).poll(&mut Context::from_waker(&Waker::from(Arc::clone(wakes))))
}

#[test]
fn a_wait_ready_at_its_first_poll_does_not_park() {
    let shutdown = ReadShutdown::default();
    let (ready, polls) = (Cell::new(Some(Ok(()))), AtomicUsize::new(0));
    let mut seen = false;
    let wakes = Arc::default();
    let mut readiness = pin!(pending_until(&ready, &polls));
    let mut wait = shutdown.or_ready(readiness.as_mut(), &mut seen);
    assert!(matches!(poll(&mut wait, &wakes), Poll::Ready(Ok(()))));
    assert!(shutdown.waiters().wakers.is_empty());
}

#[test]
fn a_shutdown_wakes_a_parked_wait() {
    let shutdown = ReadShutdown::default();
    let (ready, polls) = (Cell::new(None), AtomicUsize::new(0));
    let mut seen = false;
    let wakes = Arc::<Wakes>::default();
    let mut readiness = pin!(pending_until(&ready, &polls));
    let mut wait = shutdown.or_ready(readiness.as_mut(), &mut seen);
    assert!(poll(&mut wait, &wakes).is_pending());
    shutdown.shut();
    assert_eq!(wakes.count(), 1);
}

#[test]
fn a_shutdown_wakes_every_parked_wait() {
    let shutdown = ReadShutdown::default();
    let (ready, polls) = (Cell::new(None), AtomicUsize::new(0));
    let (mut first_seen, mut second_seen) = (false, false);
    let (first_wakes, second_wakes) = (Arc::<Wakes>::default(), Arc::<Wakes>::default());
    let mut first_readiness = pin!(pending_until(&ready, &polls));
    let mut first = shutdown.or_ready(first_readiness.as_mut(), &mut first_seen);
    let mut second_readiness = pin!(pending_until(&ready, &polls));
    let mut second = shutdown.or_ready(second_readiness.as_mut(), &mut second_seen);
    assert!(poll(&mut first, &first_wakes).is_pending());
    assert!(poll(&mut second, &second_wakes).is_pending());
    shutdown.shut();
    assert_eq!((first_wakes.count(), second_wakes.count()), (1, 1));
}

#[test]
fn a_woken_wait_completes_and_records_the_shutdown() {
    let shutdown = ReadShutdown::default();
    let (ready, polls) = (Cell::new(None), AtomicUsize::new(0));
    let mut seen = false;
    let wakes = Arc::default();
    {
        let mut readiness = pin!(pending_until(&ready, &polls));
        let mut wait = shutdown.or_ready(readiness.as_mut(), &mut seen);
        assert!(poll(&mut wait, &wakes).is_pending());
        shutdown.shut();
        assert!(matches!(poll(&mut wait, &wakes), Poll::Ready(Ok(()))));
    }
    assert!(seen);
}

#[test]
fn a_wait_that_begins_after_a_shutdown_completes_at_its_first_poll() {
    let shutdown = ReadShutdown::default();
    shutdown.shut();
    let (ready, polls) = (Cell::new(None), AtomicUsize::new(0));
    let mut seen = false;
    let wakes = Arc::default();
    {
        let mut readiness = pin!(pending_until(&ready, &polls));
        let mut wait = shutdown.or_ready(readiness.as_mut(), &mut seen);
        assert!(matches!(poll(&mut wait, &wakes), Poll::Ready(Ok(()))));
    }
    assert!(seen);
}

#[test]
fn a_wait_after_a_seen_shutdown_waits_for_readiness() {
    let shutdown = ReadShutdown::default();
    shutdown.shut();
    let (ready, polls) = (Cell::new(None), AtomicUsize::new(0));
    let mut seen = true;
    let wakes = Arc::default();
    let mut readiness = pin!(pending_until(&ready, &polls));
    let mut wait = shutdown.or_ready(readiness.as_mut(), &mut seen);
    assert!(poll(&mut wait, &wakes).is_pending());
    ready.set(Some(Ok(())));
    assert!(matches!(poll(&mut wait, &wakes), Poll::Ready(Ok(()))));
}

#[test]
fn a_parked_wait_polls_readiness_once_per_task_poll() {
    let shutdown = ReadShutdown::default();
    let (ready, polls) = (Cell::new(None), AtomicUsize::new(0));
    let mut seen = false;
    let wakes = Arc::default();
    let mut readiness = pin!(pending_until(&ready, &polls));
    let mut wait = shutdown.or_ready(readiness.as_mut(), &mut seen);
    assert!(poll(&mut wait, &wakes).is_pending());
    assert!(poll(&mut wait, &wakes).is_pending());
    assert_eq!(polls.load(Ordering::Relaxed), 2);
}

#[test]
fn a_parked_wait_returns_readiness_errors() {
    let shutdown = ReadShutdown::default();
    let (ready, polls) = (Cell::new(None), AtomicUsize::new(0));
    let mut seen = false;
    let wakes = Arc::default();
    let mut readiness = pin!(pending_until(&ready, &polls));
    let mut wait = shutdown.or_ready(readiness.as_mut(), &mut seen);
    assert!(poll(&mut wait, &wakes).is_pending());
    ready.set(Some(Err(io::ErrorKind::Other.into())));
    assert_eq!(
        match poll(&mut wait, &wakes) {
            Poll::Ready(Err(error)) => error.kind(),
            _ => panic!("the wait should return the readiness error"),
        },
        io::ErrorKind::Other
    );
}

#[test]
fn a_shutdown_wakes_the_waker_of_a_wait_s_latest_poll() {
    let shutdown = ReadShutdown::default();
    let (ready, polls) = (Cell::new(None), AtomicUsize::new(0));
    let mut seen = false;
    let (earlier, latest) = (Arc::<Wakes>::default(), Arc::<Wakes>::default());
    let mut readiness = pin!(pending_until(&ready, &polls));
    let mut wait = shutdown.or_ready(readiness.as_mut(), &mut seen);
    assert!(poll(&mut wait, &earlier).is_pending());
    assert!(poll(&mut wait, &latest).is_pending());
    shutdown.shut();
    assert_eq!((earlier.count(), latest.count()), (0, 1));
}

#[test]
fn a_dropped_wait_is_not_woken() {
    let shutdown = ReadShutdown::default();
    let (ready, polls) = (Cell::new(None), AtomicUsize::new(0));
    let mut seen = false;
    let wakes = Arc::<Wakes>::default();
    {
        let mut readiness = pin!(pending_until(&ready, &polls));
        let mut wait = shutdown.or_ready(readiness.as_mut(), &mut seen);
        assert!(poll(&mut wait, &wakes).is_pending());
    }
    shutdown.shut();
    assert_eq!(wakes.count(), 0);
}

#[test]
fn a_parked_wait_reuses_the_slot_of_a_dropped_one() {
    let shutdown = ReadShutdown::default();
    let (ready, polls) = (Cell::new(None), AtomicUsize::new(0));
    let (mut first_seen, mut second_seen) = (false, false);
    let wakes = Arc::default();
    {
        let mut readiness = pin!(pending_until(&ready, &polls));
        let mut first = shutdown.or_ready(readiness.as_mut(), &mut first_seen);
        assert!(poll(&mut first, &wakes).is_pending());
    }
    let mut readiness = pin!(pending_until(&ready, &polls));
    let mut second = shutdown.or_ready(readiness.as_mut(), &mut second_seen);
    assert!(poll(&mut second, &wakes).is_pending());
    assert_eq!(shutdown.waiters().wakers.len(), 1);
}

#[test]
fn a_wait_dropped_after_the_shutdown_woke_it_puts_no_waker_back() {
    let shutdown = ReadShutdown::default();
    let (ready, polls) = (Cell::new(None), AtomicUsize::new(0));
    let mut seen = false;
    let wakes = Arc::default();
    {
        let mut readiness = pin!(pending_until(&ready, &polls));
        let mut wait = shutdown.or_ready(readiness.as_mut(), &mut seen);
        assert!(poll(&mut wait, &wakes).is_pending());
        shutdown.shut();
    }
    assert!(shutdown.waiters().wakers.is_empty());
}

#[test]
fn the_shutdown_state_reports_whether_the_reads_are_shut() {
    let shutdown = ReadShutdown::default();
    assert!(!shutdown.is_shut());
    shutdown.shut();
    assert!(shutdown.is_shut());
}
