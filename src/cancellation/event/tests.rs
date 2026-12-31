// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::*;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{RawWaker, RawWakerVTable, Wake};

// Counts its wakes.
#[derive(Default)]
struct Counting(AtomicUsize);

impl Wake for Counting {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

fn counting() -> (Arc<Counting>, Waker) {
    let counting = Arc::new(Counting::default());
    (counting.clone(), Waker::from(counting))
}

fn wakes(counting: &Counting) -> usize {
    counting.0.load(Ordering::Relaxed)
}

type Waiting<'a> = Pin<Box<Wait<'a, Box<dyn Fn() -> bool + Send + Sync + 'a>>>>;

// A wait on `event` for `holds`.
fn wait<'a>(event: &'a Event, holds: &'a AtomicBool) -> Waiting<'a> {
    Box::pin(event.wait(Box::new(|| holds.load(Ordering::SeqCst))))
}

fn poll(wait: &mut Waiting<'_>, waker: &Waker) -> Poll<()> {
    wait.as_mut().poll(&mut Context::from_waker(waker))
}

// Make the condition hold, then notify, as a signal's transition does.
fn hold(event: &Event, holds: &AtomicBool) {
    holds.store(true, Ordering::SeqCst);
    event.notify();
}

fn node(wait: &Waiting<'_>) -> *mut Node {
    wait.node.get()
}

// The listed nodes, front to back, by their places in `nodes`.
fn order(event: &Event, nodes: &[*mut Node]) -> Vec<usize> {
    let waits = event.lock();
    let mut order = Vec::new();
    let mut previous = None;
    let mut next = waits.head;
    while let Some(node) = next {
        // SAFETY: The lock is held and listed nodes are alive.
        unsafe {
            assert_eq!((*node.as_ptr()).previous, previous);
            order.push(nodes.iter().position(|&n| n == node.as_ptr()).unwrap());
            previous = Some(node);
            next = (*node.as_ptr()).next;
        }
    }
    assert_eq!(waits.tail, previous);
    order
}

// Counts its wakes, recording each in a shared order.
struct Ordered(usize, Arc<std::sync::Mutex<Vec<usize>>>);

impl Wake for Ordered {
    fn wake(self: Arc<Self>) {
        self.1.lock().unwrap().push(self.0);
    }
}

#[test]
fn waits_join_at_the_back_and_leave_from_any_place() {
    let (event, holds) = (Event::default(), AtomicBool::new(false));
    let mut waits: Vec<_> = (0..4).map(|_| wait(&event, &holds)).collect();
    let nodes: Vec<_> = waits.iter().map(node).collect();
    for waiting in &mut waits {
        assert!(poll(waiting, Waker::noop()).is_pending());
    }
    assert_eq!(order(&event, &nodes), [0, 1, 2, 3]);
    let mut waits: Vec<_> = waits.into_iter().map(Some).collect();
    // The middle, the back, the front, then the only one.
    for (leaving, left) in [(1, [0, 2, 3].as_slice()), (3, &[0, 2]), (0, &[2]), (2, &[])] {
        drop(waits[leaving].take());
        assert_eq!(order(&event, &nodes), left);
    }
    assert!(event.is_empty());
}

#[test]
fn a_notification_wakes_every_wait_a_batch_at_a_time_and_each_sees_it() {
    let (event, holds) = (Event::default(), AtomicBool::new(false));
    let count = BATCH * 3 + 1;
    let wakers: Vec<_> = (0..count).map(|_| counting()).collect();
    let mut waits: Vec<_> = (0..count).map(|_| wait(&event, &holds)).collect();
    for (waiting, (_, waker)) in waits.iter_mut().zip(&wakers) {
        assert!(poll(waiting, waker).is_pending());
    }
    // A notification before the condition holds, which a signal never makes,
    // wakes each wait, which waits again when polled.
    event.notify();
    assert!(wakers.iter().all(|(counting, _)| wakes(counting) == 1));
    assert!(event.is_empty());
    for (waiting, (_, waker)) in waits.iter_mut().zip(&wakers) {
        assert!(poll(waiting, waker).is_pending());
    }
    hold(&event, &holds);
    assert!(wakers.iter().all(|(counting, _)| wakes(counting) == 2));
    assert!(event.is_empty());
    for (waiting, (counting, waker)) in waits.iter_mut().zip(&wakers) {
        assert!(poll(waiting, waker).is_ready());
        // Seeing the notification released the waker.
        assert_eq!(Arc::strong_count(counting), 2);
    }
}

#[test]
fn a_wait_whose_condition_holds_registers_nothing() {
    let (event, holds) = (Event::default(), AtomicBool::new(true));
    let (counting, waker) = counting();
    let mut waiting = wait(&event, &holds);
    assert!(poll(&mut waiting, &waker).is_ready());
    assert!(event.is_empty());
    assert_eq!(Arc::strong_count(&counting), 2);
}

// A wait woken by a notification but not yet polled, and one still listed
// behind the batch being woken, can each be dropped by a wake.
#[test]
fn a_wake_can_drop_waits_taken_with_it_and_waits_still_listed() {
    let (event, holds) = (Event::default(), AtomicBool::new(false));
    let count = BATCH * 2;
    let wakers: Vec<_> = (0..count).map(|_| counting()).collect();
    let waits: Vec<_> = (0..count).map(|_| wait(&event, &holds)).collect();
    let waits = std::sync::Mutex::new(waits.into_iter().map(Some).collect::<Vec<_>>());
    for (index, (_, waker)) in wakers.iter().enumerate() {
        let mut waits = waits.lock().unwrap();
        assert!(poll(waits[index].as_mut().unwrap(), waker).is_pending());
    }
    // The first batch is the older half. Its first wake, of the oldest wait,
    // drops the newest of the batch, taken with it but not yet woken, and the
    // newest wait, still listed behind it.
    let dropping = Waker::from(Arc::new(Dropping(&waits as *const _ as usize)));
    struct Dropping(usize);
    impl Wake for Dropping {
        fn wake(self: Arc<Self>) {
            // SAFETY: The waits outlive the notification that wakes this.
            let waits = unsafe { &*(self.0 as *const std::sync::Mutex<Vec<Option<Waiting<'_>>>>) };
            let (taken, listed) = {
                let mut waits = waits.lock().unwrap();
                let count = waits.len();
                (waits[BATCH - 1].take(), waits[count - 1].take())
            };
            drop((taken, listed));
        }
    }
    {
        let mut waits = waits.lock().unwrap();
        assert!(poll(waits[0].as_mut().unwrap(), &dropping).is_pending());
    }
    hold(&event, &holds);
    assert!(event.is_empty());
    for (index, (counting, _)) in wakers.iter().enumerate() {
        let expected = match index {
            // The taken wait's waker is still woken, with its batch.
            0 => 0,
            index if index == count - 1 => 0,
            _ => 1,
        };
        assert_eq!(wakes(counting), expected, "wait {index}");
    }
    // The dropped waits released their wakers: the taken one's when its batch
    // was woken, the listed one's when it was dropped.
    assert_eq!(Arc::strong_count(&wakers[BATCH - 1].0), 2);
    assert_eq!(Arc::strong_count(&wakers[count - 1].0), 2);
}

// Polled again, through the same waker or another, a wait stays listed, and
// the notification wakes the waker it was last polled with.
#[test]
fn a_wait_polled_through_another_waker_wakes_that_one() {
    let (event, holds) = (Event::default(), AtomicBool::new(false));
    let (first, first_waker) = counting();
    let (second, second_waker) = counting();
    let mut waiting = wait(&event, &holds);
    let mut behind = wait(&event, &holds);
    let nodes = [node(&waiting), node(&behind)];
    assert!(poll(&mut waiting, &first_waker).is_pending());
    assert!(poll(&mut behind, Waker::noop()).is_pending());
    // The same waker, even through a clone, is not cloned again.
    assert!(poll(&mut waiting, &first_waker.clone()).is_pending());
    assert_eq!(Arc::strong_count(&first), 3);
    assert!(poll(&mut waiting, &second_waker).is_pending());
    assert_eq!(Arc::strong_count(&first), 2);
    assert_eq!(order(&event, &nodes), [0, 1]);
    hold(&event, &holds);
    assert_eq!((wakes(&first), wakes(&second)), (0, 1));
    assert!(poll(&mut waiting, &second_waker).is_ready());
}

#[test]
fn dropping_a_listed_wait_releases_its_waker() {
    let (event, holds) = (Event::default(), AtomicBool::new(false));
    let (counting, waker) = counting();
    let mut waiting = wait(&event, &holds);
    assert!(poll(&mut waiting, &waker).is_pending());
    assert_eq!(Arc::strong_count(&counting), 3);
    drop(waiting);
    assert_eq!(Arc::strong_count(&counting), 2);
    assert!(event.is_empty());
    hold(&event, &holds);
    assert_eq!(wakes(&counting), 0);
}

// What a waker's clone does, standing in for a transition on another thread
// while a wait clones the waker outside the lock.
struct Cloning<'a> {
    event: &'a Event,
    holds: &'a AtomicBool,
    // Whether the transition is notified, or only made.
    notify: bool,
    // Whether the clone panics when dropped.
    panicking: bool,
}

fn cloning(cloning: &Cloning<'_>) -> Waker {
    unsafe fn clone(data: *const ()) -> RawWaker {
        // SAFETY: The data is the `Cloning`, which outlives the waker.
        let cloning = unsafe { &*data.cast::<Cloning<'_>>() };
        cloning.holds.store(true, Ordering::SeqCst);
        if cloning.notify {
            cloning.event.notify();
        }
        let vtable = if cloning.panicking {
            &PANICKING
        } else {
            &QUIET
        };
        RawWaker::new(std::ptr::null(), vtable)
    }
    unsafe fn quiet_clone(_: *const ()) -> RawWaker {
        RawWaker::new(std::ptr::null(), &QUIET)
    }
    unsafe fn ignore(_: *const ()) {}
    unsafe fn panic_on_drop(_: *const ()) {
        panic!("the clone dropped");
    }
    static CLONING: RawWakerVTable = RawWakerVTable::new(clone, ignore, ignore, ignore);
    static QUIET: RawWakerVTable = RawWakerVTable::new(quiet_clone, ignore, ignore, ignore);
    static PANICKING: RawWakerVTable =
        RawWakerVTable::new(quiet_clone, ignore, ignore, panic_on_drop);
    // SAFETY: The vtables' functions ignore or read the data as described.
    unsafe { Waker::new((cloning as *const Cloning<'_>).cast(), &CLONING) }
}

// The condition comes to hold while a fresh wait clones its waker: the check
// under the lock sees it, and the wait does not join the list.
#[test]
fn a_wait_whose_condition_comes_to_hold_while_it_clones_does_not_join() {
    let (event, holds) = (Event::default(), AtomicBool::new(false));
    let changing = Cloning {
        event: &event,
        holds: &holds,
        notify: false,
        panicking: false,
    };
    let mut waiting = wait(&event, &holds);
    assert!(poll(&mut waiting, &cloning(&changing)).is_ready());
    assert!(event.is_empty());
}

// A listed wait polled through another waker is notified while it clones that
// waker: it sees the notification, and is ready.
#[test]
fn a_wait_notified_while_cloning_another_waker_sees_it() {
    let (event, holds) = (Event::default(), AtomicBool::new(false));
    let (counting, waker) = counting();
    let notifying = Cloning {
        event: &event,
        holds: &holds,
        notify: true,
        panicking: false,
    };
    let mut waiting = wait(&event, &holds);
    assert!(poll(&mut waiting, &waker).is_pending());
    assert!(poll(&mut waiting, &cloning(&notifying)).is_ready());
    // The notification woke the waker the wait was listed with.
    assert_eq!(wakes(&counting), 1);
    assert_eq!(Arc::strong_count(&counting), 2);
    assert!(event.is_empty());
}

// The unused clone of a wait notified while cloning panics when dropped: the
// wait is still notified, and its drop leaves the list as it is.
#[test]
fn a_panicking_unused_clone_leaves_the_wait_notified() {
    let (event, holds) = (Event::default(), AtomicBool::new(false));
    let notifying = Cloning {
        event: &event,
        holds: &holds,
        notify: true,
        panicking: true,
    };
    let never = AtomicBool::new(false);
    let mut waiting = wait(&event, &holds);
    let mut behind = wait(&event, &never);
    assert!(poll(&mut waiting, Waker::noop()).is_pending());
    assert!(poll(&mut behind, Waker::noop()).is_pending());
    let nodes = [node(&waiting), node(&behind)];
    let panic = catch_unwind(AssertUnwindSafe(|| {
        poll(&mut waiting, &cloning(&notifying))
    }));
    assert!(panic.is_err());
    // SAFETY: Nothing else reaches the node's `linked` or, off the list, the rest.
    unsafe { assert!((*nodes[0]).linked && (*nodes[0]).notified.load(Ordering::Relaxed)) };
    drop(waiting);
    drop(behind);
    assert!(event.is_empty());
}

// A waker that panics when replaced leaves the wait listed with the new one.
#[test]
fn a_waker_panicking_when_replaced_leaves_the_wait_listed_with_its_new_one() {
    let (event, holds) = (Event::default(), AtomicBool::new(false));
    let never = AtomicBool::new(false);
    let panicking = Cloning {
        event: &event,
        holds: &never,
        notify: false,
        panicking: true,
    };
    let (counting, waker) = counting();
    let mut waiting = wait(&event, &holds);
    // Listed with the panicking clone, which the next poll replaces.
    assert!(poll(&mut waiting, &cloning(&panicking)).is_pending());
    let panic = catch_unwind(AssertUnwindSafe(|| poll(&mut waiting, &waker)));
    assert!(panic.is_err());
    assert_eq!(order(&event, &[node(&waiting)]), [0]);
    hold(&event, &holds);
    assert_eq!(wakes(&counting), 1);
    assert!(poll(&mut waiting, &waker).is_ready());
}

// A waker that panics during a notification still has the rest of its batch
// woken, as is a second that panics with it, and leaves the waits behind it
// listed for the next notification; every wait can still be dropped, and the
// list ends empty.
#[test]
fn a_waker_panicking_during_a_notification_leaves_the_list_intact() {
    struct Panicking;
    impl Wake for Panicking {
        fn wake(self: Arc<Self>) {
            panic!("the waker woke");
        }
    }
    let (event, holds) = (Event::default(), AtomicBool::new(false));
    let count = BATCH * 2;
    let wakers: Vec<_> = (0..count).map(|_| counting()).collect();
    let mut waits: Vec<_> = (0..count).map(|_| wait(&event, &holds)).collect();
    for (waiting, (_, waker)) in waits.iter_mut().zip(&wakers) {
        assert!(poll(waiting, waker).is_pending());
    }
    // The first batch is the older half; these are woken in its middle.
    let panicking = Waker::from(Arc::new(Panicking));
    for index in [BATCH / 2, BATCH / 2 + 2] {
        assert!(poll(&mut waits[index], &panicking).is_pending());
    }
    let panic = catch_unwind(AssertUnwindSafe(|| hold(&event, &holds)));
    assert!(panic.is_err());
    let nodes: Vec<_> = waits.iter().map(node).collect();
    assert_eq!(order(&event, &nodes), (BATCH..count).collect::<Vec<_>>());
    for (index, (counting, _)) in wakers.iter().enumerate() {
        let expected = usize::from(index < BATCH && index != BATCH / 2 && index != BATCH / 2 + 2);
        assert_eq!(wakes(counting), expected, "wait {index}");
    }
    // The waits behind it are woken by the next notification.
    event.notify();
    let woken = wakers.iter().filter(|(counting, _)| wakes(counting) == 1);
    assert_eq!(woken.count(), count - 2);
    drop(waits);
    assert!(event.is_empty());
    // Every waker the notification took and did not wake was dropped.
    assert!(
        wakers
            .iter()
            .all(|(counting, _)| Arc::strong_count(counting) == 2)
    );
}

#[test]
fn waits_are_send_and_sync() {
    fn send_and_sync<T: Send + Sync>(_: &T) {}
    let (event, holds) = (Event::default(), AtomicBool::new(false));
    send_and_sync(&event.wait(|| holds.load(Ordering::SeqCst)));
}

// A notification wakes the waits in the order they joined, across batches.
#[test]
fn a_notification_wakes_waits_in_the_order_they_joined() {
    let (event, holds) = (Event::default(), AtomicBool::new(false));
    let count = BATCH * 2 + 3;
    let woken = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut waits: Vec<_> = (0..count).map(|_| wait(&event, &holds)).collect();
    for (index, waiting) in waits.iter_mut().enumerate() {
        let waker = Waker::from(Arc::new(Ordered(index, woken.clone())));
        assert!(poll(waiting, &waker).is_pending());
    }
    hold(&event, &holds);
    assert_eq!(*woken.lock().unwrap(), (0..count).collect::<Vec<_>>());
}

// A waker that panics, during the unwind of another's panic, with a payload
// whose drop panics too: the batch drops both payloads, and wakes the rest.
#[test]
fn a_panic_payload_whose_drop_panics_neither_aborts_nor_leaks() {
    struct Bomb;
    impl Drop for Bomb {
        fn drop(&mut self) {
            panic!("the payload dropped");
        }
    }
    struct Throws;
    impl Wake for Throws {
        fn wake(self: Arc<Self>) {
            std::panic::panic_any(Bomb);
        }
    }
    struct Panicking;
    impl Wake for Panicking {
        fn wake(self: Arc<Self>) {
            panic!("the waker woke");
        }
    }
    let (event, holds) = (Event::default(), AtomicBool::new(false));
    let (counting, waker) = counting();
    let mut waits: Vec<_> = (0..3).map(|_| wait(&event, &holds)).collect();
    assert!(poll(&mut waits[0], &Waker::from(Arc::new(Panicking))).is_pending());
    assert!(poll(&mut waits[1], &Waker::from(Arc::new(Throws))).is_pending());
    assert!(poll(&mut waits[2], &waker).is_pending());
    let panic = catch_unwind(AssertUnwindSafe(|| hold(&event, &holds)));
    assert!(panic.is_err());
    assert_eq!(wakes(&counting), 1);
    assert_eq!(Arc::strong_count(&counting), 2);
}

// A wait polled through one waker, then another, then the first again: the
// third poll takes the lock, since the waker installed is the second, and
// installs the first, which the notification then wakes.
#[test]
fn a_wait_polled_back_through_its_first_waker_is_woken_through_it() {
    let event = Event::default();
    let holds = AtomicBool::new(false);
    let (first, first_waker) = counting();
    let (second, second_waker) = counting();
    let mut waiting = wait(&event, &holds);
    assert!(poll(&mut waiting, &first_waker).is_pending());
    assert!(poll(&mut waiting, &second_waker).is_pending());
    assert!(poll(&mut waiting, &first_waker).is_pending());
    hold(&event, &holds);
    assert_eq!((wakes(&first), wakes(&second)), (1, 0));
    assert!(poll(&mut waiting, &first_waker).is_ready());
}

// How many times the threaded races below run: few under Miri, which is slow.
const RACES: usize = if cfg!(miri) { 20 } else { 2_000 };

// A wait polled again and again through the waker it registered, without the
// lock, while another thread makes its condition hold and notifies: the
// notification takes and wakes that waker once, and a re-poll then sees it and
// the condition, so the wait ends.
#[test]
fn a_wait_re_polled_while_another_thread_notifies_is_woken_once_and_ends() {
    for _ in 0..RACES {
        let event = Event::default();
        let holds = AtomicBool::new(false);
        let (counting, waker) = counting();
        let mut waiting = wait(&event, &holds);
        assert!(poll(&mut waiting, &waker).is_pending());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        std::thread::scope(|scope| {
            scope.spawn(|| hold(&event, &holds));
            while poll(&mut waiting, &waker).is_pending() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "the notification was missed"
                );
                std::hint::spin_loop();
            }
        });
        assert_eq!(wakes(&counting), 1);
        assert!(event.is_empty());
    }
}
