// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// Models of the workers' wake and sleep protocols, under every interleaving of
// their threads that loom explores within each model's preemption bound. Each
// runs the scheduler's own admission, `schedule`, steal search, idle path and
// shutdown, `TaskService` as `NativeScheduler` builds it, with its workers on
// loom's threads. Loom tracks what `crate::sync` gives it: each worker's
// sleeping flag, whether the scheduler has closed, the counts of outstanding
// runnables and live task futures, the fences that pair them with the queues,
// and parking. The crossbeam queues, the async-task state
// machine and the remaining atomics stay the standard library's, which loom
// runs as indivisible, sequentially consistent steps between its own: the
// models check how Native uses them, not their own ordering, and a queue never
// reports `Steal::Retry`, as it can when a steal races another. Stall rescue is
// off, so the monitor's watching and rescues are left out, as are timers, whose
// deadline waits loom cannot park for, and the readiness and io_uring
// selectors: the one driver here stands in for a selector's turn. The models
// with two workers run the sleeping flags' stores as swaps, to avoid a false
// deadlock in loom (`crate::sync::SleepingFlag`), and so cannot catch a waker
// that relies on its swap instead of a fence of its own; the model with one
// worker keeps the real stores. Two smaller models check the shutdown
// protocol's fences with the real stores: closure's, and the one a worker
// issues as it leaves, which no model of the whole loop checks.
//
// Run them with
// `RUSTFLAGS="--cfg loom" cargo test --release -p base-scheduler-native --no-default-features --lib worker::loom`;
// `LOOM_MAX_PREEMPTIONS` overrides each model's bound. The bounds keep the
// set to about twenty seconds on a 16-core machine: the turn, inbox and steal
// models take one preemption each, which already finds the shutdown races in
// the code before closure fenced and exiting workers woke the others; at two,
// each takes about twelve minutes. `--no-default-features`
// leaves out the readiness selector: under `--cfg loom`, event-listener needs
// its `loom` feature, which takes from `parking` the timed park that async-io,
// beneath the selector, needs.

use crate::TaskPlacement;
use crate::task_service::{Shared, TaskService};
use base_scheduler_selector::{SelectorDriver, SelectorWorker};
use loom::future::block_on;
use loom::sync::{Mutex, Notify};
use std::future::Future;
use std::sync::Arc;
use std::task::{Poll, Waker};
use std::{io, time::Duration};

// Explore `body` with at most `preemptions` forced switches between threads in
// each interleaving, unless `LOOM_MAX_PREEMPTIONS` says otherwise.
fn model(preemptions: usize, body: impl Fn() + Sync + Send + 'static) {
    let mut builder = loom::model::Builder::new();
    builder.preemption_bound.get_or_insert(preemptions);
    builder.check(body);
}

// `model`, with the sleeping flags' stores run as swaps
// (`crate::sync::SleepingFlag`).
fn model_swapping_stores(preemptions: usize, body: impl Fn() + Sync + Send + 'static) {
    struct Stores;
    impl Drop for Stores {
        fn drop(&mut self) {
            crate::sync::swap_sleeping_stores(false);
        }
    }
    crate::sync::swap_sleeping_stores(true);
    let _stores = Stores;
    model(preemptions, body);
}

// The worker polling the current task.
fn polling(shared: &Arc<Shared>) -> usize {
    crate::worker::current(shared).expect("tasks are polled on their scheduler's workers")
}

// A task's wait for a wake from elsewhere: each poll records its worker, the
// first signals `polled`, and opening the gate wakes the waker the last poll
// stored. The task returns the workers that polled it.
struct Gate {
    shared: Arc<Shared>,
    state: Mutex<GateState>,
    polled: Signal,
}

#[derive(Default)]
struct GateState {
    open: bool,
    waker: Option<Waker>,
    polls: Vec<usize>,
}

impl Gate {
    fn new(service: &TaskService) -> Arc<Self> {
        Arc::new(Self {
            shared: Arc::clone(&service.shared),
            state: Mutex::new(GateState::default()),
            polled: Signal::default(),
        })
    }

    fn wait(self: &Arc<Self>) -> impl Future<Output = Vec<usize>> + Send + 'static {
        let gate = Arc::clone(self);
        std::future::poll_fn(move |context| {
            let worker = polling(&gate.shared);
            let mut state = gate.state.lock().unwrap();
            state.polls.push(worker);
            if state.polls.len() == 1 {
                gate.polled.set();
            }
            if state.open {
                return Poll::Ready(std::mem::take(&mut state.polls));
            }
            state.waker = Some(context.waker().clone());
            Poll::Pending
        })
    }

    // Open the gate from this thread, waking the task if it waits.
    fn open(&self) {
        let waker = {
            let mut state = self.state.lock().unwrap();
            state.open = true;
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

// A one-shot signal from one thread to another. Loom's `Notify` alone may wake
// its waiter spuriously. A lock rather than an atomic holds the flag: a model
// hands the signal to a worker inside a task, through queues loom does not
// see, and loom requires an atomic's creation to happen before its accesses.
#[derive(Default)]
struct Signal {
    set: Mutex<bool>,
    notify: Notify,
}

impl Signal {
    fn set(&self) {
        *self.set.lock().unwrap() = true;
        self.notify.notify();
    }

    fn wait(&self) {
        while !*self.set.lock().unwrap() {
            self.notify.wait();
        }
    }
}

fn service(workers: usize, placement: TaskPlacement) -> TaskService {
    TaskService::new(workers, 1, false, placement).unwrap()
}

// Close the scheduler and join its workers, so that its state is dropped here,
// after everything they did, as loom requires of the objects in it.
fn shut_down(service: TaskService) {
    let shared = Arc::clone(&service.shared);
    drop(service);
    crate::thread::join_started();
    drop(shared);
}

// Checks that a wake from outside the scheduler racing its worker's idle path
// is not lost: the worker, having polled the task and found nothing else,
// stores itself asleep, fences, searches again and parks, while another thread
// pushes the task into its inbox, fences and loads its flag. Either the
// worker's second search sees the task or the waker sees the flag and unparks
// it, so the task completes; a lost wake leaves every thread blocked, which
// loom reports as a deadlock. It also checks that closure reaches the worker
// as it goes to sleep again: closing fences before it wakes the workers
// (`Shared::wake_all_fenced`), so either the worker's recheck sees `closed` or
// the closing thread's swap sees its flag. One worker, so no other can take the
// task for it (`a_steal_racing_a_held_worker_runs_each_task_once` has two), and
// the real stores of its flag.
#[test]
fn a_remote_wake_racing_its_worker_going_to_sleep_is_not_lost() {
    model(3, || {
        let service = service(1, TaskPlacement::WorkStealing);
        let gate = Gate::new(&service);
        let task = service.spawn(gate.wait()).unwrap();
        gate.open();
        let polls = block_on(task).unwrap();
        assert!(polls.len() <= 2, "{polls:?}");
        shut_down(service);
    });
}

// What a model selector's turns can wake: the waker of a task waiting for an
// event that arrived without an interrupt, which the turn finds as it polls,
// as base-kernel's network shards find frames.
struct Turns {
    ready: Mutex<Option<Waker>>,
}

struct Driver {
    turns: Arc<Turns>,
    affine: bool,
    closed: bool,
}

impl SelectorDriver for Driver {
    type Worker = Self;
    fn enter(self) -> Self {
        self
    }
}

impl SelectorWorker for Driver {
    // Native unparks a sleeping worker's thread before it calls this, and the
    // turn waits by parking, so the waker need do nothing more.
    fn waker(&self) -> Waker {
        Waker::noop().clone()
    }

    fn close(&mut self) {
        self.closed = true;
    }

    // Wake what has arrived and return at once, as `SelectorWorker::turn`
    // requires of a turn that wakes tasks; otherwise wait until interrupted.
    fn turn(&mut self, timeout: Option<Duration>) -> io::Result<bool> {
        if let Some(waker) = self.turns.ready.lock().unwrap().take() {
            waker.wake();
            return Ok(false);
        }
        if self.closed {
            return Ok(true);
        }
        match timeout {
            None => loom::thread::park(),
            Some(timeout) => assert!(timeout.is_zero(), "a model schedules no timers"),
        }
        Ok(false)
    }

    fn affine(&self) -> bool {
        self.affine
    }
}

// A task whose first poll registers with its worker's driver an event that has
// already arrived, so that the worker's next turn wakes it, and whose second
// poll completes. It returns the workers that polled it.
fn registered(
    shared: Arc<Shared>,
    turns: Vec<Arc<Turns>>,
) -> impl Future<Output = Vec<usize>> + Send + 'static {
    let mut polls = Vec::new();
    std::future::poll_fn(move |context| {
        let worker = polling(&shared);
        polls.push(worker);
        if polls.len() > 1 {
            return Poll::Ready(std::mem::take(&mut polls));
        }
        *turns[worker].ready.lock().unwrap() = Some(context.waker().clone());
        Poll::Pending
    })
}

// Checks the case behind base-kernel #110: a task woken by its own worker's
// driver turn, while the worker is marked sleeping in its idle path, is kept
// on that worker and run when the turn returns, without another interrupt.
// `schedule` keeps it in the worker's ready queue, and `wake_for_local` clears
// the worker's own flag without unparking itself, so the worker loop's next
// search finds it; were it dropped or left for an interrupt, the worker's next
// turn would park with nothing left to unpark it, a deadlock. Meanwhile
// another thread wakes a second task, whose wake races the turn's clearing of
// the flag and must not be lost to it either. Two workers, each with the model
// driver, under work stealing with drivers that are not affine and that are,
// and under exclusive placement; under the last two, the turn's task stays on
// its worker. It takes the driver's side of the contract as given: a turn that
// wakes tasks returns (`SelectorWorker::turn`), which is what the selector
// half of #110 fixed. It runs the sleeping flags' stores as swaps (`crate::sync::SleepingFlag`), so
// it cannot catch a waker that relies on its swap instead of a fence of its own.
#[test]
fn a_wake_by_its_own_workers_turn_while_it_sleeps_runs_when_the_turn_returns() {
    for (placement, affine) in [
        (TaskPlacement::WorkStealing, false),
        (TaskPlacement::WorkStealing, true),
        (TaskPlacement::Exclusive, false),
    ] {
        model_swapping_stores(1, move || {
            let turns: Vec<_> = (0..2)
                .map(|_| {
                    Arc::new(Turns {
                        ready: Mutex::new(None),
                    })
                })
                .collect();
            let drivers = turns
                .iter()
                .map(|turns| Driver {
                    turns: Arc::clone(turns),
                    affine,
                    closed: false,
                })
                .collect();
            let service = TaskService::with_drivers(drivers, 1, false, placement).unwrap();
            let task = service
                .spawn(registered(Arc::clone(&service.shared), turns))
                .unwrap();
            let gate = Gate::new(&service);
            let other = service.spawn(gate.wait()).unwrap();
            gate.open();
            let polls = block_on(task).unwrap();
            assert_eq!(polls.len(), 2);
            if affine || placement == TaskPlacement::Exclusive {
                assert_eq!(polls[0], polls[1], "the turn's task moved");
            }
            assert!(block_on(other).unwrap().len() <= 2);
            shut_down(service);
        });
    }
}

// Checks the inboxes: tasks pushed into a worker's inbox from threads outside
// the scheduler, as spawns and as wakes, are each taken exactly once, by the
// worker's admission into its own queues or by the other worker's steal of a
// batch from it, and none is lost. Two tasks are spawned on worker 0 and then
// woken from two threads at once, while both workers may be going to sleep:
// each completes, after one poll for its spawn and at most one for its wake.
// Taking exactly once is crossbeam's `Injector`'s to guarantee, and loom runs
// it as one step; what this checks is that Native routes each push to an inbox
// that a worker it wakes, or one awake, then searches. It runs the sleeping flags' stores as swaps (`crate::sync::SleepingFlag`), so
// it cannot catch a waker that relies on its swap instead of a fence of its own.
#[test]
fn tasks_pushed_into_an_inbox_from_other_threads_are_each_taken_once() {
    model_swapping_stores(1, || {
        let service = service(2, TaskPlacement::WorkStealing);
        let gates = [Gate::new(&service), Gate::new(&service)];
        let tasks = gates
            .each_ref()
            .map(|gate| service.spawn_on_worker(0, gate.wait()).unwrap());
        let [first, second] = gates;
        let opener = loom::thread::spawn(move || second.open());
        first.open();
        opener.join().unwrap();
        for task in tasks {
            let polls = block_on(task).unwrap();
            assert!((1..=2).contains(&polls.len()), "{polls:?}");
        }
        shut_down(service);
    });
}

// Checks work stealing: a task woken for a worker held by a long poll is
// taken by the other worker, which the wake finds sleeping and wakes, and runs
// there, once. The task's first poll names its worker; a second task, spawned
// on that worker, holds whichever worker polls it until the first completes,
// so that the wake that follows either finds the first worker busy and wakes
// the other, or, if the other took the holder, finds the first one free. The
// task completes only if the wake reached a worker that could run it, and its
// polls never share a worker with the held one. Two workers; stuck marks,
// which move tasks away from stuck workers, need the monitor and are left out.
// It runs the sleeping flags' stores as swaps (`crate::sync::SleepingFlag`), so
// it cannot catch a waker that relies on its swap instead of a fence of its own.
#[test]
fn a_steal_racing_a_held_worker_runs_each_task_once() {
    model_swapping_stores(1, || {
        let service = service(2, TaskPlacement::WorkStealing);
        let gate = Gate::new(&service);
        let task = service.spawn(gate.wait()).unwrap();
        gate.polled.wait();
        let first = gate.state.lock().unwrap().polls[0];
        let started = Arc::new(Signal::default());
        let release = Arc::new(Signal::default());
        let held = Arc::new(Mutex::new(None));
        let holder = service
            .spawn_on_worker(first, {
                let shared = Arc::clone(&service.shared);
                let (started, release, held) = (
                    Arc::clone(&started),
                    Arc::clone(&release),
                    Arc::clone(&held),
                );
                async move {
                    *held.lock().unwrap() = Some(polling(&shared));
                    started.set();
                    release.wait();
                }
            })
            .unwrap();
        started.wait();
        gate.open();
        let polls = block_on(task).unwrap();
        let held = held.lock().unwrap().expect("the holder ran");
        assert!(polls.len() <= 2, "{polls:?}");
        if polls.len() == 2 {
            assert_ne!(polls[1], held, "a held worker polled the task");
        }
        release.set();
        block_on(holder).unwrap();
        shut_down(service);
    });
}

// Checks exclusive placement (#218): a wake from another thread, outside the
// scheduler or another worker, reaches the task's own worker and wakes it if
// it sleeps, and no other worker polls the task. The task is spawned on worker
// 1; the waker is the root thread, or a task spawned on worker 0. Its
// wake goes to worker 1's inbox, and `wake_sleeping` loads only worker 1's
// flag: were it to wake worker 0 instead, or skip a sleeping worker 1, the task
// would never complete. Two workers; the stall monitor's timer rescue, which
// exclusive placement keeps, is left out. It runs the sleeping flags' stores as swaps (`crate::sync::SleepingFlag`), so
// it cannot catch a waker that relies on its swap instead of a fence of its own.
#[test]
fn an_exclusive_wake_from_another_thread_reaches_and_wakes_the_tasks_worker() {
    for from_worker in [false, true] {
        model_swapping_stores(2, move || {
            let service = service(2, TaskPlacement::Exclusive);
            let gate = Gate::new(&service);
            let task = service.spawn_on_worker(1, gate.wait()).unwrap();
            let opener = if from_worker {
                let gate = Arc::clone(&gate);
                Some(
                    service
                        .spawn_on_worker(0, async move { gate.open() })
                        .unwrap(),
                )
            } else {
                gate.open();
                None
            };
            let polls = block_on(task).unwrap();
            assert!(polls.iter().all(|&worker| worker == 1), "{polls:?}");
            if let Some(opener) = opener {
                block_on(opener).unwrap();
            }
            shut_down(service);
        });
    }
}

// Checks shutdown when a task future is destroyed on a worker as the scheduler
// closes, because its handle was dropped while it waited: every worker exits.
// The destroying worker decrements the counts of live futures and of
// outstanding runnables and then reads `closed`; the closing thread sets
// `closed` and wakes the workers, which then read the counts. A worker can read
// a count from before the decrement, as the destroying worker reads `closed`
// from before closure; unless the destroying worker, once it finds the
// scheduler finished, wakes the others as it leaves (`run_loop`), that worker
// sleeps with nothing left to wake it. The future's decrement happens before
// the runnable's retirement that follows it on the same worker, so the count
// of live futures needs nothing the count of runnables does not, and not the
// fence that event-listener's `Event::notify` issues in
// `TaskRegistration::drop`: with that call removed, this model still passes,
// and fails without the exit wake. Two workers; the drain that `shutdown`
// waits on is left out. It runs the sleeping flags' stores as swaps
// (`crate::sync::SleepingFlag`), so it passes with the exit wake unfenced,
// which `a_worker_leaving_wakes_one_that_read_the_count_from_before_its_last_retirement`
// checks.
#[test]
fn a_future_destroyed_as_the_scheduler_closes_lets_every_worker_exit() {
    model_swapping_stores(2, || {
        let service = service(2, TaskPlacement::WorkStealing);
        let gate = Gate::new(&service);
        let task = service.spawn(gate.wait()).unwrap();
        gate.polled.wait();
        drop(task);
        shut_down(service);
    });
}

// A scheduler's state with one worker and no threads, for the models of the
// shutdown protocol, which run its parties on threads of their own.
fn bare_service() -> TaskService {
    let queues: Vec<crate::worker::Queues> =
        vec![std::array::from_fn(|_| crossbeam_deque::Worker::new_fifo())];
    TaskService {
        shared: Arc::new(Shared::new(&queues, 1, false)),
    }
}

// The idle path of the worker, as `work` runs it once a search finds nothing:
// store its flag, fence, recheck that the scheduler has not finished, and park
// until woken. A wake comes only from a party that found the scheduler
// finished, and loom's unpark orders what that party did before the worker's
// return from park, so the worker finds it finished then. It stores its flag
// asleep once, so loom's false deadlock (`crate::sync::SleepingFlag`) does not
// arise, and it keeps the real store.
fn sleep_until_finished(shared: &Shared) {
    let worker = &shared.workers[0];
    assert!(worker.thread.set(crate::sync::thread::current()).is_ok());
    super::asleep(worker);
    crate::sync::fence(std::sync::atomic::Ordering::SeqCst);
    let _ = super::finish_idle_search(
        worker,
        crossbeam_deque::Steal::Empty,
        || !shared.finished(),
        crate::sync::thread::park,
    );
    assert!(
        shared.finished(),
        "a worker woke before the scheduler finished"
    );
}

// Checks the exit wake's fence, which the models with two workers cannot: their
// swapped stores let a worker's idle fence acquire the waker's swap, so they
// pass with the exit wake unfenced. With the scheduler closed and
// one runnable outstanding, one thread retires it (`Shared::retire_runnable`,
// which reads closure and wakes the workers unfenced) and leaves as a worker
// does on finding the scheduler finished (`Shared::wake_all_fenced`), while the
// worker goes to sleep (`sleep_until_finished`), real store and all. Without
// the fence, the worker can read the count from before the retirement while the
// leaving thread's swaps read its flag from before it stored it, and it sleeps
// for good. It checks the code from those functions down; the rest of either
// worker's loop, `run_loop` with it, is left out. `run_loop` cannot leave out
// the fence on its own: `Shared::wake_all` is private to `task_service`, so a
// call of it there does not compile, removing the fence from `wake_all_fenced`
// fails this model, and deleting the call fails the models with two workers.
#[test]
fn a_worker_leaving_wakes_one_that_read_the_count_from_before_its_last_retirement() {
    model(3, || {
        let service = bare_service();
        let shared = Arc::clone(&service.shared);
        shared.count_runnable();
        service.close();
        let sleeper = {
            let shared = Arc::clone(&shared);
            loom::thread::spawn(move || sleep_until_finished(&shared))
        };
        let leaver = {
            let shared = Arc::clone(&shared);
            loom::thread::spawn(move || {
                shared.retire_runnable();
                shared.wake_all_fenced();
            })
        };
        sleeper.join().unwrap();
        leaver.join().unwrap();
    });
}

// Checks closure's fence with a real store, as the model with one worker does
// through the whole loop: one thread closes the scheduler (`TaskService::close`)
// while its worker goes to sleep (`sleep_until_finished`). Without the fence,
// the worker can read `closed` from before closure while closure's swap reads
// its flag from before it stored it, and it sleeps for good. The rest of the
// worker's loop is left out.
#[test]
fn closure_wakes_a_worker_that_read_it_open() {
    model(3, || {
        let service = bare_service();
        let shared = Arc::clone(&service.shared);
        let sleeper = {
            let shared = Arc::clone(&shared);
            loom::thread::spawn(move || sleep_until_finished(&shared))
        };
        service.close();
        sleeper.join().unwrap();
        drop(service);
    });
}

// LOOM: checks that loom 0.7.2 still allows an outcome C11 forbids, the reason
// the models with two workers run the sleeping flags' stores as swaps
// (`crate::sync::SleepingFlag`). A worker
// stores its flag false, swaps it true and then reads a counter with a
// read-modify-write; another thread swaps the flag false, decrements the
// counter and swaps the flag false again; a third swaps it false. When both
// counter operations read 1, the worker's precedes the decrement, whose
// acquire synchronizes with it, so the worker's swap to true happens before
// the other thread's second swap. That swap reads the store just before it in
// the flag's modification order, which is the worker's true unless another
// swap lies between them, and that swap would have read true itself. So when
// neither of the other swaps reads true, the second swap must. Loom lets it
// read false. When this test fails, loom has stopped allowing it, and the
// flag's workaround can go.
#[test]
#[should_panic(expected = "read a value from before a swap that happens before it")]
fn loom_reads_a_store_coherence_forbids() {
    use loom::sync::Arc;
    use loom::sync::atomic::{AtomicBool, AtomicUsize, Ordering::*};

    model(3, || {
        let flag = Arc::new(AtomicBool::new(false));
        let count = Arc::new(AtomicUsize::new(1));
        let worker = loom::thread::spawn({
            let (flag, count) = (Arc::clone(&flag), Arc::clone(&count));
            move || {
                flag.store(false, SeqCst);
                flag.swap(true, SeqCst);
                count.fetch_add(0, AcqRel)
            }
        });
        let waker = loom::thread::spawn({
            let (flag, count) = (Arc::clone(&flag), Arc::clone(&count));
            move || {
                let first = flag.swap(false, SeqCst);
                let decremented = count.fetch_sub(1, AcqRel);
                (first, decremented, flag.swap(false, SeqCst))
            }
        });
        let third = flag.swap(false, SeqCst);
        let read = worker.join().unwrap();
        let (first, decremented, second) = waker.join().unwrap();
        if read == 1 && decremented == 1 && !first && !third {
            assert!(
                second,
                "read a value from before a swap that happens before it"
            );
        }
    });
}
