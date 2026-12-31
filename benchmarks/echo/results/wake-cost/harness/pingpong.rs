// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// pingpong SUBJECT PAIRS ROUNDS [CPU0 CPU1]: PAIRS ping-pong pairs between two threads, each pair a task A on the
// first and a task B on the second, passing the turn ROUNDS times each way. A side waits until the turn is its own
// (registering in an `AtomicWaker`), then hands it over and wakes the other side, so every hand-over is one
// cross-thread wake and one poll. With one pair both threads idle between hand-overs; with many, they stay busy.
//
// SUBJECT: native-exclusive (Native, 2 workers, A on worker 0 and B on worker 1, which they never leave),
// native-stealing (Native, 2 workers, the default placement, spawned the same way), tokio-current (two
// current-thread runtimes, one per thread; -io with its I/O and time drivers, so it parks in epoll as Native does),
// tokio-multi[-io] (one multi-thread runtime, 2 workers; reference only:
// its tasks may run on either worker).
//
// Prints one line: wall ns, user and system CPU ns per round trip (2 hand-overs), and polls per round trip.
use futures_util::task::AtomicWaker;
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::Instant;

static WAITS: AtomicU64 = AtomicU64::new(0);

struct Pair {
    turn: AtomicU32,
    wakers: [AtomicWaker; 2],
}

struct Counted<F> {
    inner: F,
    polls: Arc<AtomicU64>,
}

impl<F: Future> Future for Counted<F> {
    type Output = F::Output;
    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<F::Output> {
        // SAFETY: `inner` is structurally pinned and never moved.
        let this = unsafe { self.get_unchecked_mut() };
        this.polls.fetch_add(1, Ordering::Relaxed);
        unsafe { Pin::new_unchecked(&mut this.inner) }.poll(context)
    }
}

fn pin_to(cpu: Option<usize>) {
    let Some(cpu) = cpu else { return };
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut set);
        assert_eq!(libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &set), 0);
    }
}

fn cpu_ns() -> (u64, u64) {
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
    let ns = |t: libc::timeval| t.tv_sec as u64 * 1_000_000_000 + t.tv_usec as u64 * 1_000;
    (ns(usage.ru_utime), ns(usage.ru_stime))
}

// One side of a pair: `side` 0 starts with the turn.
async fn side(pair: Arc<Pair>, side: u32, rounds: u64, cpu: Option<usize>) {
    pin_to(cpu);
    let other = 1 - side;
    for _ in 0..rounds {
        poll_fn(|context| {
            if pair.turn.load(Ordering::Acquire) == side {
                return Poll::Ready(());
            }
            pair.wakers[side as usize].register(context.waker());
            if pair.turn.load(Ordering::Acquire) == side {
                Poll::Ready(())
            } else {
                WAITS.fetch_add(1, Ordering::Relaxed);
                Poll::Pending
            }
        })
        .await;
        pair.turn.store(other, Ordering::Release);
        pair.wakers[other as usize].wake();
    }
}

fn main() {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let subject = arguments[0].as_str();
    let pairs: usize = arguments[1].parse().unwrap();
    let rounds: u64 = arguments[2].parse().unwrap();
    let cpus: [Option<usize>; 2] = [arguments.get(3).map(|c| c.parse().unwrap()), arguments.get(4).map(|c| c.parse().unwrap())];
    let polls = Arc::new(AtomicU64::new(0));
    let made: Vec<Arc<Pair>> = (0..pairs)
        .map(|_| Arc::new(Pair { turn: AtomicU32::new(0), wakers: [AtomicWaker::new(), AtomicWaker::new()] }))
        .collect();
    let task = |pair: &Arc<Pair>, s: u32| Counted { inner: side(Arc::clone(pair), s, rounds, cpus[s as usize]), polls: Arc::clone(&polls) };
    let (user, system) = cpu_ns();
    let start = Instant::now();
    match subject {
        "native-exclusive" | "native-stealing" => {
            use base_scheduler_native::{NativeOptions, NativeScheduler, TaskPlacement};
            let placement = if subject == "native-exclusive" { TaskPlacement::Exclusive } else { TaskPlacement::WorkStealing };
            let scheduler = NativeScheduler::with_options(NativeOptions { worker_count: 2, placement, ..NativeOptions::default() }).unwrap();
            let handles: Vec<_> = made
                .iter()
                .flat_map(|pair| [scheduler.spawn_on_worker(0, task(pair, 0)).unwrap(), scheduler.spawn_on_worker(1, task(pair, 1)).unwrap()])
                .collect();
            scheduler.block_on(async {
                for handle in handles {
                    handle.await.unwrap();
                }
            });
        }
        "tokio-current" | "tokio-current-io" => {
            let threads: Vec<_> = (0..2u32)
                .map(|s| {
                    let tasks: Vec<_> = made.iter().map(|pair| task(pair, s)).collect();
                    let subject = subject.to_owned();
                    std::thread::spawn(move || {
                        let mut builder = tokio::runtime::Builder::new_current_thread();
                        if subject.as_str() == "tokio-current-io" {
                            builder.enable_all();
                        }
                        let runtime = builder.build().unwrap();
                        let local = tokio::task::LocalSet::new();
                        local.block_on(&runtime, async {
                            let handles: Vec<_> = tasks.into_iter().map(tokio::task::spawn_local).collect();
                            for handle in handles {
                                handle.await.unwrap();
                            }
                        });
                    })
                })
                .collect();
            for thread in threads {
                thread.join().unwrap();
            }
        }
        "tokio-multi" | "tokio-multi-io" => {
            let mut builder = tokio::runtime::Builder::new_multi_thread();
            builder.worker_threads(2);
            if subject == "tokio-multi-io" {
                builder.enable_all();
            }
            let runtime = builder.build().unwrap();
            runtime.block_on(async {
                let handles: Vec<_> = made.iter().flat_map(|pair| [tokio::spawn(task(pair, 0)), tokio::spawn(task(pair, 1))]).collect();
                for handle in handles {
                    handle.await.unwrap();
                }
            });
        }
        other => panic!("unknown subject {other}"),
    }
    let elapsed = start.elapsed().as_nanos() as f64;
    let (user_end, system_end) = cpu_ns();
    for pair in &made {
        assert_eq!(pair.turn.load(Ordering::Relaxed), 0, "every pair ends with A's turn");
    }
    let trips = (pairs as u64 * rounds) as f64;
    println!(
        "{subject} pairs {pairs} rounds {rounds} ns/trip {:.1} user {:.1} sys {:.1} polls/trip {:.3} waits/trip {:.3}",
        elapsed / trips,
        (user_end - user) as f64 / trips,
        (system_end - system) as f64 / trips,
        polls.load(Ordering::Relaxed) as f64 / trips,
        WAITS.load(Ordering::Relaxed) as f64 / trips,
    );
}
