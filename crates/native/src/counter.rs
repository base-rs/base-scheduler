// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The clock that a busy worker's checks within a batch read (`worker_timers::may_be_due`).
//!
//! A busy worker checks for due timers and remote wakes every `CHECK_INTERVAL` task polls, so the check must cost
//! little more than a comparison. Where the CPU has a counter that ticks at one constant rate on every core, and the
//! operating system trusts it, the check reads that counter rather than the clock: about 7 ns for `rdtsc` on a Zen 5
//! core, against 16 ns for `clock_gettime(CLOCK_MONOTONIC)` through the vDSO. The counter is only a hint. Each batch's
//! first check reads the clock, which decides whether a deadline has passed, and converts the time left before it into
//! the counter tick at which a later check reads the clock again; so does a check whose hint has passed or whose
//! deadline has changed. The hint counts from a counter reading taken before the clock's, at a rate a little below the
//! counter's (`worker_timers::EARLY`), so that a thread preempted between the two, or a rate slightly off, reads the clock
//! again early, not late.
//!
//! - **x86-64 Linux** reads the time-stamp counter while the kernel's clocksource is `tsc`: the kernel uses it only when
//!   it is invariant (one rate in every P- and C-state) and synchronised across cores. The choice is made once per
//!   process, so a process does not follow the kernel's watchdog if it later switches away; a counter gone wrong then
//!   only moves hints, each at most `worker_timers::HINT` long, and each batch's first check still reads the clock. Its
//!   rate is not architecturally exposed, so each scheduler measures it from the clock readings that the checks take
//!   anyway (`Calibration`), and reads the clock on every check until the rate is stable.
//! - **aarch64** (Linux, Android, macOS) reads the virtual counter, `cntvct_el0`, which the architecture defines to tick
//!   on every core at the constant rate that `cntfrq_el0` gives.
//! - **Elsewhere**, and on x86-64 Linux under another clocksource, every check reads the clock and compares instants, as
//!   0.10.1's checks did.

/// What a worker's checks within a batch read; chosen once per process (`Source::detect`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Source {
    /// The clock, compared as instants.
    Clock,
    /// The time-stamp counter, at the rate the scheduler measures.
    #[cfg(all(target_arch = "x86_64", target_os = "linux", not(miri)))]
    Tsc,
    /// The virtual counter, at the rate that `cntfrq_el0` gives.
    #[cfg(all(
        target_arch = "aarch64",
        any(target_os = "linux", target_os = "android", target_os = "macos"),
        not(miri)
    ))]
    Cntvct,
}

#[cfg(test)]
thread_local! {
    // A source that schedulers built on this thread use instead of the detected one, so that tests cover each.
    static FORCED: std::cell::Cell<Option<Source>> = const { std::cell::Cell::new(None) };
}

/// Run `build`, whose schedulers built on this thread then read `source`, whatever this host would choose.
#[cfg(test)]
pub(crate) fn forcing<T>(source: Source, build: impl FnOnce() -> T) -> T {
    let previous = FORCED.replace(Some(source));
    let result = build();
    FORCED.set(previous);
    result
}

/// The sources that tests can force on this target: the clock, and the counter where it is compiled in.
#[cfg(test)]
pub(crate) fn sources() -> Vec<Source> {
    #[allow(unused_mut)]
    let mut sources = vec![Source::Clock];
    #[cfg(all(target_arch = "x86_64", target_os = "linux", not(miri)))]
    sources.push(Source::Tsc);
    #[cfg(all(
        target_arch = "aarch64",
        any(target_os = "linux", target_os = "android", target_os = "macos"),
        not(miri)
    ))]
    sources.push(Source::Cntvct);
    sources
}

impl Source {
    /// The counter, where this host has one that the operating system trusts; the clock otherwise. Decided once per
    /// process.
    pub(crate) fn detect() -> Self {
        #[cfg(test)]
        if let Some(source) = FORCED.get() {
            return source;
        }
        static DETECTED: std::sync::OnceLock<Source> = std::sync::OnceLock::new();
        *DETECTED.get_or_init(Self::detected)
    }

    #[cfg(all(target_arch = "x86_64", target_os = "linux", not(miri)))]
    fn detected() -> Self {
        Self::from_clocksource(
            &std::fs::read_to_string(
                "/sys/devices/system/clocksource/clocksource0/current_clocksource",
            )
            .unwrap_or_default(),
        )
    }

    /// The time-stamp counter while the kernel's current clocksource, as `current_clocksource` names it, is `tsc`.
    #[cfg(all(target_arch = "x86_64", target_os = "linux", not(miri)))]
    fn from_clocksource(clocksource: &str) -> Self {
        if clocksource.trim_end() == "tsc" {
            Source::Tsc
        } else {
            Source::Clock
        }
    }

    #[cfg(all(
        target_arch = "aarch64",
        any(target_os = "linux", target_os = "android", target_os = "macos"),
        not(miri)
    ))]
    fn detected() -> Self {
        Self::from_rate(cntvct_rate())
    }

    /// The virtual counter, unless firmware left its frequency unset.
    #[cfg(all(
        target_arch = "aarch64",
        any(target_os = "linux", target_os = "android", target_os = "macos"),
        not(miri)
    ))]
    fn from_rate(rate: f64) -> Self {
        if rate > 0.0 {
            Source::Cntvct
        } else {
            Source::Clock
        }
    }

    #[cfg(not(any(
        all(target_arch = "x86_64", target_os = "linux", not(miri)),
        all(
            target_arch = "aarch64",
            any(target_os = "linux", target_os = "android", target_os = "macos"),
            not(miri)
        )
    )))]
    fn detected() -> Self {
        Source::Clock
    }
}

/// A CPU counter that a worker's checks read as a hint (`worker_timers::may_be_due`).
#[cfg(any(
    all(target_arch = "x86_64", target_os = "linux", not(miri)),
    all(
        target_arch = "aarch64",
        any(target_os = "linux", target_os = "android", target_os = "macos"),
        not(miri)
    )
))]
pub(crate) trait Counter: Copy {
    /// The counter's ticks now.
    fn read(self) -> u64;

    /// Read the clock, for `worker`'s check, after `before`, the counter's ticks that the check has just read: the clock
    /// in nanoseconds since the scheduler's epoch, and the counter's ticks per nanosecond, 0 while the scheduler is still
    /// measuring it, so that the next check reads the clock again.
    fn pair(
        self,
        shared: &crate::task_service::Shared,
        worker: &crate::worker::WorkerState,
        before: u64,
    ) -> (u64, f64);
}

/// The time-stamp counter, at the rate the scheduler measures.
#[cfg(all(target_arch = "x86_64", target_os = "linux", not(miri)))]
#[derive(Clone, Copy)]
pub(crate) struct Tsc;

#[cfg(all(target_arch = "x86_64", target_os = "linux", not(miri)))]
impl Counter for Tsc {
    #[inline(always)]
    fn read(self) -> u64 {
        // SAFETY: `rdtsc` has no preconditions on x86-64.
        unsafe { core::arch::x86_64::_rdtsc() }
    }

    fn pair(
        self,
        shared: &crate::task_service::Shared,
        worker: &crate::worker::WorkerState,
        before: u64,
    ) -> (u64, f64) {
        let nanos = crate::worker_timers::nanos(worker, crate::worker_timers::now(shared));
        // A thread that moved to another core between the readings may see the counter step back: a window that wraps
        // is too wide to count.
        let window = self.read().wrapping_sub(before);
        (nanos, shared.calibration.measure(nanos, before, window))
    }
}

/// The virtual counter, at the rate that `cntfrq_el0` gives.
#[cfg(all(
    target_arch = "aarch64",
    any(target_os = "linux", target_os = "android", target_os = "macos"),
    not(miri)
))]
#[derive(Clone, Copy)]
pub(crate) struct Cntvct;

#[cfg(all(
    target_arch = "aarch64",
    any(target_os = "linux", target_os = "android", target_os = "macos"),
    not(miri)
))]
impl Counter for Cntvct {
    #[inline(always)]
    fn read(self) -> u64 {
        let ticks: u64;
        // SAFETY: Linux, Android and macOS let user space read the virtual counter, and the read changes nothing.
        unsafe {
            core::arch::asm!("mrs {}, cntvct_el0", out(reg) ticks, options(nomem, nostack, preserves_flags))
        };
        ticks
    }

    fn pair(
        self,
        shared: &crate::task_service::Shared,
        worker: &crate::worker::WorkerState,
        _before: u64,
    ) -> (u64, f64) {
        (
            crate::worker_timers::nanos(worker, crate::worker_timers::now(shared)),
            cntvct_rate(),
        )
    }
}

/// The virtual counter's ticks per nanosecond, from `cntfrq_el0`; 0 if firmware left it unset.
#[cfg(all(
    target_arch = "aarch64",
    any(target_os = "linux", target_os = "android", target_os = "macos"),
    not(miri)
))]
fn cntvct_rate() -> f64 {
    let frequency: u64;
    // SAFETY: as for `cntvct_el0`.
    unsafe {
        core::arch::asm!("mrs {}, cntfrq_el0", out(reg) frequency, options(nomem, nostack, preserves_flags))
    };
    frequency as f64 / 1e9
}

/// A scheduler's measurement of its time-stamp counter's rate (the clock and the virtual counter have known rates),
/// from the (clock, counter) pairs its checks take: the first pair, then an estimate against it from a pair at least
/// `SPAN` later, then a second from a pair at least `SPAN` after that and spanning at least twice the first, published
/// if the two agree to within `TOLERANCE` and lie in `RANGE`. So a rate is published at least two spans after the first
/// pair, and however sparse the pairs, as on a worker whose deadlines come and go, a later pair still qualifies; but it
/// may take until twice the first estimate's span, as after a first pair and a long idle wait, and until then checks
/// read the clock. A
/// counter that jumped against the clock after the first pair, as under a paused or migrated virtual machine, shifts the
/// two estimates by amounts inversely proportional to their spans, at least a factor of two apart, so they disagree
/// unless the jump shifts the second by less than `TOLERANCE`; so does any estimate outside `RANGE`. Measuring then
/// restarts from the latest pair, as it does from a pair whose counter went back. A pair counts only if its two counter readings are at most
/// `WINDOW` ticks apart, about 2 µs at 4 GHz, so that a thread preempted between them gives no estimate; counted from
/// their midpoint, such a pair is off by at most half the window, and an estimate by at most `WINDOW` ticks over its
/// span. Pairs' readings are usually tens of nanoseconds apart, so a published rate is off by about `TOLERANCE` at most,
/// from a jump too small to show. In the worst case, with every window at its widest, the two estimates' errors, at most
/// `WINDOW` ticks over 10 and 20 ms, add to that: 5e-4 in all at 4 GHz, within `worker_timers::EARLY`'s margin, and 1.7e-3
/// at 1 GHz, which can make a 10 ms hint end about 7 µs late. The clock still decides.
/// Workers that find another measuring skip their pair rather than wait.
#[cfg(all(target_arch = "x86_64", target_os = "linux", not(miri)))]
pub(crate) struct Calibration {
    // Ticks per nanosecond, as `f64` bits, once stable; 0 until then.
    rate: std::sync::atomic::AtomicU64,
    // Since the first pair; none before it.
    state: crate::spin_lock::SpinLock<Option<Measured>>,
}

// The first pair, as clock nanoseconds and ticks, and the clock nanoseconds of the last estimate and its value.
#[cfg(all(target_arch = "x86_64", target_os = "linux", not(miri)))]
#[derive(Clone, Copy)]
struct Measured {
    nanos: u64,
    ticks: u64,
    last: u64,
    estimate: f64,
}

#[cfg(all(target_arch = "x86_64", target_os = "linux", not(miri)))]
impl Measured {
    // A first pair, with no estimate yet.
    fn from(nanos: u64, ticks: u64) -> Self {
        Self {
            nanos,
            ticks,
            last: nanos,
            estimate: 0.0,
        }
    }
}

#[cfg(all(target_arch = "x86_64", target_os = "linux", not(miri)))]
impl Default for Calibration {
    fn default() -> Self {
        Self {
            rate: std::sync::atomic::AtomicU64::new(0),
            state: crate::spin_lock::SpinLock::new(None),
        }
    }
}

#[cfg(all(target_arch = "x86_64", target_os = "linux", not(miri)))]
impl Calibration {
    const SPAN: u64 = 10_000_000;
    const TOLERANCE: f64 = 1e-4;
    const WINDOW: u64 = 8_192;
    // Ticks per nanosecond that a time-stamp counter can plausibly run at: 100 MHz to 20 GHz.
    const RANGE: std::ops::RangeInclusive<f64> = 0.1..=20.0;

    /// The rate in ticks per nanosecond, once stable, after measuring from a pair: the clock's `nanos`, read between
    /// counter readings `before` and `window` ticks after it; 0 until stable.
    pub(crate) fn measure(&self, nanos: u64, before: u64, window: u64) -> f64 {
        use std::sync::atomic::Ordering;
        let rate = f64::from_bits(self.rate.load(Ordering::Relaxed));
        if rate > 0.0 || window > Self::WINDOW {
            return rate;
        }
        let Some(mut state) = self.state.try_lock() else {
            return 0.0;
        };
        let ticks = before.wrapping_add(window / 2);
        let Some(measured) = &mut *state else {
            *state = Some(Measured::from(nanos, ticks));
            return 0.0;
        };
        if nanos.saturating_sub(measured.last) < Self::SPAN {
            return 0.0;
        }
        // A counter that went back: start again.
        if ticks <= measured.ticks {
            *measured = Measured::from(nanos, ticks);
            return 0.0;
        }
        let span = nanos - measured.nanos;
        let next = (ticks - measured.ticks) as f64 / span as f64;
        if measured.estimate == 0.0 {
            measured.estimate = next;
            measured.last = nanos;
            return 0.0;
        }
        // The second estimate spans at least twice the first, so that a jump after the first pair shifts the two apart by
        // at least half what it shifts the second.
        if span < 2 * (measured.last - measured.nanos) {
            return 0.0;
        }
        if !Self::RANGE.contains(&next)
            || (next - measured.estimate).abs() > measured.estimate * Self::TOLERANCE
        {
            // A jump since the first pair biases every later estimate against it, so measure again from this pair.
            *measured = Measured::from(nanos, ticks);
            return 0.0;
        }
        self.rate.store(next.to_bits(), Ordering::Relaxed);
        next
    }
}

#[cfg(test)]
pub(crate) mod tests;
