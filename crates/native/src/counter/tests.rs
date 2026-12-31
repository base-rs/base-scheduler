// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::*;
#[cfg(all(target_arch = "x86_64", target_os = "linux", not(miri)))]
use crate::task_service::Shared;

#[test]
fn forcing_a_source_overrides_detection_on_this_thread() {
    let detected = Source::detect();
    for source in sources() {
        assert_eq!(forcing(source, Source::detect), source);
    }
    assert_eq!(Source::detect(), detected);
}

#[cfg(all(target_arch = "x86_64", target_os = "linux", not(miri)))]
#[test]
fn only_the_tsc_clocksource_is_trusted() {
    assert_eq!(Source::from_clocksource("tsc\n"), Source::Tsc);
    assert_eq!(Source::from_clocksource("tsc"), Source::Tsc);
    for other in ["hpet\n", "kvm-clock\n", "hyperv_clocksource_tsc_page\n", ""] {
        assert_eq!(Source::from_clocksource(other), Source::Clock, "{other:?}");
    }
}

#[cfg(all(
    target_arch = "aarch64",
    any(target_os = "linux", target_os = "android", target_os = "macos"),
    not(miri)
))]
#[test]
fn the_virtual_counter_needs_a_frequency() {
    assert_eq!(Source::from_rate(0.024), Source::Cntvct);
    assert_eq!(Source::from_rate(0.0), Source::Clock);
}

#[cfg(all(target_arch = "x86_64", target_os = "linux", not(miri)))]
#[test]
fn a_rate_is_published_once_two_estimates_a_span_apart_agree() {
    let calibration = Calibration::default();
    // The first pair only starts the measurement.
    assert_eq!(calibration.measure(1_000, 10_000, 0), 0.0);
    // A pair taken while another worker measures is skipped.
    {
        let _measuring = calibration.state.lock();
        assert_eq!(calibration.measure(10_001_000, 40_010_000, 0), 0.0);
    }
    // A pair too soon after it gives no estimate; one whose counter went back starts the measurement again.
    assert_eq!(calibration.measure(1_000_000, 4_010_000, 0), 0.0);
    assert_eq!(calibration.measure(10_001_000, 5_000, 0), 0.0);
    // The first estimate, 4 ticks per nanosecond; then one that agrees with it but too soon after it, then one a span
    // after it that disagrees by more than the tolerance: the counter jumped 100,000 ticks ahead between them.
    assert_eq!(calibration.measure(20_001_000, 40_005_000, 0), 0.0);
    assert_eq!(calibration.measure(25_001_000, 60_005_000, 0), 0.0);
    assert_eq!(calibration.measure(30_001_000, 80_105_000, 0), 0.0);
    // Measuring restarted from that pair. A pair whose counter stepped back between its readings, as on a thread moved
    // between cores, wraps to a window too wide to count; then the first estimate after the restart, over 15 ms,
    // counted from its readings' midpoint.
    assert_eq!(
        calibration.measure(45_001_000, 140_105_000, 90u64.wrapping_sub(100)),
        0.0
    );
    assert_eq!(
        calibration.measure(45_001_000, 140_105_000, Calibration::WINDOW + 1),
        0.0
    );
    assert_eq!(calibration.measure(45_001_000, 140_104_000, 2_000), 0.0);
    // A pair a span later that agrees, but spans less than twice the first estimate, waits without restarting; one
    // spanning twice it publishes the counter's rate since the jump, exactly: counted from before it, the jump would
    // still bias it.
    assert_eq!(calibration.measure(55_001_000, 180_105_000, 0), 0.0);
    let rate = calibration.measure(60_001_000, 200_105_000, 0);
    assert_eq!(rate, 4.0);
    // Once published, the rate stands.
    assert_eq!(calibration.measure(70_001_000, 1, 0), rate);
}

#[cfg(all(target_arch = "x86_64", target_os = "linux", not(miri)))]
#[test]
fn a_rate_is_published_from_pairs_however_sparse() {
    // Deadlines that come and go: a pair, an estimate 10 ms later, and the next pair 100 ms after that.
    let calibration = Calibration::default();
    assert_eq!(calibration.measure(0, 0, 0), 0.0);
    assert_eq!(calibration.measure(10_000_000, 30_000_000, 0), 0.0);
    assert_eq!(calibration.measure(110_000_000, 330_000_000, 0), 3.0);
}

#[cfg(all(target_arch = "x86_64", target_os = "linux", not(miri)))]
#[test]
fn estimates_that_agree_outside_the_plausible_range_are_not_published() {
    let calibration = Calibration::default();
    assert_eq!(calibration.measure(0, 0, 0), 0.0);
    // 0.05 ticks per nanosecond, as a counter that stood still while a paused test clock moved on might give.
    assert_eq!(calibration.measure(10_000_000, 500_000, 0), 0.0);
    assert_eq!(calibration.measure(20_000_000, 1_000_000, 0), 0.0);
}

#[cfg(all(target_arch = "x86_64", target_os = "linux", not(miri)))]
#[test]
fn the_time_stamp_counter_s_rate_is_measured_from_the_checks_pairs() {
    let (_shared, rate) = measured();
    // Against the rate over 200 ms of the clock, each end the tightest of a few pairs: within 1%. This forces the
    // time-stamp counter on any x86-64 Linux host, and so assumes that the host's is invariant, as on CI's runners.
    let pair = || {
        (0..16)
            .map(|_| {
                let before = Tsc.read();
                let now = std::time::Instant::now();
                (Tsc.read().wrapping_sub(before), now, before)
            })
            .min_by_key(|&(window, ..)| window)
            .unwrap()
    };
    let (_, start, ticks) = pair();
    std::thread::sleep(std::time::Duration::from_millis(200));
    let (_, end, last) = pair();
    let crude = last.wrapping_sub(ticks) as f64 / (end - start).as_nanos() as f64;
    assert!(
        (rate - crude).abs() < crude * 0.01,
        "{rate} against {crude}"
    );
}

/// A scheduler's shared state reading the time-stamp counter, after its checks' pairs, which this thread takes, have
/// published its rate; and the rate.
#[cfg(all(target_arch = "x86_64", target_os = "linux", not(miri)))]
pub(crate) fn measured() -> (std::sync::Arc<Shared>, f64) {
    let queues: Vec<crate::worker::Queues> = (0..1)
        .map(|_| std::array::from_fn(|_| crossbeam_deque::Worker::new_fifo()))
        .collect();
    let shared = std::sync::Arc::new(forcing(Source::Tsc, || Shared::new(&queues, 8, false)));
    let worker = &shared.workers[0];
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let rate = loop {
        let before = Tsc.read();
        let (_, rate) = Tsc.pair(&shared, worker, before);
        if rate > 0.0 {
            break rate;
        }
        assert!(std::time::Instant::now() < deadline, "no rate published");
        std::thread::sleep(std::time::Duration::from_millis(1));
    };
    (shared, rate)
}
