// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Throughput and latency of short blocking operations through a saturated blocking pool, with the scheduler's default limits.

use base_scheduler::{Blocking, Cancellation, Spawn};
use hdrhistogram::Histogram;
use std::{
    collections::VecDeque,
    error::Error,
    time::{Duration, Instant},
};

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

const USAGE: &str = "Usage: base-scheduler-benchmark-blocking BACKEND SUBMITTERS DEPTH OPERATION_MICROSECONDS OPERATIONS\nBackends: native, tokio. Each of SUBMITTERS tasks submits OPERATIONS blocking operations, each spinning for OPERATION_MICROSECONDS, keeping up to DEPTH of its operations submitted and unfinished.";

/// One measured configuration.
#[derive(Clone, Copy, Debug)]
struct Workload {
    submitters: usize,
    depth: usize,
    operation: Duration,
    operations: usize,
}

/// What one submitting task measured: each operation's latency, from calling `spawn_blocking` to observing its result.
fn histogram() -> Histogram<u64> {
    Histogram::new(3).expect("three significant digits are valid")
}

/// Spin for `duration`, as a short blocking operation that keeps its thread busy.
fn spin(duration: Duration) {
    let start = Instant::now();
    while start.elapsed() < duration {
        std::hint::spin_loop();
    }
}

/// Submit `workload.operations` operations, keeping up to `workload.depth` unfinished.
async fn submit<S: Blocking>(scheduler: &S, workload: Workload) -> Histogram<u64> {
    let never = Cancellation::never();
    let mut latencies = histogram();
    let mut pending = VecDeque::with_capacity(workload.depth);
    for _ in 0..workload.operations {
        if pending.len() == workload.depth {
            let (start, handle): (Instant, S::Handle<()>) =
                pending.pop_front().expect("the window is full");
            handle.await.expect("the operation completes");
            latencies
                .record(start.elapsed().as_nanos() as u64)
                .expect("latencies are in range");
        }
        let start = Instant::now();
        let operation = workload.operation;
        let handle = scheduler
            .spawn_blocking(move || spin(operation), &never)
            .await
            .expect("the pool admits the operation");
        pending.push_back((start, handle));
    }
    for (start, handle) in pending {
        handle.await.expect("the operation completes");
        latencies
            .record(start.elapsed().as_nanos() as u64)
            .expect("latencies are in range");
    }
    latencies
}

/// Run every submitter as a task of `scheduler`, returning the merged latencies and the elapsed time.
async fn measure<S>(scheduler: &std::sync::Arc<S>, workload: Workload) -> (Histogram<u64>, Duration)
where
    S: Blocking + Spawn + Send + Sync + 'static,
{
    let start = Instant::now();
    let tasks: Vec<_> = (0..workload.submitters)
        .map(|_| {
            let submitter = std::sync::Arc::clone(scheduler);
            scheduler
                .spawn(async move { submit(&*submitter, workload).await })
                .expect("the scheduler admits the submitter")
        })
        .collect();
    let mut latencies = histogram();
    for task in tasks {
        latencies
            .add(task.await.expect("the submitter completes"))
            .expect("histograms merge");
    }
    (latencies, start.elapsed())
}

fn record(
    backend: &str,
    workload: Workload,
    latencies: &Histogram<u64>,
    elapsed: Duration,
) -> serde_json::Value {
    let microseconds = |quantile: f64| latencies.value_at_quantile(quantile) as f64 / 1000.0;
    let operations = (workload.submitters * workload.operations) as f64;
    serde_json::json!({
        "backend": backend,
        "submitters": workload.submitters,
        "depth": workload.depth,
        "operation_us": workload.operation.as_secs_f64() * 1e6,
        "operations": operations,
        "seconds": elapsed.as_secs_f64(),
        "operations_per_second": operations / elapsed.as_secs_f64(),
        "latency_p50_us": microseconds(0.5),
        "latency_p99_us": microseconds(0.99),
        "latency_maximum_us": latencies.max() as f64 / 1000.0,
    })
}

fn positive(value: &str) -> Result<usize> {
    match value.parse::<usize>()? {
        0 => Err("expected a positive integer".into()),
        value => Ok(value),
    }
}

/// Run one configuration on BACKEND and return its record.
pub fn run(args: &[String]) -> Result<serde_json::Value> {
    let [_, backend, submitters, depth, operation, operations] = args else {
        return Err(USAGE.into());
    };
    let workload = Workload {
        submitters: positive(submitters)?,
        depth: positive(depth)?,
        operation: Duration::from_micros(operation.parse()?),
        operations: positive(operations)?,
    };
    let (latencies, elapsed) = match backend.as_str() {
        "native" => {
            let scheduler = std::sync::Arc::new(
                base_scheduler_native::NativeScheduler::new().expect("the native scheduler starts"),
            );
            let result = scheduler.block_on(measure(&scheduler, workload));
            scheduler.block_on(scheduler.shutdown());
            result
        }
        "tokio" => {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .build()
                .expect("the Tokio runtime starts");
            let scheduler = std::sync::Arc::new(base_scheduler_tokio::TokioScheduler::new(
                runtime.handle().clone(),
            ));
            let result = runtime.block_on(measure(&scheduler, workload));
            runtime.block_on(scheduler.shutdown());
            result
        }
        _ => return Err(USAGE.into()),
    };
    Ok(record(backend, workload, &latencies, elapsed))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn arguments(values: &[&str]) -> Vec<String> {
        std::iter::once("benchmark")
            .chain(values.iter().copied())
            .map(str::to_owned)
            .collect()
    }

    #[test]
    fn each_backend_completes_every_operation() {
        for backend in ["native", "tokio"] {
            let record = run(&arguments(&[backend, "3", "2", "1", "5"])).unwrap();
            assert_eq!(record["backend"], backend);
            assert_eq!(record["operations"], 15.0);
            assert!(
                record["latency_maximum_us"].as_f64().unwrap()
                    >= record["latency_p50_us"].as_f64().unwrap()
            );
        }
    }

    #[test]
    fn invalid_arguments_fail() {
        for values in [
            &[][..],
            &["other", "1", "1", "1", "1"],
            &["native", "0", "1", "1", "1"],
            &["native", "1", "x", "1", "1"],
            &["native", "1", "1", "-1", "1"],
            &["native", "1", "1", "1", "0"],
        ] {
            assert!(run(&arguments(values)).is_err(), "{values:?}");
        }
    }
}
