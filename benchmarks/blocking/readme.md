# Blocking Benchmark

Measures short blocking operations through a saturated blocking pool, with each backend's default limits: how many operations per second the pool completes, and how long each operation takes from the `spawn_blocking` call to its observed result.

```bash
cargo build --release -p base-scheduler-benchmark-blocking
target/release/base-scheduler-benchmark-blocking BACKEND SUBMITTERS DEPTH OPERATION_MICROSECONDS OPERATIONS
```

`BACKEND` is `native` or `tokio`. Each of `SUBMITTERS` tasks submits `OPERATIONS` operations, each spinning for `OPERATION_MICROSECONDS`, and keeps up to `DEPTH` of its operations submitted and unfinished, awaiting the oldest before submitting another. With more submitters times depth than the pool admits, submitters wait in `spawn_blocking`, so the case measures the hand-off through admission as well as the pool. The process prints one JSON record: the configuration, `seconds`, `operations_per_second`, and `latency_p50_us`, `latency_p99_us` and `latency_maximum_us`.
