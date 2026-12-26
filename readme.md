# `base-scheduler`

Explicit scheduler capabilities for reusable Rust protocol libraries. Applications choose an execution environment; libraries ask for the operations they need.

## Usage

Add the interface with `cargo add base-scheduler`. Applications also add a backend crate, such as `base-scheduler-native` or `base-scheduler-tokio`; reusable libraries depend only on the interface capabilities they use.

Construct readers and writers from the scheduler once, then pass cancellation to their operations. A protocol object can retain these bound capabilities alongside its parser and protocol state:

```rust
use base_scheduler::{Cancellation, OperationResult, SocketStreamReader};

struct Body<Reader> {
    reader: Reader,
}

impl<Reader: SocketStreamReader> Body<Reader> {
    async fn read_into(
        &mut self,
        buffer: &mut [u8],
        cancellation: &Cancellation,
    ) -> OperationResult<usize> {
        self.reader.read_into(buffer, cancellation).await
    }
}
```

Create the reader with `scheduler.socket_stream_reader(&socket)`. Its scheduler is fixed at construction; cancellation belongs to each call. Moving the protocol object or its future between workers leaves registration, routing, and retirement to the selected backend.

See the [I/O usage guide](context/io.md), [interface reference](context/interface.md), and [runnable examples](examples/readme.md) for complete loops, buffer retention, partial transfers, cleanup, and the other scheduler capabilities.

## Releasing

Prepare a release from a clean checkout of `main` with `cargo bake cargo:release:patch` (or `minor`, `major`, or `bump --version X.Y.Z`). It bumps the version, commits it with a `Release: vVERSION` trailer, validates the candidate, pushes a release branch and opens the pull request. Its license update derives copyright lines from Git history and from `.contributors.toml`, which records work from before this repository, such as the original authors of `crates/timers/src/timers.rs`; add an entry there rather than editing a header by hand. After review and merge, GitHub Actions publishes the release when the configured `crates-io` environment approves it, then creates or updates the matching GitHub Release from `releases.md`. Follow the shared [Releasing skill](https://github.com/base-rs/base-project/blob/main/context/releasing.md) for the standard process.

## Releases

<!-- bake-readme:releases:start -->

See [releases.md](releases.md) for the full release history.

### v0.8.1

- Require base-buffer 0.4.1, whose pool wakes its waiters after releasing their list, and narrow the waker rule to waits on a cancellation signal's event. ([#187](https://github.com/base-rs/base-scheduler/pull/187))
- Spare an affine Native worker's wakes for a watcher while an idle worker watches it, bounding each watcher's park by half the stall threshold. ([#186](https://github.com/base-rs/base-scheduler/pull/186))
- Find Native's idle workers by their sleeping flags rather than keeping a shared count of them. ([#185](https://github.com/base-rs/base-scheduler/pull/185))
- Keep each Native worker's sleeping flag apart from the flags other workers search, and wake only workers that are sleeping. ([#184](https://github.com/base-rs/base-scheduler/pull/184))
- Let a selector worker declare itself affine, so that Native keeps the tasks its turns wake on its worker unless that worker stalls. ([#183](https://github.com/base-rs/base-scheduler/pull/183))
- Build Native and the selector lifecycle traits without the readiness selector, so that a selector from another crate can drive Native on targets such as Hermit. ([#182](https://github.com/base-rs/base-scheduler/pull/182))

### v0.8.0

**Breaking changes**

- `FrozenBuffer` is now `SharedLease`, re-exported from base-buffer with the same methods; rename uses of `base_scheduler::FrozenBuffer` to `base_scheduler::SharedLease`, including in base-scheduler-iouring's `IoUringBuffer`, whose `ReceiveBuffer::Frozen` is now `BufferSlice<SharedLease>`. ([#176](https://github.com/base-rs/base-scheduler/pull/176))
- base-scheduler depends on base-buffer 0.4 and re-exports its owned-I/O traits and pool types, so a crate that implements or names them through base-buffer uses base-buffer 0.4; base-buffer 0.3's types implement base-scheduler 0.7's traits, not these. ([#176](https://github.com/base-rs/base-scheduler/pull/176))

**Changes**

- Re-export the owned-I/O traits and pool storage from base-buffer 0.4, keeping HeapBufferPool as a wrapper that adds cancellation, and make the heap and io_uring pools providers for base-buffer's stream buffers and lists. ([#176](https://github.com/base-rs/base-scheduler/pull/176))
- Pin test futures on the stack and iterate an address list's vector directly, as Rust 1.101's Clippy asks. ([#177](https://github.com/base-rs/base-scheduler/pull/177))
- Turn stall rescue off in the worker timer ownership test, so that a monitor rescue cannot expire the test's due timer before the worker does. ([#173](https://github.com/base-rs/base-scheduler/pull/173))

### v0.7.0

**Breaking changes**

- `vectors::MAX_STREAM_VECTORS` is now `vectors::STREAM_VECTOR_COUNT_LIMIT`, with the same value, 1024; the module is hidden and not a stable interface, so only backends that use it directly need to rename it. ([#171](https://github.com/base-rs/base-scheduler/pull/171))
- The `Placement` alias for `Parent`, kept from 0.6.2 until 0.7, is removed; use `Parent`, which is the same trait. ([#171](https://github.com/base-rs/base-scheduler/pull/171))
- `SocketRecvFlags`, `SocketRecvMessage`, `SocketRecvMessageMut`, `SocketRecvResult` and `OwnedSocketRecvMessage` are now `SocketReceiveFlags`, `SocketReceiveMessage`, `SocketReceiveMessageMut`, `SocketReceiveResult` and `OwnedSocketReceiveMessage`, with the same fields, methods and behaviour; rename imports, uses and trait bounds. ([#171](https://github.com/base-rs/base-scheduler/pull/171))
- In `base-scheduler-iouring`, `IoUringRecvMessage` is now `IoUringReceiveMessage`, and `RecvMsgMultishot::recv` is now `RecvMsgMultishot::receive`; replace `.recv(&cancellation)` with `.receive(&cancellation)`. ([#171](https://github.com/base-rs/base-scheduler/pull/171))
- `BufferPoolOptions::buffers` is now `BufferPoolOptions::buffer_count`; update struct literals and field reads, while positional calls such as `BufferPoolOptions::new(count, size)` and `HeapBufferPool::new(count, size)` are unchanged. ([#171](https://github.com/base-rs/base-scheduler/pull/171))
- In `base-scheduler-iouring`, `RecvMsgMultishotOptions::buffers` is now `RecvMsgMultishotOptions::buffer_count`; update struct literals and field reads. ([#171](https://github.com/base-rs/base-scheduler/pull/171))
- `SelectorOptions`, `TokioOptions` and `NativeOptions` replace `threads` and `capacity` with `blocking_operation_thread_count`, the number of threads that run blocking operations, started together on first blocking use (default 4), and `blocking_operation_queue_length_limit`, so that admission keeps at most the thread count plus this many operations running or waiting for a thread (default 64, and zero for no queue). Rename `threads` to `blocking_operation_thread_count`. `capacity` counted running operations as well as waiting ones, so set the queue length limit to the old capacity less the thread count: a capacity C with T threads becomes a queue length limit of C − T. A capacity below the thread count limited how many operations ran at once to C, so to keep that, set the thread count to C and the queue length limit to zero. `IoUringOptions::fallback` takes the new `SelectorOptions`. Socket and file cleanup keeps its own thread, with a fixed internal bound of 64 queued and running operations. ([#171](https://github.com/base-rs/base-scheduler/pull/171))
- Blocking admission is first-in-first-out. A `spawn_blocking` call that finds every thread busy and the queue full waits in a line, holding its closure, and calls are admitted in the order they began waiting, each as an operation finishes, its operation joining the queue directly; queued operations start in the order they were admitted. A call returns its handle when it is admitted, so an operation may wait for its caller. Cancelling a waiting call, or dropping its future, removes it from the line and drops its closure without running it. Under saturation every operation waits about as long as the others, a higher median latency than before with a far lower tail at the same throughput. Blocking I/O in the native and Tokio backends is admitted the same way. ([#171](https://github.com/base-rs/base-scheduler/pull/171))
- In `base-scheduler-conformance`, `blocking_queue_tests!` is now `blocking_admission_tests!`, whose cases check first-in-first-out admission, cancelling and dropping waiting calls, and calls after their operation starts. `blocking::queue` is now `blocking::admission`, `blocking::queued_cancellation` is now `blocking::waiting_admission_is_cancellable`, and `blocking::abandoned_handle` is removed, as a fixture that fills every place cannot hold an admitted operation unstarted; check that in the backend's own tests. `BlockingFixture::hold_workers` must now hold every worker and fill any queue behind them, so that a further submission waits, where it left one admission slot free, and the fixture's backend must run one blocking operation at a time. ([#171](https://github.com/base-rs/base-scheduler/pull/171))
- In `base-scheduler-iouring`, `IoUringOptions::capacity` is now `IoUringOptions::request_count_limit`, the number of original ring requests a selector admits, queued and in flight, with the same default; update struct literals and field reads. ([#171](https://github.com/base-rs/base-scheduler/pull/171))
- In `base-scheduler-iouring`, `IoUringOptions::fixed_files` is now `IoUringOptions::fixed_file_count_limit`, the number of fixed-file registrations each ring caches, with the same default; update struct literals and field reads. ([#171](https://github.com/base-rs/base-scheduler/pull/171))
- In `base-scheduler-native`, `NativeOptions::workers` and `NativeExecutorOptions::workers` are now `worker_count`, with the same defaults; update struct literals and field reads. ([#171](https://github.com/base-rs/base-scheduler/pull/171))

**Changes**

- Rename numeric bounds and abbreviated names for 0.7, configure the blocking pools by blocking_operation_thread_count and blocking_operation_queue_length_limit with first-in-first-out admission, and remove the Placement alias. ([#171](https://github.com/base-rs/base-scheduler/pull/171))

<!-- bake-readme:releases:end -->

## See Also

The workspace also contains six companion crates, released together with the interface:

- [`base-scheduler-conformance`](crates/conformance/readme.md): reusable capability-specific assertions for backend development dependencies.
- [`base-scheduler-tokio`](crates/tokio/readme.md): an adapter for an explicitly selected Tokio runtime, preserving owning task handles, owned I/O, cancellation, and bounded native-work admission.
- [`base-scheduler-native`](crates/native/readme.md): Socketry's work-stealing executor and native readiness I/O, with Base ownership and shutdown semantics.
- [`base-scheduler-selector`](crates/selector/readme.md): independent I/O lifecycle contracts and the portable readiness selector.
- [`base-scheduler-iouring`](crates/iouring/readme.md): Linux completion file and socket I/O with a separately owned event driver and explicit readiness fallback.
- [`base-scheduler-timers`](crates/timers/readme.md): runtime-independent batched timers, reusable sleep registrations, and deadline notifications.

See the [design and behavioral contracts](context/design.md) for resource compatibility, shutdown, cancellation boundaries, and extraction decisions.

The [TCP echo benchmark](benchmarks/echo/readme.md) compares pure Tokio, the Tokio scheduler adapter, and Native with per-worker io_uring rings using separate server and client processes.

The [performance investigations](performance/index.md) record measured, rejected, and open optimization attempts, so that they are not retried without new evidence.

## Contributing

Please open an issue or pull request on [GitHub](https://github.com/base-rs/base-scheduler).

### Agent Context

Run `cargo bake agent:context:install` to install shared context and skills. Use `cargo bake agent:context:list` and `cargo bake agent:context:show` to discover relevant guides, follow `agents.md` if present, and apply skills under `.agents/skills/`. The installer preserves repository-owned `agents.md`; it does not create or regenerate that file.
