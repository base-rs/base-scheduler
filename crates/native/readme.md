# `base-scheduler-native`

A work-stealing executor composed with native I/O selectors for Base's explicit scheduler capabilities. Applications select this implementation; libraries depend only on `base-scheduler`.

Tasks run on worker-local queues with remote inboxes and, by default, work stealing; under exclusive placement (`TaskPlacement::Exclusive`), each task stays on its worker. The default `ReadinessSelector` supplies one socket readiness driver per task worker. On Linux and Android, workers own epoll instances, and on macOS, kqueues; other edge-capable platforms use `polling`, with independent `async-io` progress retained where edge polling is unavailable. Files, address resolution, and blocking closures use a separate bounded pool; accepted cleanup has an independent pool. Monotonic sleeps use reserved timer storage from `base-scheduler-timers`.

## Usage

Add this package with `cargo add base-scheduler base-scheduler-native`.

```rust
use base_scheduler::{Cancellation, Clock, Spawn};
use base_scheduler_native::NativeScheduler;
use std::time::Duration;

let scheduler = NativeScheduler::new()?;
scheduler.block_on(async {
    let task = scheduler.spawn(async { 42 }).unwrap();
    assert_eq!(task.await.unwrap(), 42);
    scheduler.sleep(Duration::from_millis(1), &Cancellation::never()).await.unwrap();
    scheduler.shutdown().await;
});
# Ok::<(), std::io::Error>(())
```

## Ownership and shutdown

Operation futures receive the scheduler and cancellation explicitly. Task handles own execution: dropping a handle requests destruction after any active poll returns. Close stops admission and wakes socket and timer waits, while preserving live task owners. Coordinate cancellation and await tasks before `shutdown().await`, which drains accepted work. Dropping the scheduler closes it without blocking the dropping thread. A spawned task or blocking operation must not await shutdown of its own scheduler. A task, syscall, or closure that never returns can prevent graceful shutdown.

Sockets have no scheduler-instance affinity. Finish outstanding operations before exclusive close. TCP resources imported from the standard library must remain nonblocking through any external aliases.

`NativeOptions` configures executor workers, the threads that run blocking operations and how many admitted operations wait for them, timer slots per worker, and task placement. Each worker reserves 16,384 timer slots by default, which `NativeScheduler::timer_capacity` reports. A task's timer registers on the worker that polls it, so one worker may receive every task's timers: size `timer_capacity` for all the timers a program holds at once. A full owning timer queue refuses a registration at once with `WouldBlock`, even if another worker has capacity; a closed scheduler returns `BrokenPipe` for pending clock and socket operations.

## Task placement

By default (`TaskPlacement::WorkStealing`), idle workers take tasks queued on busy ones. `TaskPlacement::Exclusive` keeps every task on its worker instead: a task moves only when another worker's I/O driver wakes it, to that worker, which owns its I/O, and a task queued behind a busy or stuck worker waits for it. Stall rescue then still fires a stuck worker's timers, but moves no task. It suits a selector whose workers own their I/O, where moving a task does not move its I/O. `NativeScheduler::spawn_on_worker` spawns a task on a chosen worker, and `current_worker` names the calling worker; see [exclusive placement](../../design/exclusive-placement.md).

For a server with long-lived connections on several workers, spawn a task per connection and keep work stealing: idle workers take busy connections' tasks, so a few busy connections spread across the workers wherever they were first placed. Exclusive placement, and a server per worker on `SO_REUSEPORT` that keeps its connections on its worker, place each connection once and leave a busy one on its worker for as long as it lives, so they suit uniform load. An HTTP/1 or HTTP/2 server under them can recycle its connections (`Connection: close`, or `GOAWAY` after an age or a request count) so that each is placed again, at the cost of a handshake; a WebSocket cannot. Native has no periodic rebalancing: under exclusive placement, a busy connection's task stays on the worker that owns its I/O. See the [measurements](../../performance/investigation-2026-12-31-connection-placement.md).

## Worker timers

Each worker owns a timer queue, behind a lock that is uncontended in the steady state, and collects expiries in its event loop. The earliest deadline bounds its interruptible I/O wait, or its thread park when there is no active I/O driver. There is no timer thread. Expired timers wake tasks through their registered wakers, placing runnable tasks into the ordinary queues where they can be stolen. Native never polls application futures during timer collection.

On Linux each worker thread sets its timer slack to 1 ns as it starts, so its timed waits end close to their deadline, rather than up to the kernel's default 50 µs late; a wait still ends up to about 0.1% of its length late. Threads and processes started from a worker inherit that slack, including the blocking pool and signal threads when a worker starts them first. Android workers keep the platform's slack, which it rewrites per thread on every app state change, for power ([`task_profiles.json`](https://android.googlesource.com/platform/system/core/+/refs/heads/main/libprocessgroup/profiles/task_profiles.json)).

A sleep first polled on a worker registers directly with that worker. Root futures and other executors choose a worker by round robin and lock its queue directly. A pending sleep retains its original owner when its future moves; waker changes, cancellation, and drop update that owner's queue. A subsequent sleep can choose the task's new worker. Shutdown wakes pending sleepers and waits for worker timer callbacks and driver retirement.

### Stall rescue

A task that blocks without `spawn_blocking` holds its worker's thread, and would also strand the timers in that worker's queue. With `stall_rescue`, which is enabled by default, a worker is marked stuck once one of its timers has been due for about a millisecond without the worker reaching a turn boundary to collect it. A monitor thread, or another worker about to go idle, then fires its expired timers, and wakes skip its inbox while it stays stuck, so timers fire within about two milliseconds of their deadline while another worker is idle (measured on Linux; Windows thread sleeps are coarser). The blocking task itself still delays everything else that worker would have run, so declare blocking work with `spawn_blocking`. The monitor wakes only when a timer has been due for a millisecond, so it costs nothing without pending timers. Readiness events queued behind a stuck worker are not yet rescued. Disable `stall_rescue` for diagnostics, benchmarks, or tests that depend on a busy worker holding its timers. The `diagnostics` feature adds `NativeScheduler::rescue_statistics`, which counts rescues.

The executor and readiness design come from [Socketry](https://github.com/base-rs/socketry-rust/tree/7a70586d5d37fb640d696d0c03a05b2ee3cbe06b/crates/executor). This adapter follows Base's current ownership, cancellation, and asynchronous shutdown contracts. It does not include Socketry's io_uring backend.

## Selector composition

`NativeScheduler<S>` forwards the capabilities implemented by its selector, preserving the selector's resource types. Select I/O limits separately from executor configuration:

```rust
use base_scheduler_native::{NativeExecutorOptions, NativeScheduler};
use base_scheduler_selector::{ReadinessSelector, SelectorOptions};

let selector = ReadinessSelector::with_options(SelectorOptions {
    blocking_operation_thread_count: 2,
    blocking_operation_queue_length_limit: 16,
})?;
let scheduler = NativeScheduler::with_selector(selector, NativeExecutorOptions {
    worker_count: 2,
    timer_capacity: 128,
    ..Default::default()
})?;
scheduler.block_on(scheduler.shutdown());
# Ok::<(), std::io::Error>(())
```

Selectors may supply their own progress mechanism. The readiness selector is independently driven by `async-io`. `with_drivers(selector, drivers, options)` instead assigns one driver to each task worker, with no separate ring thread. Each `SelectorDriver` enters its worker and supplies `SelectorWorker` event waits, interruptible wakeups, and bounded completion processing. Native polls ready tasks only after a complete driver turn publishes its completions. Workers continue retiring accepted I/O after tasks are abandoned, and can keep executing tasks after a driver has retired. See the [io_uring selector](../iouring/readme.md) for per-worker ring construction and routing.

Construct scheduler-bound stream and packet readers and writers for application I/O, and file readers and writers for repeated file operations. Their operations take cancellation without another scheduler argument. Borrowed-only readers allocate no payload pool; owned reads use lazy default storage or an explicit shared pool. Close and drop every handle before exclusively closing its underlying resource. See the [I/O usage guide](../../context/io.md) for the recommended paths.

Native forwards the selected backend’s bound reader and writer factories directly. Both readiness and io_uring provide stream and packet readers and writers, plus file readers and writers, and readiness also provides packet batch readers and writers; registration and retirement state remain private to those handles.

### Without the readiness selector

The default `readiness` feature supplies `ReadinessSelector` as the default selector, with `NativeScheduler::new`, `with_options` and `NativeOptions`. Disable default features to compose only a selector you supply, on any target with the standard library:

```toml
base-scheduler-native = { version = "0.8", default-features = false }
```

`NativeScheduler<S>` then has no default type parameter, and is constructed through `with_selector` or `with_drivers`. The executor, timers and stall rescue are unchanged, and `Selector`, `SelectorDriver`, `SelectorWorker`, `MonitorHost` and `MonitorWait` are re-exported for implementing the selector. A selector for a platform whose threads stay on the processor they were placed on offers a `MonitorHost` from its drivers, which runs the stall monitor on an idle processor rather than on a thread of its own; `with_selector`, which has no drivers, always gives the monitor its thread. See [portable Native composition](../../design/portable-native.md).

## Platform requirements

On Linux, besides the usual epoll, eventfd and thread calls, Native and the readiness selector make the system calls below. A seccomp filter that kills the process or thread on a system call it does not allow must allow them. A systemd `SystemCallFilter=` allow list without `SystemCallErrorNumber=` is such a filter when it does not include one, or when the running systemd or libseccomp predates it. A filter that refuses one with an error gets the behavior described.

- **`epoll_pwait2` (Linux 5.11 and later):** workers driven by the readiness selector pass each positive timeout to `epoll_pwait2`. Where the kernel lacks it, or a filter refuses it with any error, such as `ENOSYS` or `EPERM`, that worker waits with `epoll_pwait` instead, its timeouts rounded up to whole milliseconds.
- **`prctl`:** every Native worker thread, whatever its selector, sets its timer slack to 1 ns with `prctl(PR_SET_TIMERSLACK)` as it starts. A refusal is harmless and leaves the slack the thread inherited.
- **`pidfd_open` (Linux 5.3 and later):** a blocking wait for one process's exit opens a pidfd, with the readiness selector and with the io_uring selector where its ring lacks `WAITID`. Where the kernel lacks it, or a filter refuses it with any error, such as `ENOSYS` or `EPERM`, the wait uses a thread of the blocking pool instead; only running out of descriptors or memory fails the wait.
- **`sendmmsg` and `recvmmsg`:** packet batch writers and readers on the readiness selector send and receive with them; nothing else does. A refusal fails those calls with the filter's error, without falling back to one datagram per call. A writer refused with `EIO`, or with `EINVAL` before any segmented send has succeeded, when the call's first message carries several datagrams, also stops segmenting: its limits report one segment from then on.

## Releasing

This package releases with the workspace. Follow the [workspace release process](../../readme.md#releasing).

`ProcessWait` forwards to the selected I/O implementation: native process notifications for readiness, optional `WAITID` for io_uring, and the shared bounded-pool fallback where needed. See the [process-wait contract](../../context/interface.md#child-process-waits).

## Releases

See the shared [release notes](../../releases.md).

## See Also

The [workspace overview](../../readme.md) describes the interface and companion backends.

## Contributing

Please open an issue or pull request on [GitHub](https://github.com/base-rs/base-scheduler).
