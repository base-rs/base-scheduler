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

Prepare a release with `cargo bake cargo:release:patch` (or `minor`, `major`, or `bump --version X.Y.Z`) from a clean checkout of `main`; it bumps the version, commits, validates the candidate, and opens the pull request. Its license update derives copyright lines from Git history and from `.contributors.toml`, which records work from before this repository, such as the original authors of `crates/timers/src/timers.rs`; add an entry there rather than editing a header by hand. Merging the pull request releases it: GitHub Actions publishes the packages, tags the commit, and creates the matching GitHub Release from `releases.md`. Follow the shared [Releasing skill](https://github.com/base-rs/base-project/blob/main/context/releasing.md) for the standard process.

## Releases

<!-- bake-readme:releases:start -->

See [releases.md](releases.md) for the full release history.

### v0.10.3

- Prove with Kani the bounded queue's ring arithmetic, the io_uring completion tags, and the readiness selector's packed readiness and notification words. ([#254](https://github.com/base-rs/base-scheduler/pull/254))
- Settle a fixed-file lease's registration and retirement by compare-and-swap, so a retirement during registration releases the slot before reporting closure. ([#253](https://github.com/base-rs/base-scheduler/pull/253))
- Model the scoped spawn's join with Loom, folding the waiting flag into the task count so that the handshake uses read-modify-writes of one word, which Loom checks exactly. ([#252](https://github.com/base-rs/base-scheduler/pull/252))
- Update bake-license to 0.4.0, which takes copyright years in UTC, credits co-authors, and checks a pull request as the squash merge that merging it makes. ([#251](https://github.com/base-rs/base-scheduler/pull/251))
- Add `CancellationPool`, which keeps one parent's finished children and renews the oldest for each new job, so that an owner giving each job a child, such as a connection's driver its streams, takes no lock and allocates nothing for a job whose spare is free. ([#250](https://github.com/base-rs/base-scheduler/pull/250))
- The refusal tests hold the port they send to with a socket connected to its own address, so that a parallel test binding an ephemeral port can no longer take it and receive the datagram meant to be refused. ([#245](https://github.com/base-rs/base-scheduler/pull/245))

### v0.10.2

- Let a listed cancellation wait, polled again through the waker it registered and not yet notified, return `Pending` without taking its event's lock. ([#244](https://github.com/base-rs/base-scheduler/pull/244))
- Add `Cancellation::renew`, which keeps a child for new work once nothing else holds it, taking no lock and allocating nothing where a new child takes three locks and an allocation. ([#237](https://github.com/base-rs/base-scheduler/pull/237))
- Fail a Native test when it makes no progress for 15 s rather than when it runs 15 s, so that a loaded host does not fail a test still making progress, and run two timer tests on the paused clock, one of which never ran the wake it tests. ([#248](https://github.com/base-rs/base-scheduler/pull/248))
- Native's workers no longer sleep through shutdown when closure or a retirement races a worker going to sleep. ([#241](https://github.com/base-rs/base-scheduler/pull/241))
- Recommend work stealing for long-lived connections across Native's workers, and record the placement measurements behind it. ([#243](https://github.com/base-rs/base-scheduler/pull/243))
- Export the queue's length limit as `QUEUE_LENGTH_LIMIT`, so that a caller taking a length limit of its own can check it where it is given. ([#242](https://github.com/base-rs/base-scheduler/pull/242))
- Check a busy Native worker every 4 task polls within a batch, on the CPU's counter where it is trusted, and run due timers' tasks and wakes from other threads next, so that both wait for at most 4 polls rather than 16 or a batch. ([#239](https://github.com/base-rs/base-scheduler/pull/239))
- Back off after losing a claim to another sender, so that senders contending for the queue's tail take turns with it. ([#240](https://github.com/base-rs/base-scheduler/pull/240))
- Add a bounded queue that carries values from any number of senders to one receiver on any threads. ([#236](https://github.com/base-rs/base-scheduler/pull/236))

### v0.10.1

- Check a busy Native worker's timers every 16 task polls within a batch, and poll the tasks they wake first, so that a sleep beside many ready tasks wakes within 16 polls of its deadline rather than a batch later. ([#234](https://github.com/base-rs/base-scheduler/pull/234))
- Stop `NativeScheduler::block_on` allocating each time its root future returns `Pending`, as it does when it gives way or waits. ([#233](https://github.com/base-rs/base-scheduler/pull/233))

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
