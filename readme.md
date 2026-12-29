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

### v0.9.2

- Send 64 KiB through the default send buffer in the Tokio admission recheck test, so that it no longer waits on delayed acknowledgements. ([#208](https://github.com/base-rs/base-scheduler/pull/208))
- Say in the design and context documents that the worker's timer pass, driver turn and heartbeat are in `work`, where #193 moved them. ([#207](https://github.com/base-rs/base-scheduler/pull/207))
- Keep a readiness direction's first waiter in a slot which needs no lock, and take its waker out when it wakes. ([#205](https://github.com/base-rs/base-scheduler/pull/205))
- Hold a timeout's operation once and poll it in place. ([#204](https://github.com/base-rs/base-scheduler/pull/204))
- Publish readiness with one read-modify-write. ([#203](https://github.com/base-rs/base-scheduler/pull/203))
- Update base-project to 0.2.0 and bake-cargo to 0.16.0. ([#201](https://github.com/base-rs/base-scheduler/pull/201))
- Pass a timed epoll wait's deadline to `epoll_pwait2`, falling back to `epoll_pwait` rounded up to whole milliseconds, drop the readiness driver's timerfd, and give Native's Linux worker threads 1 ns of timer slack. ([#202](https://github.com/base-rs/base-scheduler/pull/202))
- Update base-project to 0.1.20, bake-test to 0.4.3 and bake to 0.30.1. ([#199](https://github.com/base-rs/base-scheduler/pull/199))
- Publish each release when its pull request merges, using Bake Cargo 0.15.0. ([#198](https://github.com/base-rs/base-scheduler/pull/198))
- Have Native's stall monitor watch affine workers while any is awake, so that idle workers no longer wake to watch the tasks they keep. ([#196](https://github.com/base-rs/base-scheduler/pull/196))

### v0.9.1

- Spend less on each worker wake: poll a registered readiness listener with the waker it registered without cloning it, inline the turn's expired-timer check, and hold the worker's local context for its whole loop. ([#193](https://github.com/base-rs/base-scheduler/pull/193))
- Let a selector's drivers offer a host for Native's stall monitor, so that a platform whose threads stay on their processor runs its passes on an idle one. ([#195](https://github.com/base-rs/base-scheduler/pull/195))
- Wake no idle worker for an affine Native worker's own tasks while stall rescue is off, since none may take or watch them. ([#194](https://github.com/base-rs/base-scheduler/pull/194))

### v0.9.0

**Breaking changes**

- base-scheduler requires base-buffer 0.5 and re-exports `OwnedBuffer`, `SharedBuffer` and `Reservation` from it in place of `BufferLease`, `SharedLease` and `ReceiveBuffer`, which base-buffer 0.5 removes, so a crate that names these types through base-scheduler or base-buffer uses base-buffer 0.5; base-buffer 0.5.0's release notes describe the migration, such as `OwnedBuffer::share` where a lease was frozen. ([#191](https://github.com/base-rs/base-scheduler/pull/191))
- the re-exported `Provider` requires `allocate(payload) -> Option<OwnedBuffer>` in place of implementing `slot_pool`, which now returns `Option<&SlotPool>` and is hidden, and the re-exported `SlotPool::capacity` is renamed `buffer_count`; a provider over a pool delegates `allocate` to it, as `HeapBufferPool` and `IoUringBufferPool` do. ([#191](https://github.com/base-rs/base-scheduler/pull/191))
- `BufferPool` loses `type Buffer`, its `try_acquire` and `acquire` return an `OwnedBuffer`, and `capacity` is renamed `buffer_count`, on the trait and on `HeapBufferPool` and `IoUringBufferPool`; an implementation drops `type Buffer`, returns `OwnedBuffer`s and renames `capacity`, and code naming `<P as BufferPool>::Buffer` names `OwnedBuffer`. ([#191](https://github.com/base-rs/base-scheduler/pull/191))
- `SocketStreamReader` loses `type Buffer`, its `read` returns `OwnedBuffer`s and `with_oob_support` returns `impl SocketStreamReader`; `SocketStreamReading`'s readers are `impl SocketStreamReader`, so drop a `Buffer = ...` binding where one was named, and an implementation drops `type Buffer`. ([#191](https://github.com/base-rs/base-scheduler/pull/191))
- `SocketPacketReader::Message` must have `Payload = OwnedBuffer` where any `ReceiveBuffer` was allowed, and `SocketPacketReading`'s readers say so; an implementation hands out `OwnedBuffer` payloads. ([#191](https://github.com/base-rs/base-scheduler/pull/191))
- `SocketStreamWriting::socket_stream_writer` returns a writer whose `Buffer` is `OwnedBuffer` rather than the pool's buffer type; `socket_stream_writer_with_buffer` still selects another owner, such as a `SharedBuffer` or a `Vec<u8>`. ([#191](https://github.com/base-rs/base-scheduler/pull/191))
- base-scheduler-iouring's `IoUringBuffer` is removed: `IoUringBufferPool` and the io_uring stream and packet readers hand out `OwnedBuffer`s, and `IoUringReceiveMessage`'s default payload is `OwnedBuffer`, so name `OwnedBuffer` where `IoUringBuffer` was named; `RecvMsgMultishot` still delivers `RecvMsgBuffer`s. ([#191](https://github.com/base-rs/base-scheduler/pull/191))

**Changes**

- Require base-buffer 0.5 and hand out its `OwnedBuffer` from pools and owned reads, providing pool slots through its `Provider` and deleting the leases, `ReceiveBuffer` and `IoUringBuffer`. ([#191](https://github.com/base-rs/base-scheduler/pull/191))
- Wake a `Cancellation`'s waiters after releasing its locks, so that a waker may poll or drop any wait within `wake`. ([#190](https://github.com/base-rs/base-scheduler/pull/190))
- Consolidate each crate's integration tests into one suite per subsystem, with shared helpers. ([#189](https://github.com/base-rs/base-scheduler/pull/189))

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
