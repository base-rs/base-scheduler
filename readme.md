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

### v0.6.8

- Let a pool lease freeze the front of its range as a view and keep writing after it, so that a reader can hand out pool data without copying while it reuses the rest of the slot. ([#168](https://github.com/base-rs/base-scheduler/pull/168))
- Update bake to 0.30 and bake-cargo to 0.14. ([#166](https://github.com/base-rs/base-scheduler/pull/166))
- Update the lockfile away from the yanked serde 1.0.229 and pin-project-lite 0.2.17 releases. ([#165](https://github.com/base-rs/base-scheduler/pull/165))

### v0.6.7

- Cap stream vectored transfers at the system's vector limit, so that more slices give a short count rather than an error. ([#163](https://github.com/base-rs/base-scheduler/pull/163))
- Add Clock::timeout_local, which bounds operations that are not Send. ([#162](https://github.com/base-rs/base-scheduler/pull/162))
- Update the task tooling to bake 0.25, bake-cargo 0.13.1, and base-project 0.1.16. ([#161](https://github.com/base-rs/base-scheduler/pull/161))
- Run tasks with bake::main(), which reports errors through base-console. ([#160](https://github.com/base-rs/base-scheduler/pull/160))
- Declare Rust 1.88 as the minimum supported version, as the Bake development tooling requires. ([#159](https://github.com/base-rs/base-scheduler/pull/159))
- Update the timers benchmark to base-benchmark 0.4 and bake-benchmark 0.3. ([#158](https://github.com/base-rs/base-scheduler/pull/158))

### v0.6.6

- Add SocketStreamWriter::shutdown_write, so that a protocol can end its output while it keeps reading the peer. ([#155](https://github.com/base-rs/base-scheduler/pull/155))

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
