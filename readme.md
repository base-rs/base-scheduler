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

### v0.10.0

**Breaking changes**

- `SocketReceiveResult` has two new public fields, `segment_size: Option<usize>` and `closed: bool`, so code that builds it with a struct literal adds `segment_size: None` and `closed: false` (or uses `..SocketReceiveResult::default()`), and a pattern that names every field adds them or `..`. ([#212](https://github.com/base-rs/base-scheduler/pull/212), [#220](https://github.com/base-rs/base-scheduler/pull/220))
- `NativeOptions` and `NativeExecutorOptions` gain a public field, `placement`, so struct literals that name every field no longer compile; add `..Default::default()`, or `placement: TaskPlacement::WorkStealing` to keep the current behavior, and a pattern that names every field adds it or `..`. ([#218](https://github.com/base-rs/base-scheduler/pull/218))
- a packet read after a read shutdown now completes as closed once nothing is queued, with `None` from `SocketPacketReader::read` and zero bytes with `closed` set from the reads that return a `SocketReceiveResult`, where on Linux it never completed, waiting or retrying without end, except that io_uring's `read_owned_vectored` on Linux 7.3 returned an empty datagram, on macOS it returned what looked like an empty datagram, and on Windows it failed with `BrokenPipe`; so on Linux a read no longer waits for datagrams that arrive later, and code that tells an empty datagram from the end of input by its zero length checks `closed`. On macOS and FreeBSD, and from io_uring's `read_owned_vectored` on Linux 7.3, a socket other than an IPv4 or IPv6 datagram or raw socket, such as an imported Unix domain socket, returns an empty datagram instead. ([#220](https://github.com/base-rs/base-scheduler/pull/220))
- on the Tokio adapter on Linux and Android, a packet read already waiting on a datagram socket now fails with the socket's error, such as `ConnectionRefused` after an ICMP refusal from a closed peer port, where it kept waiting, as reads already did on Native and io_uring; a caller that relied on such a read to keep waiting sees the error instead. ([#223](https://github.com/base-rs/base-scheduler/pull/223))
- on Windows a read already waiting when the scheduler's `socket_shutdown` shuts the socket's reads down (`Shutdown::Read` or `Shutdown::Both`) now completes, with `None` from an owned read, a result with `closed` set, or the end of the stream, where it kept waiting until the socket became readable or it was cancelled or dropped, or, on the Tokio adapter, until its 10 s readiness retry; a caller that relied on such a read to keep waiting sees it complete instead, while a shutdown made through another handle to the socket still reaches only reads that begin after it. ([#229](https://github.com/base-rs/base-scheduler/pull/229))
- on Windows, after a read shutdown, a vectored or flagged stream read (`read_vectored`, `try_read_vectored`, `read_vectored_with_flags`, `read_into_with_flags` or `read_owned_vectored`) returns `Ok(0)`, the end of the stream, and `NativeSocket::try_recvmsg` returns zero bytes with `closed` set, on stream sockets too, where both failed with an `ErrorKind::BrokenPipe` error carrying `WSAESHUTDOWN`; a caller that matched that error sees the end of the stream or a closed result instead. ([#220](https://github.com/base-rs/base-scheduler/pull/220), [#222](https://github.com/base-rs/base-scheduler/pull/222))
- `base-scheduler-conformance`'s `socket_packet_io_tests!` runs nine more cases, so the scheduler its runner passes now also needs `SocketOpen`, `SocketBind`, `SocketClose`, `SocketConnect` and `SocketShutdown`, where 0.9.2's needed only `SocketPacketReading`, `SocketPacketWriting` and `SocketLocalAddress`; implement them, or call the cases needed individually rather than through the macro. Those cases and two new ones in `socket_tests!` also check behavior that a scheduler passing 0.9.2's cases may fail. ([#220](https://github.com/base-rs/base-scheduler/pull/220), [#222](https://github.com/base-rs/base-scheduler/pull/222), [#223](https://github.com/base-rs/base-scheduler/pull/223), [#226](https://github.com/base-rs/base-scheduler/pull/226))
- an operation that can complete at once may now return `Pending`, having woken its task, once 128 operations have completed at once in the same poll of a Native task or of `NativeScheduler::block_on`'s root, or, on the Tokio adapter, once the task's Tokio budget is spent, which its operations now spend even when they complete without waiting; so code that polls such an operation once and expects it to complete, as with `now_or_never` or `poll_once`, can see it pending and must poll it again. ([#228](https://github.com/base-rs/base-scheduler/pull/228))

**Changes**

- Reserve 16,384 timers per Native worker by default (1.75 MiB) rather than 1,024, and report the reservation with `NativeScheduler::timer_capacity`, so that a server whose connections share one worker no longer runs out of timers at 1,024. ([#231](https://github.com/base-rs/base-scheduler/pull/231))
- List 0.10.0's breaking changes against 0.9.2, correcting the conformance runner's requirements and adding the cooperative budget's. ([#230](https://github.com/base-rs/base-scheduler/pull/230))
- Make a task give way after 128 operations that complete without waiting, so its worker's timers, driver and other tasks still run. ([#228](https://github.com/base-rs/base-scheduler/pull/228))
- Wake the reads waiting on a socket on Windows when the scheduler shuts its reads down. ([#229](https://github.com/base-rs/base-scheduler/pull/229))
- Make the conformance refusal cases' closed port with the scheduler's own sockets rather than the standard library's. ([#226](https://github.com/base-rs/base-scheduler/pull/226))
- Expect exit notification in the process tests only where the code uses it, as the selector's process-wait tests already do, so that the Tokio adapter's tests build for Android without an unused import and no test expects a notification or registration that cannot happen there. ([#221](https://github.com/base-rs/base-scheduler/pull/221))
- Park a Tokio write that would block after a socket error on Linux and Android instead of retrying it at a full core. ([#225](https://github.com/base-rs/base-scheduler/pull/225))
- Keep io_uring's owned socket operations from retrying at every poll while the socket's error queue holds a message. ([#224](https://github.com/base-rs/base-scheduler/pull/224))
- Add exclusive task placement to Native, which keeps each task on its worker while still rescuing a stuck worker's timers. ([#218](https://github.com/base-rs/base-scheduler/pull/218))
- Fail a pending datagram read on Tokio with the socket's error when the peer's port is closed. ([#223](https://github.com/base-rs/base-scheduler/pull/223))
- End the stream for stream reads after a read shutdown on Windows. ([#222](https://github.com/base-rs/base-scheduler/pull/222))
- Complete packet reads as closed after a read shutdown on every backend. ([#220](https://github.com/base-rs/base-scheduler/pull/220))
- Zero the kqueue process-exit event before setting its fields, so that both process waits build for FreeBSD, whose `kevent` has an `ext` field that macOS's lacks. ([#219](https://github.com/base-rs/base-scheduler/pull/219))
- Test that a timer pass which publishes a deadline the stall monitor's plan does not cover wakes the monitor, so that covering it no longer depends on timing. ([#213](https://github.com/base-rs/base-scheduler/pull/213))
- Add packet batch handles and receive coalescing to the Tokio adapter. ([#217](https://github.com/base-rs/base-scheduler/pull/217))
- Correct io_uring's comment on `fetch_update` to name Rust 1.88, the supported toolchain, rather than 1.85. ([#214](https://github.com/base-rs/base-scheduler/pull/214))
- Check that the closed-queue timer test wakes the stall monitor, make the raised-deadline monitor test take the branch its comment describes, and test that readable publications keep end of stream and urgent data sticky. ([#216](https://github.com/base-rs/base-scheduler/pull/216))
- Test that an edge arriving during another operation's would-block on the same writable direction still reaches both, through the publication the driver makes, so that skipping repeated writable edges cannot leave a writer asleep. ([#215](https://github.com/base-rs/base-scheduler/pull/215))
- Send and receive many datagrams per system call through packet batch readers and writers, with UDP segmentation and opt-in receive coalescing on Linux. ([#212](https://github.com/base-rs/base-scheduler/pull/212))
- Wait for a process on the blocking pool when a seccomp filter refuses `pidfd_open`, whatever error it refuses with. ([#211](https://github.com/base-rs/base-scheduler/pull/211))
- Say in base-scheduler-native's documentation which system calls a seccomp filter must allow on Linux, and what refusing each costs. ([#210](https://github.com/base-rs/base-scheduler/pull/210))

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
