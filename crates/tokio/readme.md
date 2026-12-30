# `base-scheduler-tokio`

`base-scheduler-tokio` adapts an explicitly selected Tokio runtime to the `base-scheduler` capabilities. It supplies owning tasks, clocks, native address resolution, files, IP sockets, scatter/gather I/O, and bounded blocking work. Unix additionally supports signals; Linux supports file allocation and advice.

## Usage

Add this package with `cargo add base-scheduler base-scheduler-tokio`. Add Tokio to the application with `cargo add tokio --features rt,net,time`.

```rust
use base_scheduler::{Cancellation, FileClose, FileOpen, FileOptions, FileReader, FileReading};
use base_scheduler_tokio::TokioScheduler;

# async fn example(path: &std::path::Path, runtime: tokio::runtime::Handle) -> Result<(), Box<dyn std::error::Error>> {
let scheduler = TokioScheduler::new(runtime);
let cancellation = Cancellation::new();
let file = scheduler.file_open(path, FileOptions::READ, &cancellation).await?;
let mut reader = scheduler.file_reader(&file)?;
let (result, buffer) = reader.read(vec![0; 4096], &cancellation).await;
assert!(result? <= buffer.len());
reader.close().await?;
drop(reader);
scheduler.file_close(file).await?;
scheduler.shutdown().await;
# Ok(()) }
```

## Runtime ownership

The application owns the Tokio runtime and keeps it alive and driven, with I/O and time enabled. Both current-thread and multithreaded runtimes are supported. Operation futures may be polled by another executor or thread while the selected runtime continues driving its services. Construction takes a runtime handle explicitly; the adapter does not discover an implicit current scheduler or create a runtime. `TokioOptions` configures the dedicated native-work pool's threads and how many admitted blocking operations wait for them; cleanup has its own one-thread pool. Operations that can complete without waiting spend the task's Tokio cooperative budget, as Tokio's own I/O does, including the waits on Tokio's waiter list, and give it back when they would block, so a task whose operations are always ready still gives way, and one whose operations wait parks.

## Tasks and shutdown

`TokioTask` owns execution lifetime. Retain its handle while a background task is wanted; move the handle to transfer ownership. Dropping it requests abortion after any active poll returns. Normal shutdown uses explicit cooperative cancellation followed by awaiting the task, so it can perform asynchronous cleanup. Task futures and unconsumed outputs have destructor-panic guards; an unobserved panic payload may be leaked if necessary to contain a payload destructor that also panics.

`close()` stops new admission, discards admitted blocking operations that have not started, and stops signal delivery. Accepted socket and clock operations continue until completion or explicit caller cancellation; futures first polled after closure are rejected, even if constructed earlier. Existing task handles remain valid, and accepted native I/O and cleanup retire normally. `shutdown().await` additionally waits for adapter-owned tasks, native work, and cleanup to retire. Socket and clock futures owned by external tasks are not separately tracked or drained. Coordinate application cancellation and await operations and task handles before shutdown. A task cannot await shutdown of the scheduler that must drain it. A task waiting on uncancelled I/O or a synchronous call which never returns can prevent shutdown. Dropping the adapter closes admission without joining workers or waiting for active work. Queued capture and signal target destructors can run on the dropping thread. The adapter never shuts down the application's Tokio runtime.

## Socket I/O

`TokioSocket` retains its readiness registration and runtime identity. Adapter instances selecting the same runtime can share resources between completed operations; an incompatible runtime is rejected before submission. Unix sockets use Tokio's `AsyncFd` reactor, registering only when a native attempt first returns `WouldBlock`. This avoids stale hangup readiness from unconnected TCP sockets; registration failures are reported by the operation which needs to wait. Windows generic sockets use the existing Socketry adapter's `async-io` readiness bridge because Tokio's Unix-style generic registration is unavailable there. The Windows bridge has its own reactor; task execution and clocks still use the selected Tokio runtime. Standard-library TCP imports preserve endpoints and connections while selecting nonblocking mode; external aliases must not change that mode.

Socket syscalls execute synchronously in readiness callbacks and retain no payload pointers after returning. Pending futures own their buffers. Prepared `IoBuffers` and `IoBuffersMut` supply native I/O vectors directly; other sequences reuse scratch capacity across attempts. Completion wins concurrent cancellation. Dropping a pending readiness operation safely releases its input because no outstanding kernel operation retains it. Socket shutdown and explicit close use independent bounded cleanup admission; accepted cleanup survives waiter abandonment.

Construct scheduler-bound stream and packet readers and writers for application I/O, packet batch readers and writers for many datagrams per call, and file readers and writers for repeated file operations. Their operations take cancellation without another scheduler argument. Scalar and vectored calls with explicit flags preserve peeking and routing semantics without exposing dispatch hooks. File readers and writers also expose submission/completion separation; accepted file work retires independently of collecting its completion. Borrowed-only readers allocate no payload pool; owned reads use lazy default storage or an explicit shared pool. Close and drop every handle before exclusively closing its underlying resource. See the [I/O usage guide](../../context/io.md) for the recommended paths.

Lifecycle operations, empty reads, and sockets without a successful stream read first attempt their nonblocking syscall, preserving immediate OS results independently of cached readiness. Nonempty stream receives which consume input, of any shape, on a known-connected stream with an existing registration may wait on cached readiness first. On Linux and Android, a stream reader with OOB support disabled (the default) also clears its observed readiness after such a positive short receive, unless urgent data or read closure has been reported: the registration requests priority readiness, and a short read at an urgent mark keeps readiness so the ordinary bytes after it stay readable. Once a socket has reported urgent data, its reads keep draining through `WouldBlock`. Readers with OOB support enabled, peeks, and other platforms clear readiness only after `WouldBlock`, since even a short TCP read can stop at an urgent-data boundary while ordinary bytes remain queued. Reads and writes with `Cancellation::never()` on an established stream skip the generic cancellable operation. On Unix, after `WouldBlock`, one waiting operation per direction reserves Tokio's polling waker, and concurrent operations use independent readiness waiters. Dropping the reserving future releases its slot; forgetting it leaves later operations on the independent waiter path. Reads on sockets other than streams always use independent waiters, with error interest, so that a socket error which comes without a hangup, such as a connected datagram socket's refusal by ICMP, ends a pending read with that error: with epoll (Linux, Android), mio reports such an error as error, writable and write-closed readiness with no read readiness, and Tokio wakes its polling waker only for readable or read-closed readiness. kqueue (macOS, FreeBSD) reports a socket error as readable, so there the polling waker already woke. A stream's errors ordinarily come with the hangup that wakes its waker; an ICMP error on an established TCP socket whose owner set `IP_RECVERR` or `IPV6_RECVERR` comes without one, so a stream read waiting on the polling waker is not woken by it.

With epoll (Linux, Android), mio reports a socket error that comes with writability, or alone, as write closure, which Tokio never clears, although the next syscall consumes the error and the socket can take writes again. There, a write that would block, or a wait for writability, that finds write closure without writability waits on a fresh registration, for writability only, of a duplicate of the socket's descriptor, which starts from the socket's present state. This works around [tokio-rs/tokio#5550](https://github.com/tokio-rs/tokio/issues/5550), and can go once that is fixed. Whatever that registration reports, writability or an error, the write is then attempted again, or the wait returns, leaving any error to the next operation, so an error that arrives while a write or wait is on that registration is reported rather than waited on. As before this change, a first error that comes with readable input, which mio reports without write closure, wakes no waiting write or wait for writability. That registration is deregistered, and its duplicate closed, when it reports, when the write is dropped, or, for a forgotten write that held the polling waker, when the socket closes; a forgotten write that waits on Tokio's waiter list keeps its duplicate, and so the socket, open. If the descriptor can't be duplicated, for example at the process's descriptor limit, the write or wait fails with that error. Writes that never meet such readiness are unchanged. kqueue (macOS, FreeBSD) reports write closure only at end of file, which a socket error doesn't bring, so writes there wait as before. Known limit: an error queue that keeps holding messages nobody reads, such as one that `IP_RECVERR`, `IPV6_RECVERR`, `SO_TIMESTAMPING` transmit timestamps or `MSG_ZEROCOPY` completions fill, keeps error readiness on every registration, so a write that would block on that socket still retries, at a fresh registration each time, until the queue is read or its send buffer has room. `IP_RECVERR` and `IPV6_RECVERR` are also behind the stream-read exception above.

Packet batch writers and readers make their first attempt before building any future, and wait on the socket's registration only after `WouldBlock`. On Linux and Android they send with `sendmmsg`, attaching `UDP_SEGMENT` to each message of several datagrams, and receive with `recvmmsg`; elsewhere they make one call per datagram. A seccomp filter must allow both calls: a refusal fails those calls with the filter's error, without falling back to one datagram per call. A writer refused with `EIO`, or with `EINVAL` before any segmented send has succeeded, when the call's first message carries several datagrams, also stops segmenting: its limits report one segment from then on. `ReceiveCoalescing` enables `UDP_GRO` on Linux and Android, and returns `Unsupported` elsewhere.

## Native services

`TokioFile` privately retains a native file during worker execution, with no runtime affinity. All adapter instances accept the same file type. Native file import and access are unavailable so append flags and descriptor aliases cannot bypass positioned-write and exclusive-close guarantees. File and resolver calls use dedicated bounded workers, rather than copying owned buffers into Tokio file storage. Bounds include queued and running work. Started calls retain their inputs and actual results through retirement, including after waiter abandonment. Await all outstanding uses before explicit close; close requires exclusive ownership and reports one native close attempt without retrying.

Resolver results retain the native `addrinfo` list and matching deallocator, with allocation-free borrowed accessors. Unix signals use a scheduler-owned dispatch thread outside raw handlers and registry locks. Subscription drop stops new notifications without joining callbacks; callback and dispatch-owned target destructor panics are contained. Signal dispositions follow `signal-hook`'s process-wide policy and are not restored on unsubscribe. Linux allocation/advice implement the interface's native semantic contracts; other platforms omit those optional traits.

## Development

The companion `base-scheduler-conformance` crate is a development dependency. Shared suites run against real adapter operations, with additional tests for runtime affinity, external polling, ownership, bounded admission, shutdown, native errors, and destructor panics.

## Releasing

This package releases with the workspace. Follow the [workspace release process](../../readme.md#releasing).

`ProcessWait` uses this runtime’s reactor for Linux pidfd and macOS/FreeBSD process notifications. Group/state-change waits and unsupported platforms use the bounded work pool. Scheduler closure interrupts native notification waits without terminating children; a started blocking fallback can still reap and delay shutdown. See the [process-wait contract](../../context/interface.md#child-process-waits).

## Releases

See the shared [release notes](../../releases.md).

## See Also

The [workspace overview](../../readme.md) describes the interface and companion backends.

## Contributing

Please open an issue or pull request on [GitHub](https://github.com/base-rs/base-scheduler).
