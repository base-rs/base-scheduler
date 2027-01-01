# Releases

## v0.10.3

- Prove with Kani the bounded queue's ring arithmetic, the io_uring completion tags, and the readiness selector's packed readiness and notification words. ([#254](https://github.com/base-rs/base-scheduler/pull/254))
- Settle a fixed-file lease's registration and retirement by compare-and-swap, so a retirement during registration releases the slot before reporting closure. ([#253](https://github.com/base-rs/base-scheduler/pull/253))
- Model the scoped spawn's join with Loom, folding the waiting flag into the task count so that the handshake uses read-modify-writes of one word, which Loom checks exactly. ([#252](https://github.com/base-rs/base-scheduler/pull/252))
- Update bake-license to 0.4.0, which takes copyright years in UTC, credits co-authors, and checks a pull request as the squash merge that merging it makes. ([#251](https://github.com/base-rs/base-scheduler/pull/251))
- Add `CancellationPool`, which keeps one parent's finished children and renews the oldest for each new job, so that an owner giving each job a child, such as a connection's driver its streams, takes no lock and allocates nothing for a job whose spare is free. ([#250](https://github.com/base-rs/base-scheduler/pull/250))
- The refusal tests hold the port they send to with a socket connected to its own address, so that a parallel test binding an ephemeral port can no longer take it and receive the datagram meant to be refused. ([#245](https://github.com/base-rs/base-scheduler/pull/245))

## v0.10.2

- Let a listed cancellation wait, polled again through the waker it registered and not yet notified, return `Pending` without taking its event's lock. ([#244](https://github.com/base-rs/base-scheduler/pull/244))
- Add `Cancellation::renew`, which keeps a child for new work once nothing else holds it, taking no lock and allocating nothing where a new child takes three locks and an allocation. ([#237](https://github.com/base-rs/base-scheduler/pull/237))
- Fail a Native test when it makes no progress for 15 s rather than when it runs 15 s, so that a loaded host does not fail a test still making progress, and run two timer tests on the paused clock, one of which never ran the wake it tests. ([#248](https://github.com/base-rs/base-scheduler/pull/248))
- Native's workers no longer sleep through shutdown when closure or a retirement races a worker going to sleep. ([#241](https://github.com/base-rs/base-scheduler/pull/241))
- Recommend work stealing for long-lived connections across Native's workers, and record the placement measurements behind it. ([#243](https://github.com/base-rs/base-scheduler/pull/243))
- Export the queue's length limit as `QUEUE_LENGTH_LIMIT`, so that a caller taking a length limit of its own can check it where it is given. ([#242](https://github.com/base-rs/base-scheduler/pull/242))
- Check a busy Native worker every 4 task polls within a batch, on the CPU's counter where it is trusted, and run due timers' tasks and wakes from other threads next, so that both wait for at most 4 polls rather than 16 or a batch. ([#239](https://github.com/base-rs/base-scheduler/pull/239))
- Back off after losing a claim to another sender, so that senders contending for the queue's tail take turns with it. ([#240](https://github.com/base-rs/base-scheduler/pull/240))
- Add a bounded queue that carries values from any number of senders to one receiver on any threads. ([#236](https://github.com/base-rs/base-scheduler/pull/236))

## v0.10.1

- Check a busy Native worker's timers every 16 task polls within a batch, and poll the tasks they wake first, so that a sleep beside many ready tasks wakes within 16 polls of its deadline rather than a batch later. ([#234](https://github.com/base-rs/base-scheduler/pull/234))
- Stop `NativeScheduler::block_on` allocating each time its root future returns `Pending`, as it does when it gives way or waits. ([#233](https://github.com/base-rs/base-scheduler/pull/233))

## v0.10.0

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

## v0.9.2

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

## v0.9.1

- Spend less on each worker wake: poll a registered readiness listener with the waker it registered without cloning it, inline the turn's expired-timer check, and hold the worker's local context for its whole loop. ([#193](https://github.com/base-rs/base-scheduler/pull/193))
- Let a selector's drivers offer a host for Native's stall monitor, so that a platform whose threads stay on their processor runs its passes on an idle one. ([#195](https://github.com/base-rs/base-scheduler/pull/195))
- Wake no idle worker for an affine Native worker's own tasks while stall rescue is off, since none may take or watch them. ([#194](https://github.com/base-rs/base-scheduler/pull/194))

## v0.9.0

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

## v0.8.1

- Require base-buffer 0.4.1, whose pool wakes its waiters after releasing their list, and narrow the waker rule to waits on a cancellation signal's event. ([#187](https://github.com/base-rs/base-scheduler/pull/187))
- Spare an affine Native worker's wakes for a watcher while an idle worker watches it, bounding each watcher's park by half the stall threshold. ([#186](https://github.com/base-rs/base-scheduler/pull/186))
- Find Native's idle workers by their sleeping flags rather than keeping a shared count of them. ([#185](https://github.com/base-rs/base-scheduler/pull/185))
- Keep each Native worker's sleeping flag apart from the flags other workers search, and wake only workers that are sleeping. ([#184](https://github.com/base-rs/base-scheduler/pull/184))
- Let a selector worker declare itself affine, so that Native keeps the tasks its turns wake on its worker unless that worker stalls. ([#183](https://github.com/base-rs/base-scheduler/pull/183))
- Build Native and the selector lifecycle traits without the readiness selector, so that a selector from another crate can drive Native on targets such as Hermit. ([#182](https://github.com/base-rs/base-scheduler/pull/182))

## v0.8.0

**Breaking changes**

- `FrozenBuffer` is now `SharedLease`, re-exported from base-buffer with the same methods; rename uses of `base_scheduler::FrozenBuffer` to `base_scheduler::SharedLease`, including in base-scheduler-iouring's `IoUringBuffer`, whose `ReceiveBuffer::Frozen` is now `BufferSlice<SharedLease>`. ([#176](https://github.com/base-rs/base-scheduler/pull/176))
- base-scheduler depends on base-buffer 0.4 and re-exports its owned-I/O traits and pool types, so a crate that implements or names them through base-buffer uses base-buffer 0.4; base-buffer 0.3's types implement base-scheduler 0.7's traits, not these. ([#176](https://github.com/base-rs/base-scheduler/pull/176))

**Changes**

- Re-export the owned-I/O traits and pool storage from base-buffer 0.4, keeping HeapBufferPool as a wrapper that adds cancellation, and make the heap and io_uring pools providers for base-buffer's stream buffers and lists. ([#176](https://github.com/base-rs/base-scheduler/pull/176))
- Pin test futures on the stack and iterate an address list's vector directly, as Rust 1.101's Clippy asks. ([#177](https://github.com/base-rs/base-scheduler/pull/177))
- Turn stall rescue off in the worker timer ownership test, so that a monitor rescue cannot expire the test's due timer before the worker does. ([#173](https://github.com/base-rs/base-scheduler/pull/173))

## v0.7.0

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

## v0.6.8

- Let a pool lease freeze the front of its range as a view and keep writing after it, so that a reader can hand out pool data without copying while it reuses the rest of the slot. ([#168](https://github.com/base-rs/base-scheduler/pull/168))
- Update bake to 0.30 and bake-cargo to 0.14. ([#166](https://github.com/base-rs/base-scheduler/pull/166))
- Update the lockfile away from the yanked serde 1.0.229 and pin-project-lite 0.2.17 releases. ([#165](https://github.com/base-rs/base-scheduler/pull/165))

## v0.6.7

- Cap stream vectored transfers at the system's vector limit, so that more slices give a short count rather than an error. ([#163](https://github.com/base-rs/base-scheduler/pull/163))
- Add Clock::timeout_local, which bounds operations that are not Send. ([#162](https://github.com/base-rs/base-scheduler/pull/162))
- Update the task tooling to bake 0.25, bake-cargo 0.13.1, and base-project 0.1.16. ([#161](https://github.com/base-rs/base-scheduler/pull/161))
- Run tasks with bake::main(), which reports errors through base-console. ([#160](https://github.com/base-rs/base-scheduler/pull/160))
- Declare Rust 1.88 as the minimum supported version, as the Bake development tooling requires. ([#159](https://github.com/base-rs/base-scheduler/pull/159))
- Update the timers benchmark to base-benchmark 0.4 and bake-benchmark 0.3. ([#158](https://github.com/base-rs/base-scheduler/pull/158))

## v0.6.6

- Add SocketStreamWriter::shutdown_write, so that a protocol can end its output while it keeps reading the peer. ([#155](https://github.com/base-rs/base-scheduler/pull/155))

## v0.6.5

- Add graceful cancellation, so that a stop request ends ordinary work at once while deferred work finishes until its owner forces the stop at a deadline. ([#153](https://github.com/base-rs/base-scheduler/pull/153))

## v0.6.4

- Add `Cancellation::watch`, whose waits share one registration with the task that waits, so a connection that watches its cancellation waits on it about as cheaply as on `never`. ([#148](https://github.com/base-rs/base-scheduler/pull/148))

## v0.6.3

- Rename `Placement` to `Parent`, as Async's `parent:` names what owns the tasks a library starts, keeping `Placement` as an alias until 0.7. ([#145](https://github.com/base-rs/base-scheduler/pull/145))

## v0.6.2

- Add `Placement`, so a library can write its supervision once and let its caller choose whether work runs in place or as scope tasks. ([#143](https://github.com/base-rs/base-scheduler/pull/143))

## v0.6.1

- Add `Scope::scheduler`, so code given only a scope can use its scheduler's other capabilities. ([#141](https://github.com/base-rs/base-scheduler/pull/141))
- Generate release notes from pull request titles and `Breaking:` paragraphs. ([#140](https://github.com/base-rs/base-scheduler/pull/140))

## v0.6.0

- Implement std's `AsFd` and `AsRawFd`, or `AsSocket` and `AsRawSocket` on Windows, for `NativeSocket` and the Tokio adapter's `TokioSocket`, so applications and tests can set native options the interface does not provide, such as through socket2's `SockRef`. The socket must stay open and nonblocking.
- **Breaking:** add packet ECN. `SocketRecvResult` gains `ecn: Option<Ecn>`, the datagram's Explicit Congestion Notification marking when the system supplied it, and `SocketRecvMessage` gains a provided `ecn()` that returns `None`, overridden by `OwnedSocketRecvMessage` and `IoUringRecvMessage`. The `ReceiveEcn` option enables reporting on a packet socket (`IP_RECVTOS`, `IPV6_RECVTCLASS`), and `SendEcn` sets the marking of every datagram it sends, preserving the DSCP bits (`IP_TOS`, `IPV6_TCLASS`); on a dual-stack socket both also configure the IPv4 options on Linux and Android, while macOS uses the IPv6 options for IPv4-mapped traffic too. Every packet receive now passes room for one marking message, with no additional system call or per-socket state, so reports and gets always reflect the kernel's options, including options set natively. Native, the readiness selector, io_uring (including multishot receivers, whose configured payload capacity is unchanged) and the Tokio adapter implement them on Linux, Android and macOS; elsewhere, including Windows, the options return `Unsupported`, and stream sockets reject them with `InvalidInput`. The UDP receive benchmark shows no measurable cost. The conformance crate adds `packet_ecn_tests!`, `packet_ecn_unsupported_tests!` and `LoopbackEcnFixture`. To migrate, add `ecn: None`, or the reported marking, to `SocketRecvResult` struct literals, and the field or `..` to patterns that destructure it. See [`design/packet-ecn.md`](design/packet-ecn.md).
- Add scoped spawning. `SpawnScoped::scope` runs an asynchronous root on the calling thread and blocks until every task spawned through its `Scope` has been destroyed, as `std::thread::scope` does for threads, so scoped tasks run on the scheduler's workers while borrowing anything that outlives the call, including the scheduler itself. Awaiting a `ScopedTask` returns its output or `TaskError`, and dropping it destroys the task, as for spawned tasks. A root panic is resumed after the join; a task panic whose handle was dropped unobserved makes `scope` panic after the join. Call `scope` from synchronous code, such as a program's root; Native panics on its workers, and Tokio inside a runtime's asynchronous context. Code without a blocking root, such as code embedded in an existing Tokio application, keeps using `Spawn`. Native and the Tokio adapter implement it; other backends implement the unsafe `SpawnScoped::spawn_unchecked`, and the conformance crate's `spawn_scoped_tests!` checks them. See [`design/scoped-spawn.md`](design/scoped-spawn.md).
- Fix Native socket waits on Windows that could hang although the socket was ready, the same async-io reactor race that 0.4.0 worked around for the Tokio adapter ([smol-rs/polling#271](https://github.com/smol-rs/polling/issues/271)). Each wait now wakes the reactor whenever it leaves interest registered, and still retries its syscall only once the socket is reported ready.

## v0.5.0

- **Breaking:** remove the Direct backend, `base-scheduler-direct`; 0.4.0 is its final release. Its blocking pool could stop running jobs on Apple platforms ([#83](https://github.com/base-rs/base-scheduler/issues/83)), and its socket retry pulse spun instead of waiting ([#85](https://github.com/base-rs/base-scheduler/issues/85)). Applications should use `base-scheduler-native` as the general backend, or `base-scheduler-tokio` to run on an existing Tokio runtime. Migrate from `DirectScheduler::new(DirectOptions { threads, capacity })` to `NativeScheduler::with_options(NativeOptions { threads, capacity, ..Default::default() })`, or `NativeScheduler::new()` for the defaults. `threads` and `capacity` remain blocking-work limits, but socket I/O no longer counts against them. Direct also used `threads` as its number of task workers, whereas Native defaults `workers` to the available parallelism, so set `workers: threads` to keep the old count. Native's workers drive I/O readiness and timers, so its futures can be polled with `NativeScheduler::block_on`, as spawned tasks, or from another executor; `block_on` panics on a Native worker. `shutdown().await` still retires the scheduler. The published `base-scheduler-direct` 0.4.0 remains available on crates.io but will receive no further releases.
- **Breaking:** add `stall_rescue` to `NativeOptions` and `NativeExecutorOptions`, enabled by default. Construct them with `..Default::default()` to keep compiling when fields are added. With stall rescue, timers no longer wait for a worker that is stuck in a long poll: a monitor thread, or a worker about to go idle, fires them within about two milliseconds on Linux while another worker is idle. A worker counts as stuck once one of its timers stays due for about a millisecond without being collected, and wakes then avoid it. Previously a root sleep routed to a worker blocked for two seconds took the whole two seconds. Readiness events behind a stuck worker are not yet rescued. Blocking work should still use `spawn_blocking`. See [`design/stall-rescue.md`](design/stall-rescue.md).
- **Breaking:** every stream receive that consumes input now follows the readiness rule `read_into` already followed. This covers `read_owned`, `read_vectored`, `read_owned_vectored`, pooled `read`, and `read_vectored_with_flags` and `read_into_with_flags` when not peeking. Once a reader has received data, these reads wait on cached readiness before their syscall instead of reaching the socket first on every call, so polling one of them once can miss input already queued; use `try_read_into` or the new `try_read_vectored` to attempt a read now. With OOB support disabled (the default), a short receive may clear readiness on Linux and Android, and on macOS once kqueue reports the queue drained. On Linux and Android epoll they return `Unsupported` when urgent data is reported, as `read_into` does, and so do io_uring's borrowed and pooled reads; io_uring's owned reads (`read_owned`, `read_owned_vectored`) submit to the ring and do not observe urgent data, and the Tokio adapter keeps readiness instead of rejecting. Readers that must read across TCP urgent marks should select `with_oob_support::<true>()`. A consuming receive of zero bytes now records EOF on every backend; a peek never does. Peeks keep reaching the socket on their first poll and keep readiness until `WouldBlock`. A pooled `read` whose stream would wait now waits before taking a slot. With one worker, 64-byte echo on these paths handles 11–36% more requests per second with 14–33% less CPU per request, and 2–16% more with 6–21% less CPU with four workers; `read_into` is unchanged. See [`benchmarks/echo/results/unified-receive`](benchmarks/echo/results/unified-receive/readme.md).
- Add `SocketStreamReader::try_read_vectored`, which attempts one borrowed scatter read now, like `try_read_into`. It has a default which reads into the first nonempty range through `try_read_into`, as `std::io::Read::read_vectored` does, so existing implementations keep compiling; the readiness, io_uring and Tokio readers pass every range to one transfer. The conformance suite's `stream_try_read` accepts a short scatter read, and the opt-in `stream_try_read_vectored_spans_ranges` checks that a backend's override spans every range. `SocketRecvResult` now implements `Default`, an empty receive.
- Add `TimerQueue::pop_expired_batch` to `base-scheduler-timers`'s `local` queue, which appends expired values using only the output vector's spare capacity, so a caller can collect a bounded batch under a lock and wake them after releasing it.
- Add the `diagnostics` feature to `base-scheduler-native`, with `NativeScheduler::rescue_statistics` counting stall rescues by kind. It is not a stable interface.
- The interface no longer promises which worker or thread completes an operation, invokes a waker or expires a timer. io_uring keeping an operation on the ring that issued it is a backend choice, not a guarantee.
- Make bound owned stream reads and writes on the readiness selector (`read_owned`, `write_owned`) as cheap as borrowed ones: they now reuse the reader's or writer's cached registration, wait on cached readiness first once established, and clear readiness after a short read, instead of looking up the registration under a lock and issuing a receive that would fail before every wait. Owned-buffer echo with one worker on Linux epoll handles about 20% more requests per second with about 22% less CPU per request, matching the borrowed path.
- Reuse the bound reader's or writer's cached registration on the readiness selector for the remaining stream transfers: pooled `read`, `read_vectored`, `read_vectored_with_flags`, `read_into_with_flags`, `read_owned_vectored` and `write_owned_vectored`. They no longer look up the socket's registration under a lock or repeat admission checks on every call. A pooled `read` that would block now returns its slot and waits on cached readiness, instead of polling the socket again before and after the wait. Echo with one worker on Linux epoll handles about 24–32% more requests per second with pooled `read` (25–29% less CPU per request), and about 3–6% more with vectored and owned vectored transfers. Together with the receive rule above, these gains compound.
- Make the Tokio adapter's bound stream reads and writes cheaper. On Linux and Android, a stream reader with OOB support disabled (the default) now clears its observed readiness after a short read, as Tokio's own streams do, instead of issuing a receive that fails with `WouldBlock` before every wait. Its registration also requests priority readiness, and reported urgent data or closure keeps readiness, so bytes after an urgent mark stay readable; a socket that has reported urgent data keeps draining through `WouldBlock`. Reads and writes with `Cancellation::never()` skip the generic cancellable operation: established reads wait in one compact future, and writes make their syscall directly. 64-byte echo with one worker handles about 15–17% more requests per second with about 19% less CPU per request, borrowed and owned, about 4–7% behind raw Tokio; with four workers, CPU per request falls about 9–13%.
- Keep an io_uring socket's persistent readiness poll on the ring that issued it when its task moves to another worker, instead of cancelling it there and registering a new poll on the new worker's ring. With two or more workers, idle workers steal connection tasks often enough that a diagnostic build counted about 0.3–0.5 rebinds per HTTP request, each rebind costing a cross-ring cancellation, an eventfd write, a wake from the old ring and a new poll. The poll's notification now wakes the task from its original ring, which keeps it on that worker, as the readiness selector already does. A hello-world HTTP server with one task per connection on two or four io_uring workers serves 14–25% more requests per second with 15–24% less CPU per request, as fast as the epoll backend. One worker is unaffected.
- Keep a Native task woken by a worker's own driver turn on that worker, which owns the readiness registration or ring operation that woke it, instead of sending it to the worker that last polled it. After an idle worker stole a task, each later readiness event of that task was pushed into the thief's inbox, often with a wake. Borrowed-buffer echo on Linux epoll with four workers uses about 2–3% less CPU per request. Wakes from task polls and other threads still prefer the last polling worker. See [`benchmarks/echo/results/driver-wakes`](benchmarks/echo/results/driver-wakes/readme.md).
- Register Native timers from root futures and other executors by locking the chosen worker's queue directly, rather than sending it a command and awaiting an acknowledgment. Such registrations no longer allocate, and waker updates and release no longer wait for that worker.
- Pad Native's runnable counter to its own cache line. Whichever thread wakes a task updates it, and each runnable retirement updates it and then reads the scheduler's closed flag, which shared its line. The timer benchmark's `reuse yield` case with 64 tasks on 4 workers runs about 7% faster (114 to 106 ns per operation), with about the same instruction count.

## v0.4.0

- **Breaking:** add the required `SocketStreamReader::try_read_into`, which attempts one borrowed read now without waiting or consulting cached readiness. Polling `read_into` once with a no-op waker is not equivalent: Native, readiness and Tokio readers that have established progress wait on cached readiness first, so a single poll can miss input or EOF the kernel has already queued. Implementations of `SocketStreamReader` outside this workspace must add the method; wrappers should forward it.
- Use Native's own epoll readiness driver on Android, as on Linux, rather than the portable `polling` fallback. Android stream readers therefore follow the Linux readiness rules: without OOB support, a short receive clears readiness and reported urgent data returns `Unsupported`.
- Fix blocking pools on Apple platforms that could stop running jobs, permanently: the readiness selector's pool, which Native uses, and the Tokio adapter's pool. There, the default pthread condition variable stops waking anyone once one waiter has been passed over for 2^23 newer waits ([ioquatix/macos-pthread-cond-hang](https://github.com/ioquatix/macos-pthread-cond-hang)), which an idle worker in a busy pool can be. Idle workers now wait again every second. The direct scheduler's pool, which stopped that way in [#83](https://github.com/base-rs/base-scheduler/issues/83), is unchanged.
- Fix Tokio adapter socket waits on Windows that could hang although the socket was ready. async-io's IOCP reactor can miss interest registered from another thread ([smol-rs/polling#271](https://github.com/smol-rs/polling/issues/271)); each wait now wakes the reactor after registering interest and retries its syscall at least every 10 seconds.

## v0.3.1

- Add Unix `PipeReading` and `PipeWriting` capabilities which adopt an owned pipe descriptor, such as a child process's standard input or output, as a sequential reader or writer. Direct, readiness, Tokio and Native support them natively; io_uring uses its readiness fallback.

## v0.3.0

- Register child cancellation signals in reusable slots instead of a hash map. Creating and dropping a child no longer hashes, and steady churn does not grow the parent's registry. In the HTTP client benchmark at 32 concurrent requests, this saves about 245 user instructions per response.

- Reduce Native readiness overhead on established stream reads: skip redundant notifications for directions that are already ready, bypass cancellation wrappers for never-cancelled operations, and poll a compact receive future. Native sockets now register with the portable reactor only when a fallback wait first needs it, so `NativeSocket::retain_native` returns the new `RegisteredSocket`, which exposes the socket and its descriptor but not async-io's readiness methods. This is a breaking change for backend integrations, and a reactor registration failure surfaces at that wait.

## v0.2.0

- Correct all socket reader/writer factory lifetime bounds so connections can own sockets alongside their directional handles. Handles retain scheduler and backend access without borrowing the temporary socket reference. Backend implementors must add compatible precise capture bounds (`use<...>`); raise the workspace minimum Rust version to 1.87.

- Publish immediately available io_uring completions after nonblocking submission, reducing delivery latency while preserving cancellation, notification handling and shutdown.

- Batch io_uring completion task work on fresh thread-bound workers with deferred task running. Preserve cooperative and original-ring fallbacks, nonblocking completion progress, cancellation and movable drivers.

- Avoid an extra `WouldBlock` receive after short borrowed scalar stream reads on io_uring when OOB support is disabled. Preserve EOF notifications, racing readiness, cancellation and registration retirement; opt-in OOB and message receives keep conservative retries.

- Add compile-time `SocketStreamReader::with_oob_support` selection, disabled by default. Native Linux epoll avoids an extra receive after ordinary short scalar reads and rejects reported urgent data; opt-in support preserves ordinary-byte progress across urgent marks. Other receive paths retain conservative behavior.

## v0.1.2

- Avoid retrying blocked fallback socket operations on unrelated task wakes, reducing io_uring listener overhead while preserving immediate I/O progress.

## v0.1.1

- Reduce Linux worker-readiness overhead with native epoll event delivery and eventfd interruption, preserving precise timeouts and compatibility fallbacks.

- Drive Native socket readiness on executor workers, with lazy per-socket registration, independent concurrent waiters, and cached stream-read readiness.

- Reduce worker-readiness notification overhead while preserving independent waiters, cancellation, and shutdown wakeups.

- Return successful borrowed stream writes before constructing wait futures; retain lazy registration and ordered owned output.

- Dispatch macOS and Linux/Android readiness events through stable registration pointers, with deferred retirement and failed-registration quarantine.

- Decode macOS kqueue events directly from one reusable native-event vector, removing normalized event staging.

## v0.1.0

- Publish as `base-scheduler` in the `base-rs` organization, with package versions starting at 0.1.0.
- Rename the companion scheduler packages and Rust crate paths to the `base-scheduler` family.

Initial release of the runtime-independent scheduler interface and its seven companion crates. The workspace requires Rust 1.85 or later.

- Define separate capabilities for clocks, task spawning, bounded blocking work, address resolution, signals, process waits, and file/socket lifecycle operations. Protocol libraries depend on the capabilities they use; applications choose a backend.

- Provide scheduler-bound stream, packet, and file readers and writers. Borrowed socket operations reuse caller storage; owned operations retain stable storage through completion, including after their waiting future is dropped. Keep registration, routing, and retirement state inside each backend.

- Make cancellation explicit per operation. Provide owning task handles, bounded admission, independent resource retirement, and asynchronous cleanup. Add `Clock::timeout` with operation-first polling, distinct expiry and clock errors, and no timer registration for immediately ready operations.

- Add reusable buffer pools, unique writable chunks, retained immutable views, and owned scatter/gather storage. Support explicit read/write overlap, ordered owned stream submission and flushing, and separate file acceptance/completion waits.

- Include Direct reference and Tokio adapter backends, plus the Native work-stealing executor with worker-local event loops and timers. Provide independently driven readiness and Linux io_uring selectors, with per-worker rings, reusable request state, and optional fixed-file registrations.

- Support child process status waits, Unix process-group selection and state-change flags, native process notifications, optional io_uring `WAITID`, and bounded blocking fallbacks. A started blocking wait may finish after cancellation and delay shutdown.

- Supply reusable conformance suites, cross-backend I/O examples, and matched network, file, buffer, and timer benchmarks. CI checks Linux, macOS, Windows, the minimum Rust version, and complete measured source-region coverage.

- Keep the reusable timer capability and concrete io_uring multishot receiver API experimental. Portable application code uses the bound reader/writer capabilities.
