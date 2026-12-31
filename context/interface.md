# Scheduler interface reference

The application I/O interface consists of scheduler-bound stream and packet readers and writers, plus file readers and writers. Construct them from the chosen scheduler, then pass cancellation to each operation. Reusable libraries can accept these resource traits directly. [I/O usage guidance](io.md) describes which form fits the data lifetime; [design](design.md) records backend contracts and implementation decisions.

## Reading the signatures

Tables omit `&self` or `&mut self` and show each asynchronous method's awaited result. `C` means `&Cancellation`; `B` is a stable owned buffer; `F` and `K` are references to the constructing scheduler's associated file and socket types. Factories are synchronous and return `io::Result<Handle>`.

- `OperationResult<T>` is `Result<T, OperationError>`, where `OperationError` is `Cancelled(Cancelled)` or `Io(io::Error)`. Its `kind()` maps cancellation to `Interrupted`; match the variant to distinguish cancellation from OS interruption. Native I/O codes are preserved when present.
- `BufferResult<B>` is `(OperationResult<usize>, B)`. The original owner is returned on every normally completed result, including errors and cancellation. It is outside `Result` deliberately.
- `close()` has no cancellation argument and returns `io::Result<()>`. Only successful close establishes backend retirement. Close and drop all handles before exclusively closing their underlying resource.
- Operation futures are lazy unless explicitly documented otherwise. Synchronous factories, task spawning, and signal subscription are explicit exceptions. Pre-cancellation prevents cancellable submission; successful progress can win concurrent cancellation. Cancellation is not rollback.
- Owned operations retain buffers and resources until backend access retires, even when a caller drops or forgets its future. Abandonment forfeits recovery of the owner; it cannot free memory still in use.
- Borrowed socket operations access buffers only synchronously inside a poll. A pending future leaves no independent kernel or worker access to those bytes or I/O vectors.
- Operation futures and I/O handles are `Send`. Static dispatch and implementation-associated types do not require a boxed future or runtime-selection features. Spawned work and its owned captures are `Send + 'static`, except inside a blocking scope, whose tasks may borrow from the code that entered it.
- A handle retains its creating scheduler and compatible resource. Its operation methods accept no replacement scheduler. Moving between workers leaves routing and registration migration internal; the scheduler and its drivers must remain alive while operations and cleanup run. No worker or thread is promised for completion, waker invocation or timer expiry. A backend may complete an operation, invoke a waker, fire a timer, drain readiness, cancel, re-route, or migrate in-flight work from any thread.

## Bound socket I/O

Use one handle per sequential execution, with independent readers and writers for concurrent input and output. Factories retain resource ownership and reusable backend state; they perform no payload I/O. Stream factories require stream sockets, and packet factories reject stream sockets and support packet-oriented transports such as datagrams.

| Factory capability | Constructor | Resource trait |
| --- | --- | --- |
| [`SocketStreamReading`](https://github.com/base-rs/base-scheduler/blob/main/src/socket_stream_reading.rs) | `socket_stream_reader(K)` | `SocketStreamReader` |
| [`SocketStreamWriting`](https://github.com/base-rs/base-scheduler/blob/main/src/socket_stream_writing.rs) | `socket_stream_writer(K)` | `SocketStreamWriter<Buffer = OwnedBuffer>` |
| [`SocketPacketReading`](https://github.com/base-rs/base-scheduler/blob/main/src/socket_packet_reading.rs) | `socket_packet_reader(K)` | `SocketPacketReader` |
| [`SocketPacketWriting`](https://github.com/base-rs/base-scheduler/blob/main/src/socket_packet_writing.rs) | `socket_packet_writer(K)` | `SocketPacketWriter` |
| [`SocketPacketBatchReading`](https://github.com/base-rs/base-scheduler/blob/main/src/socket_packet_batch_reading.rs) | `socket_packet_batch_reader(K, capacity)` | `SocketPacketBatchReader` |
| [`SocketPacketBatchWriting`](https://github.com/base-rs/base-scheduler/blob/main/src/socket_packet_batch_writing.rs) | `socket_packet_batch_writer(K, capacity)` | `SocketPacketBatchWriter` |

The default stream writer accepts the `OwnedBuffer`s the default stream reader returns, with no type annotation needed for borrowed-only output. `socket_stream_writer_with_buffer::<B>(K)` selects another stable owner type. Reader factories allocate no payload pool; the first owned read initializes default storage lazily. `socket_stream_reader_with_pool(K, pool)` and `socket_packet_reader_with_pool(K, pool)` select an application-owned shared pool budget at construction. Factories return implementation-selected handles through the reader/writer contracts; backends choose their composition without changing application operations.

The Tokio backend provides the four single-operation socket handles and the two batch handles. Native forwards its selector’s capabilities; both readiness and io_uring provide those four, and the readiness selector also provides the two batch handles.

### Stream input

[`SocketStreamReader`](https://github.com/base-rs/base-scheduler/blob/main/src/socket_stream_reader.rs) returns `OwnedBuffer`s from owned reads.

| Method | Arguments → awaited result | Semantics |
| --- | --- | --- |
| `read` | `(C) → OperationResult<Option<Buffer>>` | One owned initialized chunk. `None` means EOF or closed input. The returned chunk can outlive the reader and subsequent reads. |
| `read_into` | `(&mut [u8], C) → OperationResult<usize>` | One possibly short borrowed transfer. Zero with nonempty capacity means EOF; an empty destination completes immediately after handle and cancellation checks, without establishing EOF. |
| `read_vectored` | `(&mut [IoSliceMut], C) → OperationResult<usize>` | One scatter read into borrowed initialized ranges. No read-exact or framing behavior. A scatter longer than the system's vector limit (`IOV_MAX`, 1024 on Linux and macOS) reads into a prefix rather than failing: backends skip leading empty ranges, then pass at most that many. |
| `try_read_into` | `(&mut [u8]) → io::Result<usize>`, synchronous | One borrowed read attempted now. It never waits, registers interest or consults cached readiness, so it observes input, EOF and errors the transport has already queued. `WouldBlock` means no input now. Zero with nonempty capacity means EOF; an empty destination returns zero once the handle is open and no abandoned owned operation retains it. Closing the scheduler does not affect it, and it does not detect urgent data. Wrappers forward it to their inner reader. |
| `try_read_vectored` | `(&mut [IoSliceMut]) → io::Result<usize>`, synchronous | `try_read_into` across borrowed ranges, possibly short. Entirely empty storage returns zero once the handle is open. The provided default passes the first nonempty range to `try_read_into`, as `std::io::Read::read_vectored` does; this workspace's backends pass every range to one transfer, up to the system's vector limit as for `read_vectored`. |
| `close` | `() → io::Result<()>` | Stop input and await registration retirement. Does not close or shut down the socket; returned chunks remain valid. |

Every receive which consumes input, whatever its shape, follows one readiness policy: after the reader has received data it may wait on cached readiness before its syscall, so polling it once can miss input already queued. Use `try_read_into` or `try_read_vectored` to attempt a receive now. Peeks reach the socket on their first poll, unless the [cooperative budget](execution.md#the-cooperative-budget) is spent. Ordinary errors and cancellation end the current wait without closing the reader or rolling back consumed bytes. An owned read waiting for storage is cancellable. Idle demand-driven reception returns its payload storage before waiting for readiness, so unused connections need not reserve the entire shared pool budget.

### Stream output

[`SocketStreamWriter`](https://github.com/base-rs/base-scheduler/blob/main/src/socket_stream_writer.rs) associates `Buffer: IoBuf`.

| Method | Arguments → awaited result | Semantics |
| --- | --- | --- |
| `write` | `(&[u8], C) → OperationResult<usize>` | Await prior submitted output, then make one possibly partial borrowed transfer. The unwritten suffix remains the caller's responsibility. |
| `write_vectored` | `(&[IoSlice], C) → OperationResult<usize>` | The same ordering with borrowed vectors; short progress does not advance the caller's slices. A gather longer than the system's vector limit (`IOV_MAX`, 1024 on Linux and macOS) writes a prefix rather than failing: backends skip leading empty ranges, then pass at most that many. |
| `submit` | `(Buffer, C) → Result<(), (OperationError, Buffer)>` | Finish the prior logical write, then accept the complete new owner. Rejection returns it unchanged and writes none of it. Accepted partial-write retries progress without further handle polling. |
| `flush` | `(C) → OperationResult<()>` | Await all accepted output or its terminal error. Cancelling this wait does not cancel accepted output. Success means socket acceptance, not peer acknowledgement or a future zero-copy memory-retirement notification. |
| `shutdown_write` | `(C) → OperationResult<()>` | Await accepted output as `flush` does, then shut down the whole socket's write direction, so the peer reads the end of the stream while the socket's readers keep reading. A failed or cancelled wait shuts nothing down, and a cancelled one can be repeated; cancellation governs only that wait. Afterwards writes fail, and a `submit` reports its failure at the next `flush` or `submit`; shutting down again, or after a reset, may fail depending on the platform. `Unsupported` by default, so wrapping writers must forward it. |
| `close` | `() → io::Result<()>` | Stop admission, cancel unfinished output, and await backend access and registration retirement. No implicit flush or socket shutdown. |

The submission token continues to govern accepted output until its send result. An accepted cancellation or error ends that output sequence because a transferred prefix cannot be rolled back. Owners are released as soon as backend access safely ends, independently of flush. After close begins, perform only close retries. Separate writers and direct socket aliases do not share ordering.

### Packet input and output

[`SocketPacketReader`](https://github.com/base-rs/base-scheduler/blob/main/src/socket_packet_reader.rs) associates an owned `Message: SocketReceiveMessageMut`. Each successful read represents one packet.

| Method | Arguments → awaited result | Semantics |
| --- | --- | --- |
| `read` | `(C) → OperationResult<Option<Message>>` | One independently owned message with payload, source metadata, and truncation status. An empty datagram is `Some`; `None` means a closed reader or the socket's reads shut down. |
| `read_into` | `(&mut [u8], C) → OperationResult<SocketReceiveResult>` | Receive one packet into borrowed storage, preserving source and truncation metadata. Once the socket's reads are shut down, zero bytes with `closed` set. |
| `read_vectored` | `(&mut [IoSliceMut], C) → OperationResult<SocketReceiveResult>` | Receive one packet across borrowed ranges; preserve the same message metadata. A packet cannot be split, so more ranges than the system's vector limit fail with its error (`EMSGSIZE` on Linux and macOS). |
| `close` | `() → io::Result<()>` | Stop input and await registration retirement, preserving already returned messages. |

Once the socket's reads are shut down, through `SocketShutdown` or otherwise, a packet read that finds nothing to deliver completes rather than waits, as does a read waiting at the time: `read` returns `None`, the forms returning a `SocketReceiveResult` return zero bytes with `closed` set, and `read_batches` returns zero. An empty datagram never sets `closed`. Linux still delivers datagrams queued at the shutdown or arriving after it; macOS discards them and Windows refuses them. FreeBSD discards them too while its receive buffer stays released, as a shutdown releases it and only `SO_RCVBUF` reserves it again. Other systems, NetBSD, OpenBSD and DragonFly among them, keep the system's behaviour. On macOS and FreeBSD and on io_uring's kernel receives, where the shutdown appears as an empty receive from no sender, only IPv4 and IPv6 datagram and raw sockets, whose datagrams always name their sender, report it; on another socket, such as an imported Unix domain socket, that receive is an empty datagram. After a write shutdown, packet sends fail with `BrokenPipe` on every platform.

[`SocketPacketWriter`](https://github.com/base-rs/base-scheduler/blob/main/src/socket_packet_writer.rs) sends one packet per operation. `address: Option<SocketAddress>` selects a destination; `None` uses the connected peer.

| Method | Arguments → awaited result | Semantics |
| --- | --- | --- |
| `write` | `(&[u8], address, C) → OperationResult<usize>` | Send one packet from borrowed storage. |
| `write_vectored` | `(&[IoSlice], address, C) → OperationResult<usize>` | Gather borrowed ranges into one packet without requiring a contiguous application copy. A packet cannot be split, so more ranges than the system's vector limit fail with its error (`EMSGSIZE` on Linux and macOS). |
| `write_owned` | `(B: IoBuf, address, C) → BufferResult<B>` | Retain a stable owner through one send and return it alongside the result. |
| `close` | `() → io::Result<()>` | Await registration retirement without closing or shutting down the socket. |

### Packet batches

Batch handles move many datagrams per system call: `sendmmsg` with UDP segmentation (`UDP_SEGMENT`) and `recvmmsg` on Linux and Android, one datagram per call elsewhere. A handle's `capacity`, at least 1 and capped by the backend, bounds the system messages of one call; its arrays are allocated once, when it is made.

| Method | Arguments → awaited result | Semantics |
| --- | --- | --- |
| `SocketPacketBatchWriter::limits` | `(&writer) → PacketBatchLimits` | `segments`, the most datagrams one message carries (1 without segmentation offload), and `bytes`, the most payload one message carries. Larger batches are split into several messages. |
| `write_batches` | `(&[PacketBatch], C) → OperationResult<usize>` | Send the batches in order, returning the datagrams sent: always a prefix, at least one unless there are no batches. An error is returned only when nothing was sent; a later failure returns the prefix, and the next call starts with the failed message. A zero `segment_size` is rejected with `InvalidInput` before sending. |
| `SocketPacketBatchReader::read_batches` | `(&mut [IoSliceMut], &mut [ReceivedPacketBatch], C) → OperationResult<usize>` | Receive at most one message into each slot, waiting for at least one, and return the slots filled; zero, for nonempty slots and results, once the socket's reads are shut down. |
| `close` | `() → io::Result<()>` | As for the single-operation handles. |

A `PacketBatch` is a contiguous `payload` of consecutive datagrams of `segment_size` bytes, the last possibly shorter, with one destination `address` (`None` for the connected peer); `PacketBatch::datagram` makes a batch of one. If a segmented send fails with `EIO`, which Linux returns when the route cannot offload it, the writer turns segmentation off for good and resends the same call one datagram per message; `EINVAL` does the same until its first successful segmented send. `ReceivedPacketBatch` carries a slot's `bytes`, `segment_size`, `address`, `truncated`, `control_truncated` and `ecn`, as `SocketReceiveResult` does. `PacketBatch`, `PacketBatchLimits` and `ReceivedPacketBatch` are `#[non_exhaustive]`; construct them with `new`.

`SocketReceiveResult` contains the copied byte count, optional source address, payload truncation, ancillary-data truncation, a packet's ECN marking, and its coalesced segment size. Packet receives pass room for one marking message, and on Linux and Android one segment-size message, and report the marking as `ecn: Option<Ecn>` when the system supplied it, which it does while reporting is enabled; otherwise, after truncated control data, and for streams, `ecn` is `None`, never `Ecn::NotEct`. `segment_size: Option<usize>` is `Some(size)` when the receive holds a coalesced run of datagrams of `size` bytes, the last possibly shorter, and `None` for one datagram; it is reported whenever its control message arrived intact. Other ancillary bytes are not exposed. Ordinary packet reads consume packets; explicit receive flags can request peeking. Buffer registration remains an implementation strategy.

## Bound file I/O

[`FileReading::file_reader`](https://github.com/base-rs/base-scheduler/blob/main/src/file_reading.rs) and [`FileWriting::file_writer`](https://github.com/base-rs/base-scheduler/blob/main/src/file_writing.rs) synchronously construct scheduler-bound handles from `F`. Reuse each handle for one sequential operation stream. Independent handles may operate on the same file concurrently.

| Resource/method | Arguments → awaited result | Semantics |
| --- | --- | --- |
| `FileReader::read` | `(B: IoBufMut, C) → BufferResult<B>` | One initialized-buffer read at the OS cursor; preserve short counts. |
| `FileReader::read_at` | `(B: IoBufMut, offset: u64, C) → BufferResult<B>` | One read at an explicit position. |
| `FileWriter::write` | `(B: IoBuf, C) → BufferResult<B>` | One potentially partial write at the OS cursor. |
| `FileWriter::write_at` | `(B: IoBuf, offset: u64, C) → BufferResult<B>` | One write at an explicit position. |
| `FileWriter::write_all` | `(B: IoBuf, C) → BufferResult<B>` | Sequence short writes; success reports the full length, and zero progress on nonempty output is `WriteZero`. The original owner is returned even after partial effects. |
| Either handle's `close` | `() → io::Result<()>` | Stop admission and await accepted operation and registration retirement; drop the handle afterwards. Does not close the file. |

Handles have no private logical position. Ordinary reads and writes share the underlying OS cursor with every file alias; serialize dependent cursor operations. Offsets must fit in `i64`. Unix positioned operations leave the shared cursor unchanged; Windows implementations may use `seek_read` and `seek_write`, which change it. Handles do not emulate a private cursor. Success does not establish durability: finish writes before `file_sync`.

Owned file operations may outlive dropped futures. Reusing that sequential handle can return `WouldBlock` while accepted access or an uncollected completion reserves its reusable state. Joining independent reader and writer futures overlaps work without an extra task or a submission-specific API.

### Separate file submission waits

`FileReader` exposes `read_submit` and `read_at_submit`; `FileWriter` exposes `write_submit` and `write_at_submit`. Arguments match the ordinary methods, with per-call cancellation and no scheduler argument. Awaiting admission returns:

```rust,ignore
Result<impl Future<Output = BufferResult<B>> + Send + 'static, (OperationError, B)>
```

Rejection returns the unchanged input owner without transferring bytes. After admission, the returned completion owns its operation state independently of the handle and cancellation reference. Accepted work can progress without polling it; a portable fallback may complete the ordinary operation before returning admission. Await completion to recover the owner and operation result. Dropping the completion forfeits recovery but never frees storage still in use. Another operation on that sequential handle can report `WouldBlock` while the operation or an uncollected completion reserves reusable state; `close()` waits for that retirement, even if the completion remains uncollected. Admission does not establish durability. Joining ordinary independent reader/writer operations remains the simple pipeline choice.

## Explicit socket transfer options

The ordinary methods remain the fast path. Use these variants when protocol semantics require flags or ownership of a complete scatter/gather sequence:

| Method | Arguments → awaited result | Semantics |
| --- | --- | --- |
| Reader `read_into_with_flags` | `(&mut [u8], SocketReceiveFlags, C) → usize` for streams, `SocketReceiveResult` for packets | One borrowed receive; `peek` observes bytes without consuming them. |
| Reader `read_vectored_with_flags` | `(&mut [IoSliceMut], SocketReceiveFlags, C) → SocketReceiveResult` | Borrowed scatter receive retaining metadata and truncation flags. |
| Reader `read_owned` | `(B: IoBufMut, C) → (OperationResult<count>, B)` | Stable owner returned on every result; packet count includes receive metadata. |
| Reader `read_owned_vectored` | `(Buffers: IoBufSequenceMut, SocketReceiveFlags, C) → (OperationResult<SocketReceiveResult>, Buffers)` | One owned scatter receive. The owner and its ranges are returned unchanged. |
| Writer `write_with_flags` / `write_vectored_with_flags` | `(borrowed bytes/vectors, [destination], SocketSendFlags, C) → usize` | One borrowed transfer; `dont_route` requests local routing. Packets accept an optional destination. |
| Writer `write_owned` | `(B: IoBuf, [destination], C) → BufferResult<B>` | One owned transfer returning the owner on every result. |
| Writer `write_owned_vectored` | `(Buffers: IoBufSequence, [destination], SocketSendFlags, C) → (OperationResult<usize>, Buffers)` | One owned gather send; packets preserve one message boundary. |

Destination arguments apply to packet writers only. Stream writes await earlier submitted output before making another transfer. No vectored method advances the caller's vectors. Vectored stream transfers, borrowed and owned, reads and writes, peeks included, transfer a prefix of a scatter or gather longer than the system's vector limit, while vectored packet transfers fail with the system's error, as `read_vectored` and `write_vectored` describe. An owned sequence retains every buffer and stable native I/O vector until access retires, including after the waiter is dropped or forgotten. Borrowed variants access bytes only synchronously within each poll. These contracts do not prescribe copies, allocations, or a particular backend mechanism. Abandoning an owned operation can leave its sequential lane busy, with successors reporting `WouldBlock` until backend access retires. Await `close()` to establish retirement.

## Filesystem control

| Capability/hook | Arguments → awaited result | Semantics |
| --- | --- | --- |
| [`FileOpen::file_open`](https://github.com/base-rs/base-scheduler/blob/main/src/file_open.rs) | `(&Path, FileOptions, C) → OperationResult<File>` | Options expose read, write, create, create-new, and truncate; append is omitted, because Linux positioned writes on an append-mode descriptor append instead of honoring their offsets. |
| [`FileSeek::file_seek`](https://github.com/base-rs/base-scheduler/blob/main/src/file_seek.rs) | `(F, SeekFrom, C) → OperationResult<u64>` | Set the shared cursor and return its new position. Serialize dependent cursor operations. |
| [`FileStat::file_stat`](https://github.com/base-rs/base-scheduler/blob/main/src/file_stat.rs) | `(F, C) → OperationResult<Metadata>` | Associated owned metadata; an observation rather than a globally atomic snapshot. |
| [`FileTruncate::file_truncate`](https://github.com/base-rs/base-scheduler/blob/main/src/file_truncate.rs) | `(F, length: u64, C) → OperationResult<()>` | Change logical size without changing the cursor. |
| [`FileSync::file_sync`](https://github.com/base-rs/base-scheduler/blob/main/src/file_sync.rs) | `(F, SyncMode, C) → OperationResult<()>` | Synchronize data or data plus metadata. Await prior writes first. Does not flush application buffers or synchronize a parent directory. |
| [`FileAllocate::file_allocate`](https://github.com/base-rs/base-scheduler/blob/main/src/file_allocate.rs) | `(F, offset: u64, length: u64, AllocationMode, C) → OperationResult<()>` | Reserve backing storage, optionally preserving logical size. Filesystem support and errors remain observable; not a durability barrier. |
| [`FileAdvice::file_advise`](https://github.com/base-rs/base-scheduler/blob/main/src/file_advice.rs) | `(F, offset: u64, length: u64, AdviceMode) → io::Result<()>` | Uncancellable hint, awaited through OS completion. Zero length means through EOF. |
| `file_advise_submit` | same arguments → `io::Result<()>` | Await admission only; execution errors are not returned. Accepted work survives abandonment. |
| [`FileClose::file_close`](https://github.com/base-rs/base-scheduler/blob/main/src/file_close.rs) | `(File by value) → io::Result<()>` | Consume exclusive ownership and await admission plus OS close. Finish operations and close/drop bound readers and writers first. Not retried after close errors. |
| `file_close_submit` | `(File by value) → io::Result<()>` | Admission only; accepted cleanup is drained by graceful shutdown. |

Files are opened only through `FileOpen`. Importing native file descriptors or handles is deferred until descriptor flags and aliases can preserve the positioned-write and exclusive-close guarantees; accepting an append-mode descriptor, for example, would let Linux positioned writes append.

[`FileMetadata`](https://github.com/base-rs/base-scheduler/blob/main/src/file_metadata.rs) exposes synchronous `file_type() → Option<FileType>`, `size() → Option<u64>`, and `accessed()`, `modified()`, `created() → Option<SystemTime>`. Absence represents unavailable information. Backends can retain native metadata and compute accessors without eagerly copying every field.

## Socket creation, control, and resolution

| Capability/hook | Arguments → result | Semantics |
| --- | --- | --- |
| [`SocketOpen::socket_open`](https://github.com/base-rs/base-scheduler/blob/main/src/socket_open.rs) | `(SocketDomain, SocketType, Option<SocketProtocol>, C) → OperationResult<Socket>` asynchronously | Open nonblocking, without explicit bind/listen/connect. `None` selects the OS default protocol. |
| [`SocketBind::socket_bind`](https://github.com/base-rs/base-scheduler/blob/main/src/socket_bind.rs) | `(K, SocketAddress, C) → OperationResult<()>` asynchronously | Bind an existing socket. |
| [`SocketListen::socket_listen`](https://github.com/base-rs/base-scheduler/blob/main/src/socket_listen.rs) | `(K, backlog: i32, C) → OperationResult<()>` asynchronously | Begin listening; OS backlog and implicit-bind rules remain observable. |
| [`SocketConnect::socket_connect`](https://github.com/base-rs/base-scheduler/blob/main/src/socket_connect.rs) | `(K, SocketAddress, C) → OperationResult<()>` asynchronously | Connect; cancellation does not undo an attempted connection. |
| [`SocketAccept::socket_accept`](https://github.com/base-rs/base-scheduler/blob/main/src/socket_accept.rs) | `(K, C) → OperationResult<(Socket, SocketAddress)>` asynchronously | Return a new socket and peer address. |
| [`SocketLocalAddress::socket_local_address`](https://github.com/base-rs/base-scheduler/blob/main/src/socket_local_address.rs) / [`SocketPeerAddress::socket_peer_address`](https://github.com/base-rs/base-scheduler/blob/main/src/socket_peer_address.rs) | `(K) → io::Result<SocketAddress>` synchronously | Inspect local or connected peer endpoint. |
| [`SocketShutdown::socket_shutdown`](https://github.com/base-rs/base-scheduler/blob/main/src/socket_shutdown.rs) | `(K, Shutdown) → io::Result<()>` asynchronously | Shutdown read, write, or both directions through completion; no cancellation token. |
| `socket_shutdown_submit` | same arguments → `io::Result<()>` | Await admission only. |
| [`SocketClose::socket_close`](https://github.com/base-rs/base-scheduler/blob/main/src/socket_close.rs) | `(Socket by value) → io::Result<()>` asynchronously | Close exclusive ownership through completion; no cancellation token. |
| `socket_close_submit` | `(Socket by value) → io::Result<()>` asynchronously | Await admission only. |
| [`SocketRegistration::register_socket`](https://github.com/base-rs/base-scheduler/blob/main/src/socket_registration.rs) / `register_listener` | `(TcpStream)` / `(TcpListener) → io::Result<Socket>` synchronously | Transfer an existing standard-library resource into the backend. |
| [`SocketGetOption<O>::socket_get_option`](https://github.com/base-rs/base-scheduler/blob/main/src/socket_get_option.rs) | `(K, option: O, C) → OperationResult<O::Value>` asynchronously | Query a typed option. |
| [`SocketSetOption<O>::socket_set_option`](https://github.com/base-rs/base-scheduler/blob/main/src/socket_set_option.rs) | `(K, option: O, value: O::Value, C) → OperationResult<()>` asynchronously | Set a typed option. |
| [`AddressResolution::address_resolve`](https://github.com/base-rs/base-scheduler/blob/main/src/address_resolution.rs) | `(name: Option<&str>, AddressService, AddressHints, C) → OperationResult<Addresses>` asynchronously | Owned associated resolution result; independent of connect policy. Preserve ordering, duplicates, socket type, protocol, and IPv6 scope. |

`SocketAddress` is the standard-library IP `SocketAddr`; this is not a Unix-domain or arbitrary native-address interface. `SocketOption` associates a `Value: Send`; supplied boolean options are `TcpNoDelay`, `SocketReuseAddress`, `SocketKeepalive`, `ReceiveEcn`, which enables a packet socket's ECN reporting, and `ReceiveCoalescing`, which lets Linux and Android deliver a run of datagrams from one sender as one receive (`UDP_GRO`), to every reader of the socket; a reader of a coalescing socket needs 65,535-byte storage and reads `segment_size`. `SendEcn`, whose value is an `Ecn`, sets the marking of every datagram a packet socket sends, preserving the DSCP bits. On a dual-stack socket the ECN options also configure the IPv4 options on Linux and Android, while macOS uses the IPv6 options for IPv4-mapped traffic too; gets read the IPv6 option. Stream sockets reject them and `ReceiveCoalescing` with `InvalidInput`; a backend or platform without support returns `Unsupported`. Implementations may support additional typed options independently.

`AddressService` selects a port or named service. Resolver errors are `AddressResolveError` carried inside `OperationError::Io`, preserving a portable category and native code when available. [`AddressInfoCollection::entries`](https://github.com/base-rs/base-scheduler/blob/main/src/address_info_collection.rs) returns borrowed `AddressInfoView` entries exposing `address`, `socket_type`, `protocol`, and explicit `to_address_info` materialization. The result owner can retain the original native address list.

## Cancellation, tasks, blocking work, and signals

| Hook | Arguments → result | Semantics |
| --- | --- | --- |
| `Cancellation::new`, `default` | `() → Cancellation` | Independent uncancelled signal. |
| `Cancellation::never` | `() → Cancellation` | Allocation-free signal that cannot be cancelled. |
| `clone`, `child` | `&Cancellation → Cancellation` | Clone shares the signal; a child receives ancestor cancellation and stop requests but does not cancel ancestors or siblings. A child of `never` is independently cancellable. |
| `deferred_child` | `&Cancellation → Cancellation` | A child that ignores its ancestors' stop requests and is cancelled only when one is forced, for work that should finish what it started. A stop or cancellation requested of it applies as usual. |
| `renew` | `(&mut Cancellation) → bool` | Keep the signal for new work, as a new child of its parent would be, when no clone, watch or child of it is left, it is not watched, and it is neither cancelled nor stopping (a deferred child of a stopping ancestor is kept, as a new one would read that stop too); false otherwise, when the caller makes a new child. Takes no lock and allocates nothing. `never` is never kept. |
| `cancel` | `() → bool` | Synchronously force cancellation of this signal and descendants, deferred ones included; true when it moves the signal from active or stopping to cancelled, false if already cancelled. Does not await their work. |
| `cancel_by` | `(Option<Instant>) → bool` | Request a graceful stop, forced no later than the deadline by the signal's owners, or only by `cancel` if `None`. A stopping signal reads as cancelled, and ordinary descendants follow it with the same deadline. Deadlines only move earlier; true when the call starts the stop or moves its deadline earlier. |
| `deadline` | `() → Option<Instant>` | The deadline of the stop this signal follows, if any. A deferred child reports only a stop requested of itself. |
| `is_cancelled`, `check` | `() → bool` / `Result<(), Cancelled>` | Observe the persistent request. Dropping a token never requests cancellation. |
| `is_never` | `() → bool` | Whether this signal can never be cancelled, allowing backends to omit cancellation registration. Children of `never` are independently cancellable. |
| `cancelled` | `() → ()` asynchronously | Wait for notification, including a stop the signal follows; dropping the wait removes its registration only. A watched signal's wait uses its watch. |
| `stop_requested` | `() → ()` asynchronously | `cancelled`, except on a deferred child, where it is ready once the child or an ancestor it defers is asked to stop, while the child stays uncancelled. |
| `enforce_deadline` | `(&impl Clock) → ()` asynchronously | Force the signal at its stop's deadline on the owner's clock, following earlier deadlines, and return once it is cancelled by anyone. |
| `watch` | `&Cancellation → Cancellation` | The same signal, whose waits share one registration with the first task that waits; that task's later waits take no lock and allocate nothing, and other tasks' waits are still woken. Clones and children are plain; a watch of `never` is `never`. Call it once in the task that waits. |
| `is_watched`, `poll_watched` | `() → bool` / `(&mut Context) → Option<Poll<()>>` | Whether the value is watched; poll a watched signal, or `never`, without a future, for operations that keep their own state. `None` for a plain signal, which waits through `cancelled`. |
| `CancellationPool::new`, `child`, `recycle` | `(parent: Cancellation, spare_count_limit: usize) → CancellationPool` / `(&mut self) → Cancellation` / `(&mut self, Cancellation) → ()` | A single owner's pool of the parent's finished children ([cancellation pools](../design/cancellation-pool.md)). `child` renews the oldest spare, or, when that one is still held, pushes it back, dropping it instead from a full pool, or drops it when it is cancelled or stopping, and makes a new child; it tries one spare and allocates nothing when it renews. `recycle` keeps at most `spare_count_limit`, dropping the oldest; it drops a cancelled or stopping child, and anything other than a plain, unwatched child of the parent, such as `child` gives out, which also fails a debug assertion. |
| `defer_cancel` | `(C, future, on_cancel: FnOnce()) → future output` | Invoke the synchronous callback once when cancellation or, on a deferred child, a stop request is observed, through `stop_requested`, then keep awaiting the protected future. Does not prevent the wrapper being dropped. |
| [`Spawn::spawn`](https://github.com/base-rs/base-scheduler/blob/main/src/spawn.rs) | `(future) → Result<Handle<T>, SpawnError>` synchronously | Register `Send + 'static` work before making it runnable. Handle owns execution lifetime; dropping it requests destruction after an active poll returns. Await yields `Result<T, TaskError>`. Closed admission rejects the future without polling it. |
| [`SpawnScoped::scope`](https://github.com/base-rs/base-scheduler/blob/main/src/spawn_scoped.rs) | `(root: AsyncFnOnce(&Scope) → T) → T` blocking | Run the root on the calling thread, then block until every task spawned through its `Scope` has been destroyed. Call it outside the scheduler's tasks and workers. A root panic is resumed after the join; a task panic dropped unobserved makes `scope` panic after the join. |
| [`Parent::place`](https://github.com/base-rs/base-scheduler/blob/main/src/parent.rs) | `(work) → Result<impl Future<Output = Result<T, TaskError>>, SpawnError>` synchronously | Implemented by `&scheduler`, which returns the work's own future to be polled in place, and by a scope, which spawns it; `scheduler()` returns the scheduler in both. A library that starts independent work, such as a server's connections, writes its supervision once and lets its caller choose. |
| [`Scope::scheduler`](https://github.com/base-rs/base-scheduler/blob/main/src/spawn_scoped.rs) | `() → &'env S` | The scheduler the scope's tasks run on, borrowed for as long as they may borrow it, so code given only a scope can use its other capabilities. |
| [`Scope::spawn`](https://github.com/base-rs/base-scheduler/blob/main/src/spawn_scoped.rs) | `(future) → Result<ScopedTask<T>, SpawnError>` synchronously | As `Spawn::spawn`, but the future and output need only be `Send` and outlive the scope, so they may borrow the scheduler and caller data. Tasks may spawn further tasks through `&Scope`. Forgetting a handle leaves its task alive and the scope waiting. |
| [`Blocking::spawn_blocking`](https://github.com/base-rs/base-scheduler/blob/main/src/blocking.rs) | `(FnOnce() → T, C) → Result<Handle<T>, BlockingError>` asynchronously | Await admission, which completes at once while the backend has room for another outstanding operation, running or queued, and otherwise waits in first-in-first-out order with other waiting calls; then be ready with an owning completion handle; admission happens before the operation starts, so the operation may wait for its caller. Operations start in the order they were admitted. Cancelling or dropping a waiting call removes it from the line and drops the closure. Operations running or queued count against the bound until they finish. Dropping a handle cannot interrupt a running operation. A worker checks cancellation before starting; running code can capture a token to cooperate. |
| [`Signals::signal_subscribe`](https://github.com/base-rs/base-scheduler/blob/main/src/signals.rs) | `(&[Signal], target: Notify<Signal>) → io::Result<Subscription>` synchronously | Associated signal identifiers and owning subscription. Dropping the subscription stops new notifications; in-progress dispatch can finish. Notifications can coalesce. |
| [`Notify::notify`](https://github.com/base-rs/base-scheduler/blob/main/src/notify.rs) | `(value) → ()` synchronously | Shared notification hook (`Notify<Value>: Send + Sync`); `Arc` targets, standard-library channel senders, and cancellation signals have implementations. Signal callbacks run outside raw signal handlers and scheduler locks. |

`TaskError` distinguishes cancellation from a retained panic payload. `SpawnError` reports closed admission or exhausted task identifiers. Backends implement scoped spawning through the unsafe `SpawnScoped::spawn_unchecked`, releasing each task's `ScopeToken` only once nothing they own can poll or drop its future again. `BlockingError` distinguishes cancellation, closed admission, and worker-start I/O failure. Task ownership and cancellation signals are separate: background work needs an owner that remains alive, and the primitive interface supplies no implicit parent-child task group.

## Time

| Capability/hook | Arguments → result | Semantics |
| --- | --- | --- |
| [`Clock::now`](https://github.com/base-rs/base-scheduler/blob/main/src/clock.rs) | `() → Instant` synchronously | Monotonic time within this scheduler's clock domain; use it in generic code instead of the system clock. |
| `sleep_until` | `(deadline: Instant, C) → OperationResult<()>` | Wait for an absolute deadline. Pre-cancellation wins even if elapsed; once waiting, observed expiry wins a simultaneous cancellation. A deadline that has passed by the first poll completes without waiting; the workspace's backends charge it their cooperative budget, so a loop of them still gives way, and, refused, it gives way once. |
| `sleep` | `(duration: Duration, C) → OperationResult<()>` | Relative deadline starts at first poll. Unrepresentable deadlines return `InvalidInput`. |
| `timeout` | `(duration: Duration, operation: F) → Result<F::Output, TimeoutError>` | Default helper for a `Send` future. Polls the operation first; only a pending operation starts the timer. Completion wins ties. The timer is polled outside the cooperative budget, so it fires around an operation that gives way to it; on the Tokio adapter a timer already due still spends Tokio's budget, and fires at most one poll later. Expiry or clock failure drops the operation, preserving its own errors separately from timeout errors. |
| `timeout_local` | `(duration: Duration, operation: F) → Result<F::Output, TimeoutError>` | As `timeout`, for an operation that is not `Send`; the returned future is not `Send`. |
| [`Timers::timer`](https://github.com/base-rs/base-scheduler/blob/main/src/timers.rs) | `() → Timer` synchronously | Infallible construction of scheduler-compatible reusable state, without registering a deadline or selecting a worker. |
| `timer_wait_until` | `(&mut Timer, deadline: Instant, C) → OperationResult<()>` | Reuse timer state with one waiter. Incompatible scheduler pairing is rejected. Cancellation after admission disarms; pre-cancellation leaves state unchanged. A deadline that has passed by the first poll spends the cooperative budget, as `sleep_until`'s does. |

Dropping an ordinary clock wait releases its registration. Reusable timer waits deliberately retain state for later reuse, potentially retaining capacity and an old waker. Dropping the timer retires it; forgetting it can leak capacity. Reusable timers remain experimental. Deadlines from independently advancing clock domains are not interchangeable.

`Clock::timeout` and `Clock::timeout_local` return the operation's output inside `Ok`, `TimeoutError::Elapsed` on expiry, or `TimeoutError::Clock` when sleep fails, including deadline overflow. Immediate completion needs no clock read or timer registration. Each helper drops the losing future before returning and drops both futures if abandoned. It does not request cancellation or wait for independently retiring work; a timed-out owned I/O operation may still complete in its backend. No synchronous poll is preempted.

## Buffer pools and received storage

[`BufferPooling::buffer_pool`](https://github.com/base-rs/base-scheduler/blob/main/src/buffer_pooling.rs) takes `BufferPoolOptions { buffer_count, buffer_size, alignment }` and synchronously returns `io::Result<Pool>`. `buffer_count` is an exact shared pool budget independent of worker count. Alignment is a nonzero power of two; native metadata and padding can require additional memory. Configure readers with this pool to share a bounded retention budget across connections.

[`BufferPool`](https://github.com/base-rs/base-scheduler/blob/main/src/buffer_pool.rs) is `Clone + Send + Sync + 'static` and hands out `OwnedBuffer`s. Its synchronous `buffer_count`, `buffer_size`, and `alignment` describe the whole pool, not free capacity. `try_acquire() → Option<OwnedBuffer>` never waits. `acquire(C) → Result<OwnedBuffer, Cancelled>` waits at exhaustion without silently growing. Clones share capacity; live owned buffers, shared buffers of a slot, and published I/O all count against it.

| Buffer/message method | Arguments → result | Semantics |
| --- | --- | --- |
| `SocketReceiveMessage::address` | `(&message) → Option<impl SocketAddressView>` | Borrow source metadata in its backend representation. |
| `payload` | `(&message) → &[u8]` | Exactly completed bytes, excluding metadata and unused capacity. |
| `truncated`, `control_truncated` | `(&message) → bool` | Describe the receive independently of later payload edits. |
| `ecn` | `(&message) → Option<Ecn>` | The datagram's ECN marking when the system supplied it. Provided as `None` for message types that cannot carry it. |
| `segment_size` | `(&message) → Option<usize>` | The segment size of a coalesced run, or `None` for one datagram. Provided as `None` for message types that cannot carry it. |
| `into_payload` | `(message by value) → Payload: IoBuf` | Transfer ownership of exactly the visible payload range. Borrowed address views cannot survive extraction. |
| `SocketReceiveMessageMut::payload_mut` | `(&mut message) → &mut [u8]` | Exclusive parsing or decryption access. |
| `SocketAddressView::to_socket_address` | `(&view) → SocketAddress` | Explicit portable endpoint conversion preserving IPv6 scope and flow information. |
| `OwnedBuffer::truncate` | `(&mut buffer, length: usize) → ()` | Narrow the initialized visible prefix without moving storage; a length not shorter than the data does nothing. |
| `OwnedBuffer::share` | `(buffer by value) → SharedBuffer` | End mutable access and create independently retained immutable storage. Final ownership release permits reuse. |

`IoBuf` and `IoBufMut` are unsafe stable-storage contracts. Moving the owner must not move its initialized byte allocation or change the exposed range while an operation owns it. `Vec<u8>`, boxed storage, and pooled `OwnedBuffer`s can satisfy this contract; inline byte arrays cannot. `IoBuf::slice(self, range)` retains an owned subrange without copying. `HeapBufferPool` provides `OwnedBuffer`s, which `share` makes `SharedBuffer`s; shared buffers can retain subranges, potentially pinning an entire slot. `OwnedBuffer::split_to(n)` takes the buffer's first `n` bytes as an `OwnedBuffer` of their own and keeps the rest writable, the pieces holding the slot together; `SharedBuffer::try_unique` gives the last holder an `OwnedBuffer` back. Buffer representation and recycling policy remain implementation details.

## Bounded queues

[`bounded_queue(length_limit)`](https://github.com/base-rs/base-scheduler/blob/main/src/queue.rs) returns a `QueueSender<T>` and a `QueueReceiver<T>`, which carry values from any number of tasks to one, on any threads, holding at most `length_limit` of them. It allocates the ring once; sending, receiving, waiting and waking allocate nothing, and a value moves through without its payload being copied. It panics on a length of zero, or one above `QUEUE_LENGTH_LIMIT`, which a caller taking a length limit of its own can check where the limit is given. The [design](../design/queue.md) records the protocol and its measurements.

| Method | Arguments → result | Semantics |
| --- | --- | --- |
| `QueueSender::try_send` | `(value) → Result<(), QueueTrySendError<T>>` synchronously | Queue the value at once, or return it as `Full` or, once the receiver is gone, `Closed`. |
| `send` | `(value, C) → Result<(), QueueSendError<T>>` | Wait for room and queue the value. Waiting sends are woken oldest first; a send that has not waited may take a slot freed for a woken one, which keeps its place, ahead of every send that began waiting after it. Returns it as `Closed` once the receiver is gone, or `Cancelled`; a pre-cancelled send queues nothing even with room. Dropping a waiting send drops its value, and passes on room it was woken for. |
| `is_closed`, `closed` | `() → bool` / `() → ()` asynchronously | Whether, or once, the receiver is gone. |
| `clone` | `() → QueueSender<T>` | Another sender. The queue ends once every sender is dropped. `QueueSender` is `Send + Sync` for `T: Send`. |
| `QueueReceiver::try_receive` | `(count_limit, into: FnMut(T)) → usize` synchronously | Move up to `count_limit` ready values into `into`, in order, returning how many. |
| `poll_receive` | `(&mut Context, count_limit, into) → Poll<usize>` | As `try_receive`, waiting when nothing is ready; `Ready(0)` once every sender is gone and nothing remains, or at once for a limit of 0. A waiting receiver is woken once, by the first value or the last sender's drop, or twice if it waits again while a sender is still waking it. |
| `receive` | `(count_limit, into, C) → Result<usize, Cancelled>` | `poll_receive` as a future. Pre-cancelled, it takes nothing; once waiting, values ready when it is polled win over cancellation, unless that poll gives way to the budget. |
| `ready_values` | `() → impl Iterator<Item = &T>` | Lend the values ready now, which stay ready until this receiver takes them. |
| `is_closed` | `() → bool` | Whether every sender is gone; values may remain. |

`QueueTrySendError` and `QueueSendError` return the value through `into_inner`, and format without `T: Debug`. Dropping the receiver drops the values queued, on its thread, and fails waiting and later sends; a send racing the drop may return `Ok`, its value dropped with the queue when the last sender goes. `QueueReceiver` is `Send` for `T: Send`, and `Sync` only for `T: Sync`, since it lends values.

The [cooperative budget](#cooperative-budget) is spent asymmetrically: a receive spends one unit per batch, however many values it takes, and a send one per value, only when it finds room at once. A send that waits gives its unit back, and once woken and queued spends none; the `try_` forms spend nothing.

A hand-off across workers waits for the receiver's worker to admit its wake. On Native, a send from another worker wakes the receiving task into the inbox of the worker it last ran on, which that worker admits at a check every 4 task polls within a batch and at every batch boundary, ahead of its ready queue. So a hand-off waits at most about 4 of the receiving worker's other task polls, while those are short.

## Cooperative budget

[`base_scheduler::budget`](https://github.com/base-rs/base-scheduler/blob/main/src/budget.rs) lets an executor bound how many charged operations one task poll completes, and lets a backend's operations take part.

| Item | Arguments → result | Semantics |
| --- | --- | --- |
| `BUDGET_COUNT` | `u32` | The units one task poll is given: 128. |
| `budget` | `(poll: FnOnce() → R) → R` | An executor runs each task poll inside it: the thread gets `BUDGET_COUNT` units, and the enclosing budget is restored afterwards, also when the poll unwinds. Without it, as under another executor, the thread is unconstrained. |
| `poll_proceed` | `(&mut Context) → Poll<Progress>` | An operation calls it before each attempt that can complete at once: it spends one unit, or, when none remain, wakes the task and returns `Pending`. |
| `Progress` | `made_progress(self)` | The unit spent on one attempt. `made_progress` keeps it, once the attempt completes; dropping it gives it back, as an attempt that would block does before it waits. It is not `Send`, so it cannot be held across an await of a `Send` future. |
| `refund` | `()` | Give back one unit kept with `made_progress` for an attempt that then waits, in the same task poll: for a call that learns it waits too deep to hold the guard. Nothing outside a budget. |
| `charge` | `(operation: F) → Charge<F>`, a future of `F::Output` | Await `operation` as one attempt: spend a unit before its first poll, keep it if that poll completes the operation, and give it back if the operation waits. |
| `unconstrained` | `(poll: FnOnce() → R) → R` | Run `poll` without a budget. A caller that treats `Pending` as "would block" charges each probe and polls it this way. |

The Tokio adapter spends Tokio's own budget instead, with `tokio::task::coop::poll_proceed` and `made_progress`, as Tokio's own I/O does.

## Backend composition and selector integration

Application protocols and adapters share the resource contracts above. There is no separate public dispatch, monitor, or receiver protocol. Concrete adapters keep reusable registration, request, and retirement state private; Native forwards public factories directly without adding an I/O wrapper. The conformance crate tests public resources. Backend unit tests cover ring migration, aliasing, and completion retirement.

The selector lifecycle hooks below live in `base-scheduler-selector`, not the portable interface. They let the Native executor drive independently selected I/O machinery.

| Hook | Arguments → result | Semantics |
| --- | --- | --- |
| [`Selector::close`](https://github.com/base-rs/base-scheduler/blob/main/crates/selector/src/selector.rs) | `() → ()` synchronously | Stop admission and notify waiters; retain accepted cleanup and kernel-accessible storage. Repeatable. |
| `Selector::shutdown` | `() → ()` asynchronously | Close admission and await all accepted work retiring, including abandoned futures. Keep drivers progressing while waiting. |
| [`SelectorDriver::enter`](https://github.com/base-rs/base-scheduler/blob/main/crates/selector/src/selector_driver.rs) | `(driver by value) → Worker` synchronously | Consume a movable `Send + 'static` driver into its owning worker; thread-bound routing is restored on worker destruction. |
| `SelectorDriver::monitor_host` | `(&driver) → Option<Box<dyn MonitorHost>>` | Asked of the first driver before any is entered, when stall rescue is on: where the executor runs its stall monitor. `None`, the default, gives it a thread of its own. |
| [`MonitorHost::start`](https://github.com/base-rs/base-scheduler/blob/main/crates/selector/src/monitor_host.rs) | `(host by value, pass) → io::Result<Waker>` synchronously | Run the monitor's passes one at a time, each when the last returned (`MonitorWait`) or sooner when the waker is woken, without losing a wake during a pass, on a processor that a stuck worker does not hold. Drop the pass promptly after it returns `Finished` or unwinds. |
| [`SelectorWorker::waker`](https://github.com/base-rs/base-scheduler/blob/main/crates/selector/src/selector_worker.rs) | `() → Waker` | Interrupt an event wait, including wake/sleep races; harmless after driver retirement. |
| `SelectorWorker::close` | `(&mut worker) → ()` | Begin retirement without synchronously waiting. |
| `SelectorWorker::turn` | `(&mut worker, Option<Duration>) → io::Result<bool>` | Publish a bounded completion batch and wait at most the timeout. Zero is nonblocking; `None` permits indefinite waiting. True means closed and drained. After waking tasks, return so the executor can poll them. |

Drivers publish results and wake tasks; they never poll application futures from completion processing. The executor manages runnable tasks, stealing, timers (worker-local in Native, as a backend choice), and the timeout passed to `turn`. io_uring uses one ring per worker; as a backend choice rather than a portable guarantee, active operations stay with their original ring through retirement, while subsequent operations can follow a migrated task.

Constructors, `block_on`, worker counts, `selector()`, concrete admission `close`, and runtime `shutdown` belong to the chosen backend, not a universal scheduler trait. Tokio's adapter borrows an application-owned runtime which must remain alive and driven. Native owns its executor and composes selectors. An application must keep execution services running while awaiting graceful cleanup.

The concrete io_uring multishot receiver remains a standalone backend experiment. It is not required by the bound reader/writer contract and is not an application default.

## Adopted pipes

On Unix, `PipeReading::pipe_reader(OwnedFd)` and `PipeWriting::pipe_writer(OwnedFd)` adopt an owned pipe descriptor, such as one converted from `ChildStdout` or `ChildStdin`, and set it nonblocking. `PipeReader` supplies `read_into` and `read_vectored`, where zero means end of file; `PipeWriter` supplies `write` and `write_vectored`, reporting a closed read end as `BrokenPipe`. Empty transfers complete without I/O. `close().await` retires the handle and closes the descriptor; later operations fail with `BrokenPipe`. Dropping a handle closes the descriptor. Backends reuse their socket readiness machinery with `read`/`write` system calls; io_uring uses its readiness fallback and portable reactor rather than ring polling. Unlike socket and file handles, pipe handles own their descriptor. FIFOs are unsupported. See [Pipe Adoption](../design/pipe-adoption.md).

## Child process waits

`ProcessWait` supplies `process_wait(process: ProcessId, flags: ProcessWaitFlags, C) → OperationResult<Option<ProcessWaitResult>>`. `ProcessWaitResult` contains the actual positive `pid: u32` and a standard-library `ExitStatus`. The associated selector is `i32` on Unix and `u32` on Windows.

Unix selectors follow `waitpid`: positive selects one child, `0` the current process group, `-1` any child, and values below `-1` the corresponding positive process group. Each call reports one child's status. Flags default to termination; `untraced` also reports stops and `continued` reports resumption. `nohang` returns `None` if matching children exist without a reportable state change. No matching child is an OS error. Windows supports individual process IDs and termination only; stopped/continued flags return `Unsupported`. Keep the original `Child` or another process handle alive through the wait so its ID remains valid before the lazy operation opens its own handle.

The future is lazy and pre-cancellation prevents reaping. Cancellation and shutdown never terminate the child. A started blocking fallback may keep waiting, reap after cancellation or abandonment, and delay shutdown until the child changes state. Once a status has been obtained it wins concurrent cancellation; abandoning a wait does not undo reaping. Cancel and await before handing the selected Unix children to another waiter. Dropping alone does not establish backend retirement; after abandonment, drain or shut down the backend before handing ownership to another reaper. Do not concurrently poll a retained wait during that handoff. Waiting by PID does not update `std::process::Child`'s cached status: after successful exit collection, drop that handle instead of waiting or controlling the old PID through it.
