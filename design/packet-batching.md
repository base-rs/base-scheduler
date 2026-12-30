# Packet batching

Accepted 2026-12-29 by the coordinator; Native on Linux first, then Tokio and io_uring, each in its own change.

## Requirement

Packet sockets can send and receive many datagrams per system call, using UDP segmentation offload (GSO) and receive coalescing (GRO) where the platform has them. Two new capabilities provide this, alongside the single-datagram reader and writer, which are unchanged: `SocketPacketBatchWriter` and `SocketPacketBatchReader`, constructed through `SocketPacketBatchWriting` and `SocketPacketBatchReading`. Neither allocates per call: each handle is made with a capacity and allocates its system message arrays once, when it is made.

Sending:

- `PacketBatch` describes datagrams that share a destination: a contiguous `payload` of consecutive datagrams of `segment_size` bytes, the last of which may be shorter, and an `address`, `None` for the connected peer. An empty payload is one empty datagram. A `segment_size` of zero is rejected with `ErrorKind::InvalidInput` before anything is sent.
- `write_batches(&[PacketBatch], cancellation)` sends the batches in order and returns how many datagrams were sent. What was sent is always a prefix: whole batches, then the datagrams of a partly sent batch. It waits only until something can be sent, so it returns at least one datagram unless there are no batches. An error is returned only when nothing was sent. If a later message fails, the call returns the datagrams sent before it, and the next call, which starts there, sends it again and reports the error if it fails again: Linux's `sendmmsg` discards a later message's error, so an error that does not recur is not reported.
- `limits()` returns `PacketBatchLimits`: `segments`, the most datagrams one system message carries, and `bytes`, the most payload bytes one message carries. A batch beyond either limit is split into several messages within the same call, and every message counts against the handle's capacity. `segments` is 1 where there is no segmentation offload. The limits are 64 segments, which every Linux kernel with `UDP_SEGMENT` accepts, and 65,507 bytes, the largest UDP payload over IPv4, on every socket: an IPv6 socket could carry 20 bytes more, but one limit holds for a dual-stack socket's IPv4 destinations too, and the 20 bytes are less than one segment of any QUIC size.
- On Linux and Android, the readiness selector, and Native through it, sends each message with `sendmmsg`, attaching a `UDP_SEGMENT` control message to every message that carries more than one datagram. The writer checks at construction that the socket accepts `UDP_SEGMENT` (by getting it); if it does not, `segments` is 1.
- GSO fallback: if a message that carries more than one datagram fails with `EIO` as the first message of a call, the writer turns segmentation off for good (`segments` becomes 1) and the same call resends from that message one datagram per message. Linux returns `EIO` when the route's device cannot offload the checksum. `EINVAL` is treated the same until the writer's first successful segmented send, after which it is returned as the caller's error, such as a segment larger than the path allows. Before that send, a caller's mistake that Linux also reports as `EINVAL`, such as destination port 0, turns segmentation off too, as it does in quinn-udp; the datagrams are then sent unsegmented and the error, if it recurs, returned. The state belongs to the writer handle, not the socket, so each writer learns once and no per-socket record is kept, as the ECN design requires.
- Other platforms send one datagram per system call, with `segments` 1, and never return `Unsupported` for batching itself.
- Owned forms, which take and return buffers for io_uring to hold while a request is in flight, are added with the io_uring backend as provided methods, so that the other backends keep the borrowed forms alone.
- `PacketBatch` and `PacketBatchLimits` are `#[non_exhaustive]` with public fields and constructors, so that per-batch ECN marking and a source address (`IP_PKTINFO`) can be added later without breaking callers.

Receiving:

- `read_batches(slots, results, cancellation)` receives at most one system message into each of the caller's slots, in order, and describes each in `results`. It waits until at least one message is available and returns how many slots were filled, at most the shortest of the slots, the results and the handle's capacity.
- `ReceivedPacketBatch` describes one slot: `bytes`, `segment_size`, `address`, `truncated`, `control_truncated` and `ecn`, with the meanings `SocketReceiveResult` gives them. It is `#[non_exhaustive]` with public fields, `Default`, and a constructor.
- On Linux and Android the readiness selector receives with `recvmmsg`. Other platforms receive one datagram per system call, until they would block once at least one has been received or another error ends the call, which the next call then returns.

Coalescing:

- `ReceiveCoalescing`, a boolean `SocketOption`, enables `UDP_GRO` on Linux and Android. It is off by default. While it is on, the kernel may deliver a run of datagrams from one sender with the same length and marking as one message, to every receive on the socket, single-datagram readers included.
- `SocketReceiveResult` gains `segment_size: Option<usize>`, and `SocketReceiveMessage` a provided `segment_size()` that returns `None`. `Some(size)` means the receive holds consecutive datagrams of `size` bytes, the last possibly shorter; `None` means one datagram. Every packet receive form of every backend reports it, from the same control data as the ECN marking.
- A receive smaller than the run truncates it, setting `truncated`, and the rest of the run is lost. A reader on a coalescing socket therefore needs slots of 65,535 bytes.
- The segment size is reported whenever its control message arrived intact, even if later control data was truncated. If the control data was truncated (`control_truncated`) and the segment size is `None`, the receive may still be a coalesced run whose size message was lost, so a caller that enabled coalescing cannot rely on that receive's framing.
- Every packet receive's control storage holds one ECN marking message and, on Linux and Android, one segment-size message: twice `CMSG_SPACE(sizeof(int))` there. This revises the single marking of the ECN design's control storage. Batched receives give each message the same storage.
- The option follows the ECN options' rules: stream sockets reject it with `ErrorKind::InvalidInput`, which takes precedence over `Unsupported`; a platform or kernel without it returns `ErrorKind::Unsupported` from both set and get (including `ENOPROTOOPT` from a kernel older than 5.0); a get reads the kernel option.

Left out until decided: per-batch ECN marking on send, which the user deferred in [packet ECN](packet-ecn.md) and which returns to them with QUIC's ECN work (Q9); source and destination addresses (`IP_PKTINFO`), until the QUIC transport settles its need; kernel timestamps; `SO_TXTIME`; `MSG_ZEROCOPY`.

Release: these changes ship in the next breaking release, `0.10.0`. The pull request's `Breaking:` paragraph, from which the release notes are generated, says that code that constructs `SocketReceiveResult` with a struct literal adds `segment_size: None`, or the reported size, and patterns that name every field add it or `..`. The change that completes packet reads after a read shutdown as closed adds `closed: false` in the same way, and its own `Breaking:` paragraph says that such reads, which waited, spun or returned what looked like an empty datagram, now return `None`, a result with `closed` set, or zero from `read_batches`. On Windows only reads that begin after the shutdown do; one already waiting keeps waiting until a datagram arrives or it is cancelled or dropped (on the Tokio adapter, at most until its 10 s readiness retry), as Windows reports the shutdown to no waiting read (see `context/design.md`). A later change wakes those reads at a read shutdown made through `socket_shutdown`; one made through another handle to the socket still reaches only reads that begin after it.

## Rationale

The user decided on 2026-11-20, in base-http's [QUIC and HTTP/3](../../base-http/design/http3.md) and [stateless QUIC routing](../../base-http/design/quic-routing.md) designs, that batched send and receive, GSO and GRO are base-scheduler capabilities, added when QUIC performance work starts and with measurements, and that QUIC's correctness does not depend on them.

The measurements, made 2026-12-29 on an AMD Ryzen 9 9950X3D with Linux 7.3.8 over a netkit pair and loopback, count instructions per 1,200-byte datagram across sender and receiver threads, user and kernel together. Sending one datagram per `sendto` costs 6,719; `sendmmsg` of 32 saves 3%; GSO of 32 segments costs 2,373 with software segmentation and 300 when the device segments. Receiving costs 2,214 per `recvmsg`, 1,795 with `recvmmsg` of 32, and 155 with GRO when the datagrams arrive coalesced. Over loopback, end to end, one datagram per call costs 10,668 and GSO with GRO 492, or 0.10 against 0.010 cores per Gbit/s. The network stack's cost is per message, not per system call, so offload dominates and `sendmmsg` across destinations is a smaller gain; QUIC servers still need it to batch replies across connections. quinn-udp 0.6.3, the reference, is within 4% of raw GSO on send and costs 43–51% more than raw GRO on receive.

The coordinator decided on 2026-12-29:

- the capabilities belong in base-scheduler, following the user's decision above;
- new capabilities beside the single-datagram reader and writer, which stay as they are;
- coalescing is opted into through `ReceiveCoalescing`, with `segment_size` in `SocketReceiveResult`, accepting the breaking change;
- per-batch ECN on send is left out, since the user deferred it, and goes back to them with Q9;
- pktinfo is left until the QUIC transport settles its need;
- the new structs are `#[non_exhaustive]` with constructors, so those two can be added later;
- Native on Linux first, then Tokio and io_uring, each in its own change; a real NIC is measured once Native is built.

Coalescing has to be a socket option because Linux enables it per socket, for every receive on it: a batch reader cannot turn it on for itself alone, and a single-datagram reader on the same socket would otherwise misread a coalesced run as one datagram. Reporting the segment size from every receive keeps all of the socket's readers correct.

The GSO fallback follows quinn-udp, whose writer drops to one segment on `EIO` or `EINVAL`. Limiting `EINVAL` to before the first successful segmented send keeps an oversized segment, which Linux also reports as `EINVAL`, from silently disabling offload after it has been shown to work.

The QUIC transport's expectations, from base-quic's agent: one connection and path per segmented batch; servers batching across connections with a destination per batch; one contiguous caller-owned buffer per batch at a fixed stride; receive slots of mixed senders, split by the caller; and limits reported up front rather than passed per call.

## Scope

In the interface crate: `PacketBatch`, `PacketBatchLimits`, `ReceivedPacketBatch`, the four batch traits, `ReceiveCoalescing`, `SocketReceiveResult` and `SocketReceiveMessage`.

In the backends: the batch capabilities and `ReceiveCoalescing` in the readiness selector and Native, then the Tokio adapter, then io_uring; and the segment size in every packet receive path of every backend, including io_uring's multishot experiment.

In the conformance crate: a packet batching suite and its fixture.

Documentation, in the same change: `context/interface.md`, `context/io.md`, `src/socket_receive_result.rs`, `src/socket_receive_message.rs`, the capability table in `src/lib.rs`, and the control storage paragraph of [packet ECN](packet-ecn.md).

## Validation

A conformance suite for packet batching runs over loopback, for IPv4 and IPv6, against each backend that implements the capabilities. It checks that:

- batches of single datagrams and of many segments, including a short last segment, an empty datagram and batches to several destinations, arrive intact and in order, and the returned count matches;
- a batch beyond `limits()` is split and arrives intact, and a call with more messages than the capacity returns the prefix it sent;
- a zero segment size is rejected before anything is sent, and no batches returns zero;
- with coalescing off, every receive reports `segment_size` `None`; with it on, on Linux, batched and single-datagram receives both report coalesced runs whose segments add up to what was sent;
- `ReceiveCoalescing` gets return the kernel's value, stream sockets reject it, and platforms without it return `Unsupported`;
- the batch reader fills at most the shortest of slots, results and capacity, and reports truncation of a run into a short slot.

Backend unit tests inject failures to cover the `EIO` and `EINVAL` fallbacks, `EINVAL` after a successful segmented send, an error after a partial `sendmmsg`, and control-message parsing of the segment size with and without truncation. The kernel's `EIO` cannot be produced without IPsec: on Linux 7.3 a device whose checksum offload is off, such as a netkit device after `ethtool -K nka tx off`, gets software segmentation instead, which the batching benchmark confirmed on 2026-12-29 (every segmented `sendmmsg` succeeded, at 5,623 instructions per datagram against 2,068 with offload), and loopback's offload cannot be turned off. A transport-mode ESP policy on the route returns `EIO`, but needs the `esp4` module; until a host with it is available, the fallback is covered by the injected failures alone.

Inspect each handle to confirm that it allocates only when made, and that the single-datagram paths make no additional system call.

Measure with the batching benchmark (`udpbench`): instructions per datagram for `write_batches` and `read_batches` against the raw system calls and quinn-udp, on aiko over netkit and loopback, and on hana's NIC, recorded in the pull request.
