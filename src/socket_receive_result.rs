// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{Ecn, SocketAddress};

/// Metadata from one receive. Only `bytes` bytes, spread across the buffers in order, were written; their initialized lengths remain unchanged. The default is an empty receive: no bytes, no address and no truncation.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SocketReceiveResult {
    /// The number of bytes written into the supplied buffers.
    pub bytes: usize,
    /// The sender when supplied by the OS, usually for datagrams. Stream receives may return `None`; use `socket_peer_address` for the connected peer.
    pub address: Option<SocketAddress>,
    /// A datagram exceeded the total buffer length. With nonzero capacity, remaining bytes were discarded unless this was a peek. Zero-capacity receive behavior is OS-specific. `bytes` is the copied length, not the original datagram length.
    pub truncated: bool,
    /// The OS reported discarded ancillary data. Packet receives supply control storage for one ECN marking and, on Linux and Android, one coalesced segment size, so control messages enabled outside the backend that do not fit beside those set this. Control messages other than these are not exposed.
    pub control_truncated: bool,
    /// The datagram's ECN marking, when the system supplied it: while the socket's reporting is enabled, through `ReceiveEcn` or otherwise. `None` when reporting is disabled, the system supplied no marking, the control data was truncated, or for stream receives; absence is never reported as `Ecn::NotEct`.
    pub ecn: Option<Ecn>,
    /// While receive coalescing is enabled, through `ReceiveCoalescing` or otherwise: the length of each datagram of a coalesced run, consecutive in the buffers, of which the last may be shorter. `None` for one datagram and for stream receives.
    ///
    /// It is reported whenever its control message arrived intact, even if later control data was truncated. A receive with `control_truncated` set and no segment size may still be a run whose size message was lost, so a caller that enabled coalescing cannot rely on its framing.
    pub segment_size: Option<usize>,
    /// A packet receive found the socket's read side shut down, through `SocketShutdown` or otherwise, with no datagram to deliver: `bytes` is zero and nothing else is set. Every later read completes this way too, so a reader ends as it would at a stream's end, and so does a read already pending when the shutdown happens, except on Windows, where it keeps waiting (see `SocketShutdown::socket_shutdown`). Whether datagrams queued at the shutdown, or arriving after it, are delivered first depends on the system: Linux delivers them, macOS discards them, FreeBSD discards them while its receive buffer stays released, and Windows refuses them. Other systems, NetBSD, OpenBSD and DragonFly among them, keep their own behaviour and never set it. Where the shutdown appears as an empty receive from no sender, on macOS and FreeBSD and in io_uring's kernel receives on Linux 7.3, it is reported only for IPv4 and IPv6 datagram and raw sockets, whose datagrams always name their sender; on another packet socket, such as an imported Unix domain datagram socket or one opened with `SocketType::Other` for another socket type, such as SCTP or DCCP, that receive is reported as an empty datagram, since an empty datagram from an unnamed sender looks the same. Where it appears as a receive that would block, as in the other Linux backends and in io_uring's kernel receives on Linux 7.0, it is reported for every packet socket, those included. An empty datagram leaves this clear. The stream readers never set it; a stream's end is a zero-byte receive.
    pub closed: bool,
}
