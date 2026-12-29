// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{Ecn, SocketAddress};

/// One slot filled by [`SocketPacketBatchReader::read_batches`](crate::SocketPacketBatchReader::read_batches): one datagram, or a coalesced run of datagrams from one sender while [`ReceiveCoalescing`](crate::ReceiveCoalescing) is enabled. The fields mean what they mean in [`SocketReceiveResult`](crate::SocketReceiveResult).
///
/// The default is an empty receive, for initializing result storage. Fields may be added, such as the destination address.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct ReceivedPacketBatch {
    /// The number of bytes written into the slot.
    pub bytes: usize,
    /// The length of each coalesced datagram except the last, which may be shorter; `None` for one datagram. See `SocketReceiveResult::segment_size`.
    pub segment_size: Option<usize>,
    /// The sender, when the system supplied it.
    pub address: Option<SocketAddress>,
    /// The datagram, or the run, exceeded the slot, and the rest was discarded. `bytes` is the copied length.
    pub truncated: bool,
    /// The system discarded control data. See `SocketReceiveResult::control_truncated`.
    pub control_truncated: bool,
    /// The marking, when the system supplied it. See `SocketReceiveResult::ecn`.
    pub ecn: Option<Ecn>,
}

impl ReceivedPacketBatch {
    /// A receive of `bytes` bytes of one datagram from `address`, with no truncation and no marking.
    pub const fn new(bytes: usize, address: Option<SocketAddress>) -> Self {
        Self {
            bytes,
            segment_size: None,
            address,
            truncated: false,
            control_truncated: false,
            ecn: None,
        }
    }
}
