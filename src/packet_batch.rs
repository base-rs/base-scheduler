// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::SocketAddress;

/// Datagrams to one destination for [`SocketPacketBatchWriter::write_batches`](crate::SocketPacketBatchWriter::write_batches): `payload` holds consecutive datagrams of `segment_size` bytes, the last of which may be shorter. An empty payload is one empty datagram.
///
/// Where the platform segments datagrams (UDP GSO), a writer sends a batch as one system message within its [`PacketBatchLimits`](crate::PacketBatchLimits), and splits a larger batch into several messages. Construct it with [`new`](Self::new) or [`datagram`](Self::datagram); fields may be added, such as a per-batch ECN marking.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct PacketBatch<'a> {
    /// The datagrams, back to back.
    pub payload: &'a [u8],
    /// The length of each datagram except the last, which may be shorter. Writers reject zero with `ErrorKind::InvalidInput`.
    pub segment_size: usize,
    /// The destination, or the connected peer when `None`.
    pub address: Option<SocketAddress>,
}

impl<'a> PacketBatch<'a> {
    /// Describe the datagrams in `payload`, each `segment_size` bytes except the last, sent to `address`.
    pub const fn new(
        payload: &'a [u8],
        segment_size: usize,
        address: Option<SocketAddress>,
    ) -> Self {
        Self {
            payload,
            segment_size,
            address,
        }
    }

    /// Describe one datagram, which may be empty, sent to `address`.
    pub const fn datagram(payload: &'a [u8], address: Option<SocketAddress>) -> Self {
        let segment_size = if payload.is_empty() { 1 } else { payload.len() };
        Self::new(payload, segment_size, address)
    }

    /// The number of datagrams: one for an empty payload, and one for a zero `segment_size`, which writers reject.
    pub const fn datagrams(&self) -> usize {
        if self.payload.is_empty() || self.segment_size == 0 {
            1
        } else {
            self.payload.len().div_ceil(self.segment_size)
        }
    }
}
