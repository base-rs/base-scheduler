// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

/// What one system message of a [`SocketPacketBatchWriter`](crate::SocketPacketBatchWriter) carries. A batch beyond either limit is split into several messages within the same call, so the limits size batches rather than bound them. Construct it with [`new`](Self::new); fields may be added.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct PacketBatchLimits {
    /// The most datagrams one message carries: 1 where the platform does not segment datagrams, or after the writer found that the socket's route cannot.
    pub segments: usize,
    /// The most payload bytes one system message carries.
    pub bytes: usize,
}

impl PacketBatchLimits {
    /// Limits of `segments` datagrams and `bytes` payload bytes per message.
    pub const fn new(segments: usize, bytes: usize) -> Self {
        Self { segments, bytes }
    }
}
