// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{Cancellation, OperationResult, PacketBatch, PacketBatchLimits};
use std::{future::Future, io};

/// Sequential batched packet sends through a fixed execution service, many datagrams per system call where the platform allows. The handle was made with a capacity of system messages per call and allocates nothing per call.
///
/// Where the platform segments datagrams (UDP GSO on Linux), each batch is sent as one message within [`limits`](Self::limits), and several messages go into one system call. Elsewhere each datagram is its own system call.
pub trait SocketPacketBatchWriter: Send {
    /// What one system message carries now. `segments` drops to 1 for good if the writer finds that the socket's route cannot segment datagrams.
    fn limits(&self) -> PacketBatchLimits;

    /// Send the batches in order, waiting only until something can be sent, and return how many datagrams were sent: always a prefix, of whole batches and then the first datagrams of a partly sent one. It returns at least one unless `batches` is empty, which returns zero.
    ///
    /// A batch beyond the limits is split into several messages, and one call sends at most the handle's capacity of messages. An error is returned only when nothing was sent: if a later message fails, the call returns what was sent before it, and the next call starts with that message, sending it again and reporting the error if it fails again. A zero `segment_size` in any batch fails with `ErrorKind::InvalidInput` before anything is sent. Payload access ends before each poll returns.
    ///
    /// If segmentation fails on the socket's route (`EIO` on Linux, or `EINVAL` before any segmented send of this writer succeeded), the writer stops segmenting and resends from the failed message, one datagram per message, within the same call.
    fn write_batches(
        &mut self,
        batches: &[PacketBatch<'_>],
        cancellation: &Cancellation,
    ) -> impl Future<Output = OperationResult<usize>> + Send;

    /// Stop writing and await registration retirement without cancellation. Stop using the writer when close begins; retry close after errors or abandonment to establish retirement.
    fn close(&mut self) -> impl Future<Output = io::Result<()>> + Send;
}
