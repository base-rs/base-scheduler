// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{Cancellation, OperationResult, ReceivedPacketBatch};
use std::{
    future::Future,
    io::{self, IoSliceMut},
};

/// Sequential batched packet receives through a fixed execution service, many system messages per system call where the platform allows (`recvmmsg` on Linux). The handle was made with a capacity of messages per call and allocates nothing per call.
pub trait SocketPacketBatchReader: Send {
    /// Receive at most one system message into each slot, in order, waiting until at least one is available, and describe slot `i` in `results[i]`. Returns how many slots were filled, at most the shortest of `slots`, `results` and the capacity; empty `slots` or `results` return zero without receiving. Otherwise zero means the socket's reads are shut down, as `SocketReceiveResult::closed` describes, including for a read waiting when the shutdown happens.
    ///
    /// A message is one datagram, or a coalesced run while [`ReceiveCoalescing`](crate::ReceiveCoalescing) is enabled, which the caller splits by `segment_size`. A slot smaller than its message truncates it. An error is returned only when nothing was received. The slots are not advanced, and payload access ends before each poll returns.
    fn read_batches(
        &mut self,
        slots: &mut [IoSliceMut<'_>],
        results: &mut [ReceivedPacketBatch],
        cancellation: &Cancellation,
    ) -> impl Future<Output = OperationResult<usize>> + Send;

    /// Stop reading and await registration retirement without cancellation. Stop using the reader when close begins; close may be retried.
    fn close(&mut self) -> impl Future<Output = io::Result<()>> + Send;
}
