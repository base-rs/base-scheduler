// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{SocketOperation, SocketPacketBatchReader};
use std::io;

/// Construct batched packet input bound to this scheduler.
///
/// The returned handle may borrow the scheduler, but never the temporary socket
/// reference. It retains backend access independently, so the socket and handle
/// can move together. Retire and drop handles before exclusively closing the socket.
pub trait SocketPacketBatchReading: SocketOperation {
    /// Construct a batch reader for `socket` that receives up to `capacity` system messages per call, allocating its message storage now and performing no payload I/O. Stream sockets and a zero capacity are rejected with `ErrorKind::InvalidInput`; a capacity above the backend's limit per call, 1,024 messages for the readiness selector, is reduced to it.
    fn socket_packet_batch_reader<'scheduler>(
        &'scheduler self,
        socket: &Self::Socket,
        capacity: usize,
    ) -> io::Result<impl SocketPacketBatchReader + 'scheduler + use<'scheduler, Self>>
    where
        Self: Sized,
        Self::Socket: 'static;
}
