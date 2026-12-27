// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{BufferPooling, IoBuf, OwnedBuffer, SocketOperation, SocketStreamWriter};
use std::io;

/// Construct sequential stream output bound to this scheduler. Backends select a static writer without requiring protocols to choose registration or output-progress mechanisms. Construction performs no writes and rejects non-stream sockets.
///
/// The returned handle may borrow the scheduler, but never the temporary socket
/// reference. It retains backend access independently, so the socket and handle
/// can move together. Retire and drop handles before exclusively closing the socket.
pub trait SocketStreamWriting: SocketOperation + BufferPooling {
    /// Retain the socket and reusable backend state. Owned submissions accept the [`OwnedBuffer`]s this scheduler's pools and readers hand out, so the default reader and writer compose without choosing a buffer representation. Borrowed writes do not allocate a payload pool. Subsequent operations take only payloads and cancellation, never another scheduler.
    fn socket_stream_writer<'scheduler>(
        &'scheduler self,
        socket: &Self::Socket,
    ) -> io::Result<
        impl SocketStreamWriter<Buffer = OwnedBuffer> + 'scheduler + use<'scheduler, Self>,
    >
    where
        Self::Socket: 'static;

    /// Select another stable owner type, such as `Vec<u8>` or a [`SharedBuffer`](crate::SharedBuffer). This changes storage compatibility, not the writer's ordering or backend execution strategy.
    fn socket_stream_writer_with_buffer<'scheduler, B: IoBuf>(
        &'scheduler self,
        socket: &Self::Socket,
    ) -> io::Result<impl SocketStreamWriter<Buffer = B> + 'scheduler + use<'scheduler, B, Self>>
    where
        Self::Socket: 'static;
}
