// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{Cancellation, OperationResult, ReceiveBuffer};
use std::{
    future::Future,
    io::{self, IoSliceMut},
};

/// One sequential input lane on a stream socket, bound to its creating scheduler. Independent reader and writer handles may operate concurrently. Backend registration and worker migration are internal details; moving a handle never changes its scheduler.
///
/// Owned chunks remain valid independently of the reader and can be retained for parsing or transferred to another task. Borrowed operations access payloads only synchronously within each poll, so dropping or forgetting a pending future cannot leave backend access to caller storage. Ordinary errors and cancellation end the current wait, without closing the reader or rolling back consumed bytes. No framing or read-ahead is required.
///
/// If an owned-operation future is abandoned while backend access continues, subsequent operations may report `WouldBlock` until it retires. Await `close` to establish retirement; separate handles provide independent lanes.
pub trait SocketStreamReader: Send {
    /// The owned chunk returned by [`read`](Self::read).
    type Buffer: ReceiveBuffer;

    /// Select whether ordinary reads must preserve progress across TCP urgent-data
    /// boundaries. OOB support is disabled by default. The const parameter lets
    /// backends specialize readiness handling without a runtime option check.
    ///
    /// With support disabled, backends may reject observed urgent data with
    /// `Unsupported`; this is not a filter or a guarantee that every urgent byte
    /// is detected. Socket aliases must not consume urgent data in this mode.
    /// With support enabled, ordinary reads remain usable across urgent marks;
    /// receiving the urgent byte itself remains a separate socket operation.
    /// Backends that always use conservative reads need no specialization.
    fn with_oob_support<const SUPPORT_OOB: bool>(
        self,
    ) -> impl SocketStreamReader<Buffer = Self::Buffer>
    where
        Self: Sized,
    {
        self
    }

    /// Read an owned initialized chunk. `None` means EOF or a closed reader. Holding every pool lease waits for capacity with cancellation. Idle readiness waits need not retain a payload buffer.
    fn read(
        &mut self,
        cancellation: &Cancellation,
    ) -> impl Future<Output = OperationResult<Option<Self::Buffer>>> + Send;

    /// Read once into borrowed storage, returning a possibly short count. Zero with nonempty storage is EOF. An empty destination completes with zero after checking that the handle is open and cancellation has not been requested, without establishing EOF. Successful progress wins concurrent cancellation.
    fn read_into(
        &mut self,
        buffer: &mut [u8],
        cancellation: &Cancellation,
    ) -> impl Future<Output = OperationResult<usize>> + Send;

    /// Attempt one borrowed read now, without waiting, registering interest, or consulting cached readiness. Unlike polling [`read_into`](Self::read_into) once, this always reaches the transport, so it observes input, EOF or errors the operating system has already queued. Zero with nonempty storage is EOF; `WouldBlock` means no input is available now, including while an abandoned owned operation still retains the handle. An empty destination completes with zero after checking that the handle is open, without establishing EOF. It checks only this reader's handle, not whether the scheduler is closed, and does not detect urgent data. Wrappers must forward this to their inner reader rather than polling a read.
    fn try_read_into(&mut self, buffer: &mut [u8]) -> io::Result<usize>;

    /// Attempt one borrowed scatter read now, with [`try_read_into`](Self::try_read_into)'s contract: it never waits, registers interest or consults cached readiness, unlike polling [`read_vectored`](Self::read_vectored) once. Entirely empty storage completes with zero after checking that the handle is open. The default passes the first nonempty range to `try_read_into`, a valid if possibly shorter scatter read; this workspace's backends pass every range to one transfer, up to the system's vector limit as for [`read_vectored`](Self::read_vectored). Wrappers must forward this to their inner reader rather than polling a read.
    fn try_read_vectored(&mut self, buffers: &mut [IoSliceMut<'_>]) -> io::Result<usize> {
        match buffers.iter_mut().find(|buffer| !buffer.is_empty()) {
            Some(buffer) => self.try_read_into(buffer),
            None => self.try_read_into(&mut []),
        }
    }

    /// Scatter a single read across borrowed ranges without allocating an I/O-vector array or copying payloads. Entirely empty storage follows `read_into`'s zero-capacity behavior.
    ///
    /// A scatter longer than the system accepts in one receive (`IOV_MAX`, 1024 on Linux and macOS) reads into a prefix of its ranges rather than failing: this workspace's backends skip leading empty ranges, so that nonempty storage always receives and zero still means EOF, and pass at most that many of the rest.
    fn read_vectored(
        &mut self,
        buffers: &mut [IoSliceMut<'_>],
        cancellation: &Cancellation,
    ) -> impl Future<Output = OperationResult<usize>> + Send;

    /// Perform one borrowed transfer with explicit portable flags. Payload access ends before each poll returns; successful progress is returned in that poll.
    fn read_into_with_flags(
        &mut self,
        buffer: &mut [u8],
        flags: crate::SocketReceiveFlags,
        cancellation: &Cancellation,
    ) -> impl Future<Output = OperationResult<usize>> + Send {
        async move {
            self.read_vectored_with_flags(
                &mut [std::io::IoSliceMut::new(buffer)],
                flags,
                cancellation,
            )
            .await
            .map(|result| result.bytes)
        }
    }

    /// Perform one borrowed vectored transfer with explicit flags. Vectors are never advanced implicitly; a short result leaves their ranges unchanged. A long scatter, peeking or not, reads into a prefix, as for [`read_vectored`](Self::read_vectored).
    fn read_vectored_with_flags(
        &mut self,
        buffers: &mut [std::io::IoSliceMut<'_>],
        flags: crate::SocketReceiveFlags,
        cancellation: &Cancellation,
    ) -> impl Future<Output = OperationResult<crate::SocketReceiveResult>> + Send;

    /// Perform one transfer while retaining a stable owner and return that original owner with every collected result. Backends may retain it independently until access retires after waiter abandonment.
    fn read_owned<B: crate::IoBufMut>(
        &mut self,
        mut buffer: B,
        cancellation: &Cancellation,
    ) -> impl Future<Output = crate::BufferResult<B>> + Send {
        async move {
            let result = self.read_into(buffer.as_mut(), cancellation).await;
            (result, buffer)
        }
    }

    /// Transfer one message using an owned buffer sequence with explicit flags. Return the original sequence and its unchanged ranges on success, error, and cancellation. Kernel or worker access retains the full owner and stable I/O vectors through retirement, including after future abandonment. A long scatter reads into a prefix, as for [`read_vectored`](Self::read_vectored).
    fn read_owned_vectored<Buffers: crate::IoBufSequenceMut>(
        &mut self,
        buffers: Buffers,
        flags: crate::SocketReceiveFlags,
        cancellation: &Cancellation,
    ) -> impl Future<Output = (OperationResult<crate::SocketReceiveResult>, Buffers)> + Send;

    /// Stop input and await backend access and registration retirement. This does not close or shut down the socket. Cleanup remains available after cancellation; retry it if its future is dropped. Returned chunks remain valid. Drop the retired reader before exclusively closing its socket.
    fn close(&mut self) -> impl Future<Output = io::Result<()>> + Send;
}
