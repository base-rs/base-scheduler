// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::socket_batch_io::{self, BatchSender};
use crate::socket_operations::Retained;
use crate::{Interest, NativeSocket, ReadinessSelector};
use base_scheduler::{
    Cancellation, OperationResult, PacketBatch, PacketBatchLimits, SocketPacketBatchWriter,
    SocketType,
};
use std::io;

/// Scheduler-bound batch packet writer; registration remains private to this backend.
pub(crate) struct ReadinessSocketPacketBatchWriter<'a> {
    scheduler: &'a ReadinessSelector,
    socket: NativeSocket,
    /// The socket's readiness registration, retained from the first `WouldBlock`.
    registration: Retained,
    sender: BatchSender,
    closing: bool,
}

impl<'a> ReadinessSocketPacketBatchWriter<'a> {
    /// Allocate storage for `capacity` messages without submitting payload I/O. Applications normally use the scheduler factory.
    pub(crate) fn new(
        scheduler: &'a ReadinessSelector,
        socket: &NativeSocket,
        capacity: usize,
    ) -> io::Result<Self> {
        if scheduler.socket_type(socket)? == SocketType::Stream {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a packet writer requires a packet socket",
            ));
        }
        let capacity = socket_batch_io::capacity(capacity)?;
        Ok(Self {
            scheduler,
            sender: BatchSender::new(socket.get_ref(), capacity),
            socket: socket.retain(),
            registration: Retained::default(),
            closing: false,
        })
    }
}

impl SocketPacketBatchWriter for ReadinessSocketPacketBatchWriter<'_> {
    fn limits(&self) -> PacketBatchLimits {
        self.sender.limits()
    }

    async fn write_batches(
        &mut self,
        batches: &[PacketBatch<'_>],
        cancellation: &Cancellation,
    ) -> OperationResult<usize> {
        cancellation.check()?;
        if self.closing {
            return Err(io::Error::from(io::ErrorKind::BrokenPipe).into());
        }
        socket_batch_io::validate(batches)?;
        if batches.is_empty() {
            return Ok(0);
        }
        let sender = &mut self.sender;
        self.scheduler
            .socket_io_eager(
                &self.socket,
                &mut self.registration,
                Interest::Writable,
                cancellation,
                |socket| sender.send(socket, batches),
            )
            .await
    }

    async fn close(&mut self) -> io::Result<()> {
        self.closing = true;
        Ok(())
    }
}
