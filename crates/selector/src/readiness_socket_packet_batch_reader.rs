// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::socket_batch_io::{self, BatchReceiver};
use crate::socket_io::ShutdownProbe;
use crate::socket_operations::Retained;
use crate::{Interest, NativeSocket, ReadinessSelector};
use base_scheduler::{
    Cancellation, OperationResult, ReceivedPacketBatch, SocketPacketBatchReader, SocketType,
};
use std::io::{self, IoSliceMut};

/// Scheduler-bound batch packet reader; registration remains private to this backend.
pub(crate) struct ReadinessSocketPacketBatchReader<'a> {
    scheduler: &'a ReadinessSelector,
    socket: NativeSocket,
    /// The socket's readiness registration, retained from the first `WouldBlock`.
    registration: Retained,
    receiver: BatchReceiver,
    closing: bool,
}

impl<'a> ReadinessSocketPacketBatchReader<'a> {
    /// Allocate storage for `capacity` messages without submitting payload I/O. Applications normally use the scheduler factory.
    pub(crate) fn new(
        scheduler: &'a ReadinessSelector,
        socket: &NativeSocket,
        capacity: usize,
    ) -> io::Result<Self> {
        if scheduler.socket_type(socket)? == SocketType::Stream {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a packet reader requires a packet socket",
            ));
        }
        let capacity = socket_batch_io::capacity(capacity)?;
        Ok(Self {
            scheduler,
            socket: socket.retain(),
            registration: Retained::default(),
            receiver: BatchReceiver::new(capacity),
            closing: false,
        })
    }
}

impl SocketPacketBatchReader for ReadinessSocketPacketBatchReader<'_> {
    async fn read_batches(
        &mut self,
        slots: &mut [IoSliceMut<'_>],
        results: &mut [ReceivedPacketBatch],
        cancellation: &Cancellation,
    ) -> OperationResult<usize> {
        cancellation.check()?;
        if self.closing {
            return Err(io::Error::from(io::ErrorKind::BrokenPipe).into());
        }
        if slots.is_empty() || results.is_empty() {
            return Ok(0);
        }
        let receiver = &mut self.receiver;
        let mut probe = ShutdownProbe::default();
        self.scheduler
            .socket_io_eager(
                &self.socket,
                &mut self.registration,
                Interest::Readable,
                cancellation,
                |socket| {
                    let result = receiver.receive(socket, slots, results);
                    probe.check(socket, result)
                },
            )
            .await
    }

    async fn close(&mut self) -> io::Result<()> {
        self.closing = true;
        Ok(())
    }
}
