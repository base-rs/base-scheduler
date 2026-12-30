// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::Interest;
use crate::socket_io::ShutdownProbe;
use crate::{NativeSocket, ReadinessSelector};
use base_scheduler::{
    BufferPoolOptions, BufferPooling, Cancellation, OperationResult,
    OwnedSocketReceiveMessage, SocketPacketReader, SocketReceiveFlags, SocketReceiveResult,
    SocketType,
};
use std::{
    future::poll_fn,
    io::{self, IoSliceMut},
    pin::pin,
    task::Poll,
};

/// Scheduler-bound packet reader; registration remains private to this backend.
pub(crate) struct ReadinessSocketPacketReader<'a> {
    scheduler: &'a ReadinessSelector,
    socket: NativeSocket,
    pool: Option<base_scheduler::HeapBufferPool>,
    closing: bool,
}

impl<'a> ReadinessSocketPacketReader<'a> {
    /// Construct the default backend composition without submitting payload I/O. Applications normally use the scheduler factory.
    pub(crate) fn new(scheduler: &'a ReadinessSelector, socket: &NativeSocket) -> io::Result<Self> {
        if scheduler.socket_type(socket)? == SocketType::Stream {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a packet reader requires a packet socket",
            ));
        }
        Ok(Self {
            scheduler,
            socket: socket.retain(),
            pool: None,
            closing: false,
        })
    }

    /// Select reusable owned receive storage, including between completed reads. Outstanding messages retain their earlier pool independently. Borrowed reads never acquire from this pool.
    pub(crate) fn with_pool(mut self, pool: base_scheduler::HeapBufferPool) -> Self {
        self.pool = Some(pool);
        self
    }
}

impl SocketPacketReader for ReadinessSocketPacketReader<'_> {
    type Message =
        OwnedSocketReceiveMessage<base_scheduler::OwnedBuffer>;

    async fn read(
        &mut self,
        cancellation: &Cancellation,
    ) -> OperationResult<Option<Self::Message>> {
        cancellation.check()?;
        if self.closing {
            return Ok(None);
        }
        if self.pool.is_none() {
            self.pool = Some(
                self.scheduler
                    .buffer_pool(BufferPoolOptions::new(2, 64 * 1024))?,
            );
        }
        let pool = self.pool.as_ref().unwrap();
        let mut probe = ShutdownProbe::default();
        loop {
            let mut buffer = pool.acquire(cancellation).await?;
            let result = {
                let mut vectors = [IoSliceMut::new(buffer.as_mut())];
                let mut receive = pin!(self.scheduler.socket_recvmsg_poll(
                    &self.socket,
                    &mut vectors,
                    SocketReceiveFlags::default(),
                    probe,
                    cancellation,
                ));
                // Each attempt is charged here, and given back if it would block, and the receive is polled without a
                // budget, since its `Pending` must mean that the socket would block.
                poll_fn(|context| {
                    let progress = std::task::ready!(base_scheduler::budget::poll_proceed(context));
                    let poll = base_scheduler::budget::unconstrained(|| receive.as_mut().poll(context));
                    if poll.is_ready() {
                        progress.made_progress();
                    }
                    Poll::Ready(poll)
                })
                .await
            };
            match result {
                Poll::Ready(result) => {
                    return result.map(|result| {
                        // The backend never reports more bytes than it was given room for.
                        debug_assert!(result.bytes <= buffer.len());
                        buffer.truncate(result.bytes);
                        (!result.closed).then(|| OwnedSocketReceiveMessage::new(result, buffer))
                    });
                }
                Poll::Pending => drop(buffer),
            }
            // The syscall-first probe consumed no message. Release scarce storage before waiting, including when this read future is later abandoned.
            self.scheduler
                .socket_wait(&self.socket, Interest::Readable, cancellation)
                .await?;
            // After a read shutdown the wait completes at once, every time; the next `WouldBlock` asks whether that is why.
            probe = ShutdownProbe::woken();
        }
    }

    async fn read_into(
        &mut self,
        buffer: &mut [u8],
        cancellation: &Cancellation,
    ) -> OperationResult<SocketReceiveResult> {
        self.read_vectored(&mut [IoSliceMut::new(buffer)], cancellation)
            .await
    }

    async fn read_vectored(
        &mut self,
        buffers: &mut [IoSliceMut<'_>],
        cancellation: &Cancellation,
    ) -> OperationResult<SocketReceiveResult> {
        cancellation.check()?;
        if self.closing {
            return Err(io::Error::from(io::ErrorKind::BrokenPipe).into());
        }
        self.scheduler
            .socket_recvmsg_poll(
                &self.socket,
                buffers,
                SocketReceiveFlags::default(),
                ShutdownProbe::default(),
                cancellation,
            )
            .await
    }

    async fn read_vectored_with_flags(
        &mut self,
        buffers: &mut [IoSliceMut<'_>],
        flags: SocketReceiveFlags,
        cancellation: &Cancellation,
    ) -> OperationResult<base_scheduler::SocketReceiveResult> {
        cancellation.check()?;
        if self.closing {
            return Err(io::Error::from(io::ErrorKind::BrokenPipe).into());
        }
        self.scheduler
            .socket_recvmsg_poll(
                &self.socket,
                buffers,
                flags,
                ShutdownProbe::default(),
                cancellation,
            )
            .await
    }

    async fn read_owned_vectored<Buffers: base_scheduler::IoBufSequenceMut>(
        &mut self,
        buffers: Buffers,
        flags: SocketReceiveFlags,
        cancellation: &Cancellation,
    ) -> (
        OperationResult<base_scheduler::SocketReceiveResult>,
        Buffers,
    ) {
        if self.closing {
            return (
                Err(io::Error::from(io::ErrorKind::BrokenPipe).into()),
                buffers,
            );
        }
        self.scheduler
            .socket_recvmsg(&self.socket, buffers, flags, cancellation)
            .await
    }

    async fn close(&mut self) -> io::Result<()> {
        self.closing = true;
        Ok(())
    }
}
