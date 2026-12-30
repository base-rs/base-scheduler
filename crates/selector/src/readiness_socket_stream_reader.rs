// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::Interest;
#[cfg(unix)]
use crate::readiness_driver::Registration;
use crate::socket_io;
use crate::{NativeSocket, ReadinessSelector};
use base_scheduler::{
    BufferPoolOptions, BufferPooling, Cancellation, OperationResult,
    SocketReceiveFlags, SocketReceiveResult, SocketStreamReader,
};
#[cfg(unix)]
use std::sync::Arc;
use std::{
    future::{Future, poll_fn},
    io::{self, IoSliceMut},
    pin::pin,
    task::Poll,
};
#[cfg(unix)]
use std::{pin::Pin, task::Context};

/// Scheduler-bound stream reader; registration remains private to this backend.
pub(crate) struct ReadinessSocketStreamReader<'a, const SUPPORT_OOB: bool = false> {
    scheduler: &'a ReadinessSelector,
    socket: NativeSocket,
    #[cfg(unix)]
    registration: Option<Arc<Registration>>,
    #[cfg(unix)]
    established: bool,
    pool: Option<base_scheduler::HeapBufferPool>,
    eof: bool,
    closed: bool,
}

impl<'a, const SUPPORT_OOB: bool> ReadinessSocketStreamReader<'a, SUPPORT_OOB> {
    /// Construct the default backend composition without submitting payload I/O. Applications normally use the scheduler factory.
    pub(crate) fn new(scheduler: &'a ReadinessSelector, socket: &NativeSocket) -> io::Result<Self> {
        if scheduler.socket_type(socket)? != base_scheduler::SocketType::Stream {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "stream readers require a stream socket",
            ));
        }
        Ok(Self {
            scheduler,
            socket: socket.retain(),
            #[cfg(unix)]
            registration: None,
            #[cfg(unix)]
            established: false,
            pool: None,
            eof: false,
            closed: false,
        })
    }

    /// Select shared storage for subsequent owned reads. Already returned chunks retain their original pool. Borrowed reads require no pool; otherwise the first owned read creates two reusable 64 KiB slots.
    pub(crate) fn with_pool(mut self, pool: base_scheduler::HeapBufferPool) -> Self {
        self.pool = Some(pool);
        self
    }

    fn check_open(&self) -> io::Result<()> {
        if self.closed {
            Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "stream reader is closed",
            ))
        } else {
            Ok(())
        }
    }

    // Every stream receive which consumes input follows one rule, whatever its
    // shape: once established it waits on cached readiness before its
    // syscall, a short receive into `capacity` bytes may clear readiness, and
    // disabled OOB support rejects reported urgent data. A peek consumes
    // nothing, so neither its count nor a wait proves anything about the
    // queue; peeks use `peek_with` instead.
    #[cfg(unix)]
    async fn read_with(
        &mut self,
        capacity: usize,
        cancellation: &Cancellation,
        mut receive: impl FnMut(&socket2::Socket) -> io::Result<usize> + Send + Unpin,
    ) -> OperationResult<usize> {
        // An established registration needs no setup, and a worker wait
        // observes driver closure itself. Keep its state compact when the
        // cancellation is never, or watched, whose waits share a registration.
        if let (true, Some(group), Some(registration)) = (
            cancellation.is_never() || cancellation.is_watched(),
            &self.scheduler.readiness,
            &self.registration,
        ) {
            self.scheduler.check_open()?;
            let receiving = Receive::<_, SUPPORT_OOB> {
                group,
                direction: registration.direction(Interest::Readable),
                socket: self.socket.get_ref(),
                receive,
                capacity,
                probe: !self.established,
                listener: None,
            };
            // A never-cancelled read awaits the receive alone, measured faster
            // than sharing the watched path's wrapper.
            let result = if cancellation.is_never() {
                receiving.await.map_err(Into::into)
            } else {
                cancellation.check()?;
                let mut receiving = std::pin::pin!(receiving);
                std::future::poll_fn(|context| {
                    if let Poll::Ready(result) = receiving.as_mut().poll(context) {
                        return Poll::Ready(result.map_err(Into::into));
                    }
                    cancellation
                        .poll_watched(context)
                        .unwrap_or(Poll::Pending)
                        .map(|()| Err(base_scheduler::Cancelled.into()))
                })
                .await
            };
            if matches!(result, Ok(count) if count != 0) {
                self.established = true;
            }
            return result;
        }
        let result = {
            let scheduler = self.scheduler;
            let operation = pin!(async {
                let Some(group) = &self.scheduler.readiness else {
                    return self.socket.io(Interest::Readable, receive).await;
                };
                let mut probe = !self.established;
                if self.registration.is_none() {
                    // A reader whose socket has never blocked stays here, so this attempt is charged, and given back
                    // if it would block; `Receive` then charges its own attempts.
                    let progress = poll_fn(base_scheduler::budget::poll_proceed).await;
                    // Preserve immediate errors and retry across registration.
                    let result = receive(self.socket.get_ref());
                    if !matches!(&result, Err(error) if error.kind() == io::ErrorKind::WouldBlock) {
                        progress.made_progress();
                        return result;
                    }
                    // A failed registration completes the read, so it keeps the unit, as it does in `socket_io_wait`.
                    match self.socket.registrations.get(group, self.socket.get_ref()) {
                        Ok(registration) => {
                            drop(progress);
                            self.registration = Some(registration);
                        }
                        Err(error) => {
                            progress.made_progress();
                            return Err(error);
                        }
                    }
                    probe = true;
                }
                Receive::<_, SUPPORT_OOB> {
                    group,
                    direction: self
                        .registration
                        .as_ref()
                        .expect("a waiting stream retains its registration")
                        .direction(Interest::Readable),
                    socket: self.socket.get_ref(),
                    receive,
                    capacity,
                    probe,
                    listener: None,
                }
                .await
            });
            scheduler.cancellable(cancellation, operation).await
        };
        if matches!(result, Ok(count) if count != 0) {
            self.established = true;
        }
        result
    }
    #[cfg(not(unix))]
    async fn read_with(
        &mut self,
        _capacity: usize,
        cancellation: &Cancellation,
        receive: impl FnMut(&socket2::Socket) -> io::Result<usize> + Send,
    ) -> OperationResult<usize> {
        self.scheduler
            .cancellable(cancellation, self.socket.io(Interest::Readable, receive))
            .await
    }

    // A peek reaches the socket first, keeps readiness after any count and
    // clears only the observation preceding `WouldBlock`, without rejecting
    // urgent data. A reader which has registered waits on its own
    // registration; otherwise the scheduler's operation registers the socket.
    async fn peek_with<T: Send>(
        &self,
        cancellation: &Cancellation,
        receive: impl FnMut(&socket2::Socket) -> io::Result<T> + Send,
    ) -> OperationResult<T> {
        #[cfg(unix)]
        if let (Some(group), Some(registration)) = (&self.scheduler.readiness, &self.registration) {
            let mut receive = receive;
            let direction = registration.direction(Interest::Readable);
            let socket = self.socket.get_ref();
            // A peek of received bytes completes at once: its first attempt is charged before the checks, so that
            // they follow any give-way, and given back if it would block. A failed check completes the peek, so it
            // keeps the unit.
            let progress = poll_fn(base_scheduler::budget::poll_proceed).await;
            let checked = cancellation
                .check()
                .map_err(base_scheduler::OperationError::from)
                .and_then(|()| self.scheduler.check_open().map_err(base_scheduler::OperationError::from));
            if let Err(error) = checked {
                progress.made_progress();
                return Err(error);
            }
            let observed = direction.snapshot();
            match receive(socket) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    drop(progress);
                    direction.clear(observed);
                }
                result => {
                    progress.made_progress();
                    return result.map_err(Into::into);
                }
            }
            let peek = async {
                loop {
                    direction.wait(group).await?;
                    let observed = direction.snapshot();
                    match receive(socket) {
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                            direction.clear(observed);
                        }
                        result => return result,
                    }
                }
            };
            return self.scheduler.cancellable(cancellation, peek).await;
        }
        self.scheduler
            .socket_io_charged(&self.socket, Interest::Readable, cancellation, receive)
            .await
    }

    // One immediate receive for the `try_` reads: no wait and no readiness.
    fn try_read_with(
        &mut self,
        empty: bool,
        receive: impl FnOnce(&socket2::Socket) -> io::Result<usize>,
    ) -> io::Result<usize> {
        self.check_open()?;
        if self.eof || empty {
            return Ok(0);
        }
        let count = receive(self.socket.get_ref())?;
        if count == 0 {
            self.eof = true;
        }
        Ok(count)
    }

    // Whether a pooled read should wait before taking a slot: an established
    // reader whose cached readiness is clear would wait before its syscall
    // anyway, so it need not hold storage meanwhile. Reported urgent data
    // skips the wait, so a reader without OOB support rejects it now.
    #[cfg(unix)]
    fn wait_first(&self) -> bool {
        let Some(registration) = self.registration.as_ref().filter(|_| self.established) else {
            return false;
        };
        let observed = registration.direction(Interest::Readable).snapshot();
        #[cfg(any(target_os = "linux", target_os = "android"))]
        if rejects_urgent::<SUPPORT_OOB>(observed) {
            return false;
        }
        observed & 1 == 0
    }

    // Wait for readability after a pooled receive returned its buffer. A
    // pending receive on worker-owned readiness has retained its registration,
    // so this waits on its direction instead of probing the socket again.
    async fn wait_readable(&self, cancellation: &Cancellation) -> OperationResult<()> {
        #[cfg(unix)]
        if let (Some(group), Some(registration)) = (&self.scheduler.readiness, &self.registration) {
            return self
                .scheduler
                .cancellable(
                    cancellation,
                    registration.direction(Interest::Readable).wait(group),
                )
                .await;
        }
        self.scheduler
            .socket_wait(&self.socket, Interest::Readable, cancellation)
            .await
    }
}

// Linux and Android epoll report urgent data, which a reader without OOB
// support rejects instead of reading short at its mark.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn rejects_urgent<const SUPPORT_OOB: bool>(observed: usize) -> bool {
    !SUPPORT_OOB && observed & 4 != 0
}

// The registered receive loop. Between polls it retains only the borrowed
// socket state and a pending wait's listener.
#[cfg(unix)]
struct Receive<'a, F, const SUPPORT_OOB: bool> {
    group: &'a crate::readiness_driver::DriverGroup,
    direction: &'a crate::readiness_driver::Direction,
    socket: &'a socket2::Socket,
    receive: F,
    capacity: usize,
    probe: bool,
    listener: Option<crate::readiness_driver::Listener<'a>>,
}
#[cfg(unix)]
impl<F, const SUPPORT_OOB: bool> Future for Receive<'_, F, SUPPORT_OOB>
where
    F: FnMut(&socket2::Socket) -> io::Result<usize> + Unpin,
{
    type Output = io::Result<usize>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        loop {
            let observed = this.direction.snapshot();
            #[cfg(any(target_os = "linux", target_os = "android"))]
            if rejects_urgent::<SUPPORT_OOB>(observed) {
                // The rejection completes the read at once, so it spends a unit, as an attempt would.
                std::task::ready!(base_scheduler::budget::poll_proceed(cx)).made_progress();
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "TCP urgent data is not supported by this reader",
                )));
            }
            if !this.probe && observed & 1 == 0 {
                #[cfg(test)]
                tests::before_wait();
                if let Err(error) =
                    std::task::ready!(this.direction.poll_wait(this.group, &mut this.listener, cx))
                {
                    return Poll::Ready(Err(error));
                }
                continue;
            }
            // Each attempt can complete at once: charged, and given back if it would block.
            let progress = std::task::ready!(base_scheduler::budget::poll_proceed(cx));
            this.probe = false;
            match (this.receive)(this.socket) {
                Ok(count) => {
                    progress.made_progress();
                    // The backend and OOB policy determine when a short
                    // receive is sufficient to clear this generation.
                    this.direction
                        .clear_after_read::<SUPPORT_OOB>(observed, count, this.capacity);
                    return Poll::Ready(Ok(count));
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    drop(progress);
                    this.direction.clear(observed);
                }
                Err(error) => {
                    progress.made_progress();
                    return Poll::Ready(Err(error));
                }
            }
        }
    }
}

impl<const SUPPORT_OOB: bool> SocketStreamReader for ReadinessSocketStreamReader<'_, SUPPORT_OOB> {
    fn with_oob_support<const OOB: bool>(self) -> impl SocketStreamReader {
        ReadinessSocketStreamReader::<OOB> {
            scheduler: self.scheduler,
            socket: self.socket,
            #[cfg(unix)]
            registration: self.registration,
            #[cfg(unix)]
            established: self.established,
            pool: self.pool,
            eof: self.eof,
            closed: self.closed,
        }
    }

    async fn read(&mut self, cancellation: &Cancellation) -> OperationResult<Option<base_scheduler::OwnedBuffer>> {
        cancellation.check()?;
        if self.closed || self.eof {
            return Ok(None);
        }
        if self.pool.is_none() {
            self.pool = Some(
                self.scheduler
                    .buffer_pool(BufferPoolOptions::new(2, 64 * 1024))?,
            );
        }
        loop {
            #[cfg(unix)]
            if self.wait_first() {
                self.wait_readable(cancellation).await?;
            }
            // The buffer does not borrow the pool, so the receive can borrow the reader.
            let mut buffer = self
                .pool
                .as_ref()
                .expect("owned reads initialize their pool")
                .acquire(cancellation)
                .await?;
            let result = {
                let bytes = buffer.as_mut();
                let capacity = bytes.len();
                let mut reading = pin!(self.read_with(capacity, cancellation, |socket| {
                    socket_io::recv_poll(socket, bytes, SocketReceiveFlags::default())
                }));
                // Each attempt is charged here, and given back if it would block, and the receive is polled without a
                // budget, since its `Pending` must mean that the socket would block.
                poll_fn(|context| {
                    let progress = std::task::ready!(base_scheduler::budget::poll_proceed(context));
                    let poll = base_scheduler::budget::unconstrained(|| reading.as_mut().poll(context));
                    if poll.is_ready() {
                        progress.made_progress();
                    }
                    Poll::Ready(poll)
                })
                .await
            };
            match result {
                Poll::Ready(result) => {
                    let count = result?;
                    if count == 0 {
                        self.eof = true;
                        return Ok(None);
                    }
                    // The backend never reports more bytes than it was given room for.
                    debug_assert!(count <= buffer.len());
                    buffer.truncate(count);
                    return Ok(Some(buffer));
                }
                Poll::Pending => drop(buffer),
            }
            self.wait_readable(cancellation).await?;
        }
    }

    async fn read_into(
        &mut self,
        buffer: &mut [u8],
        cancellation: &Cancellation,
    ) -> OperationResult<usize> {
        self.check_open()?;
        if self.eof || buffer.is_empty() {
            cancellation.check()?;
            return Ok(0);
        }
        let count = self
            .read_with(buffer.len(), cancellation, |socket| {
                socket_io::recv_poll(socket, buffer, SocketReceiveFlags::default())
            })
            .await?;
        if count == 0 {
            self.eof = true;
        }
        Ok(count)
    }

    fn try_read_into(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let empty = buffer.is_empty();
        self.try_read_with(empty, |socket| {
            socket_io::recv_poll(socket, buffer, SocketReceiveFlags::default())
        })
    }

    fn try_read_vectored(&mut self, buffers: &mut [IoSliceMut<'_>]) -> io::Result<usize> {
        let empty = buffers.iter().all(|buffer| buffer.is_empty());
        self.try_read_with(empty, |socket| {
            socket_io::recvmsg_poll(
                socket,
                buffers,
                SocketReceiveFlags::default(),
                socket_io::Receive::Stream,
            )
            .map(|result| result.bytes)
        })
    }

    async fn read_vectored(
        &mut self,
        buffers: &mut [IoSliceMut<'_>],
        cancellation: &Cancellation,
    ) -> OperationResult<usize> {
        self.check_open()?;
        if self.eof || buffers.iter().all(|buffer| buffer.is_empty()) {
            cancellation.check()?;
            return Ok(0);
        }
        // A stream receive passes only its window of the ranges, so a full window is not a short read.
        let capacity = base_scheduler::vectors::stream_capacity(buffers);
        let count = self
            .read_with(capacity, cancellation, |socket| {
                socket_io::recvmsg_poll(
                    socket,
                    buffers,
                    SocketReceiveFlags::default(),
                    socket_io::Receive::Stream,
                )
                .map(|result| result.bytes)
            })
            .await?;
        if count == 0 {
            self.eof = true;
        }
        Ok(count)
    }

    async fn read_vectored_with_flags(
        &mut self,
        buffers: &mut [IoSliceMut<'_>],
        flags: SocketReceiveFlags,
        cancellation: &Cancellation,
    ) -> OperationResult<base_scheduler::SocketReceiveResult> {
        self.check_open()?;
        if self.eof || buffers.iter().all(|buffer| buffer.is_empty()) {
            cancellation.check()?;
            return Ok(SocketReceiveResult::default());
        }
        if flags.peek {
            return self
                .peek_with(cancellation, |socket| {
                    socket_io::recvmsg_poll(socket, buffers, flags, socket_io::Receive::Stream)
                })
                .await;
        }
        // The receive keeps its full result here and reports only its count.
        let mut received = SocketReceiveResult::default();
        // A stream receive passes only its window of the ranges, so a full window is not a short read.
        let capacity = base_scheduler::vectors::stream_capacity(buffers);
        let count = self
            .read_with(capacity, cancellation, |socket| {
                received =
                    socket_io::recvmsg_poll(socket, buffers, flags, socket_io::Receive::Stream)?;
                Ok(received.bytes)
            })
            .await?;
        self.eof |= count == 0;
        Ok(received)
    }

    async fn read_owned_vectored<Buffers: base_scheduler::IoBufSequenceMut>(
        &mut self,
        buffers: Buffers,
        flags: SocketReceiveFlags,
        cancellation: &Cancellation,
    ) -> (OperationResult<SocketReceiveResult>, Buffers) {
        let mut buffers = buffers;
        if let Err(error) = self.check_open() {
            return (Err(error.into()), buffers);
        }
        if let Err(error) = cancellation.check() {
            return (Err(error.into()), buffers);
        }
        if self.eof || (0..buffers.buffer_count()).all(|index| buffers.buffer(index).is_empty()) {
            return (Ok(SocketReceiveResult::default()), buffers);
        }
        if flags.peek {
            let mut vectors = socket_io::IoVectors::new();
            let result = self
                .peek_with(cancellation, |socket| {
                    vectors.recv(socket, &mut buffers, flags, socket_io::Receive::Stream)
                })
                .await;
            return (result, buffers);
        }
        // Like `read_owned`, every receive completes synchronously within this
        // future, which retains the owner and returns it with every outcome.
        let mut received = SocketReceiveResult::default();
        // A stream receive passes only its window of the ranges, so a full window is not a short read.
        let capacity = base_scheduler::vectors::sequence_capacity(&buffers);
        let result = {
            let mut vectors = socket_io::IoVectors::new();
            let (buffers, received) = (&mut buffers, &mut received);
            self.read_with(capacity, cancellation, move |socket| {
                *received = vectors.recv(socket, buffers, flags, socket_io::Receive::Stream)?;
                Ok(received.bytes)
            })
            .await
        };
        self.eof |= matches!(result, Ok(0));
        (result.map(|_| received), buffers)
    }

    async fn read_owned<B: base_scheduler::IoBufMut>(
        &mut self,
        mut buffer: B,
        cancellation: &Cancellation,
    ) -> base_scheduler::BufferResult<B> {
        if let Err(error) = self.check_open() {
            return (Err(error.into()), buffer);
        }
        if self.eof || buffer.as_ref().is_empty() {
            return (cancellation.check().map(|()| 0).map_err(Into::into), buffer);
        }
        // Readiness completes every receive synchronously, so the owned range
        // shares the borrowed path. This future retains the owner, which
        // every outcome returns.
        let result = {
            let bytes = buffer.as_mut();
            self.read_with(bytes.len(), cancellation, |socket| {
                socket_io::recv_poll(socket, bytes, SocketReceiveFlags::default())
            })
            .await
        };
        if matches!(result, Ok(0)) {
            self.eof = true;
        }
        (result, buffer)
    }
    async fn close(&mut self) -> io::Result<()> {
        self.closed = true;
        Ok(())
    }
}

#[cfg(all(test, unix))]
mod tests;
