// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::Interest;
use crate::SocketMessage;
use crate::{
    TokioScheduler, TokioSocket,
    blocking_pool::admission_error,
    socket_io::{self, IoVectors},
    tokio_scheduler::wait_close,
};
use base_scheduler::*;
use socket2::Socket;
use std::{io, net::Shutdown};

impl TokioScheduler {
    // All payload access happens synchronously inside the readiness callback. Pending futures retain their owners; the reactor retains no payload pointers.
    pub(crate) async fn socket_operation<Input: Send, Output: Send>(
        &self,
        socket: &TokioSocket,
        mut input: Input,
        cancellation: &Cancellation,
        interest: Interest,
        mut operation: impl FnMut(&Socket, &mut Input) -> io::Result<Output> + Send,
    ) -> (OperationResult<Output>, Input) {
        let result = self
            .socket_result(socket, cancellation, || {
                socket.io_with(
                    interest,
                    |socket| operation(socket, &mut input),
                    false,
                    |_| false,
                )
            })
            .await;
        (result, input)
    }

    /// A packet batch handle's transfer: after the socket checks, one synchronous attempt, and only if that would block, a cancellable wait for readiness that continues it, so that a transfer that completes at once builds no future to wait with. The caller has checked the cancellation, as a handle does before its own checks.
    pub(crate) async fn socket_io_eager<Output: Send>(
        &self,
        socket: &TokioSocket,
        interest: Interest,
        cancellation: &Cancellation,
        mut operation: impl FnMut(&Socket) -> io::Result<Output> + Send,
    ) -> OperationResult<Output> {
        // The attempt can complete at once: charged before the checks, so that they follow any give-way, and given back
        // if it would block, as tokio's own I/O does. A failed check completes the operation, so it keeps the unit.
        let progress = std::future::poll_fn(tokio::task::coop::poll_proceed).await;
        if let Err(error) = self.check_socket(socket) {
            progress.made_progress();
            return Err(error.into());
        }
        match socket.attempt(interest, &mut operation) {
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                drop(progress);
                // `socket_result` checks the cancellation and the socket again, as before any wait; after a `WouldBlock` that costs nothing that matters.
                self.socket_result(socket, cancellation, || {
                    socket.io_blocked(interest, operation)
                })
                .await
            }
            result => {
                progress.made_progress();
                result.map_err(Into::into)
            }
        }
    }

    /// A consuming stream receive of at most `length` bytes. Nonempty reads on an established stream may wait on cached readiness first; with `drain_short`, a positive short count clears that readiness (see `TokioSocket::io_with`).
    pub(crate) async fn socket_receive(
        &self,
        socket: &TokioSocket,
        cancellation: &Cancellation,
        length: usize,
        drain_short: bool,
        operation: impl FnMut(&Socket) -> io::Result<usize> + Send,
    ) -> OperationResult<usize> {
        // Only Linux and Android honour a drain predicate; elsewhere none is built.
        #[cfg(any(target_os = "linux", target_os = "android"))]
        let drained = move |&count: &usize| {
            crate::tokio_socket_stream_reader::short(count, length, !drain_short)
        };
        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        let drained = {
            let _ = drain_short;
            |_: &usize| false
        };
        self.socket_result(socket, cancellation, || {
            socket.io_with(Interest::Readable, operation, length > 0, drained)
        })
        .await
    }

    async fn socket_result<Output: Send, Operation>(
        &self,
        socket: &TokioSocket,
        cancellation: &Cancellation,
        operation: impl FnOnce() -> Operation + Send,
    ) -> OperationResult<Output>
    where
        Operation: std::future::Future<Output = io::Result<Output>> + Send,
    {
        use std::{
            future::{Future, poll_fn},
            pin::pin,
            task::Poll,
        };
        cancellation.check()?;
        self.check_socket(socket)?;
        // The factory lets the compiler construct the operation in its pinned local, avoiding moves of nested readiness state.
        let mut operation = pin!(operation());
        let mut cancelled = pin!(cancellation.cancelled());
        poll_fn(|context| {
            match operation.as_mut().poll(context) {
                Poll::Ready(result) => return Poll::Ready(result.map_err(Into::into)),
                Poll::Pending => (),
            }
            if cancelled.as_mut().poll(context).is_ready() {
                return Poll::Ready(Err(Cancelled.into()));
            }
            Poll::Pending
        })
        .await
    }
}

impl SocketOperation for TokioScheduler {
    type Socket = TokioSocket;
}

impl SocketOpen for TokioScheduler {
    async fn socket_open(
        &self,
        domain: SocketDomain,
        kind: SocketType,
        protocol: Option<SocketProtocol>,
        cancellation: &Cancellation,
    ) -> OperationResult<TokioSocket> {
        cancellation.check()?;
        self.check_open()?;
        TokioSocket::new(&self.runtime, socket_io::open(domain, kind, protocol)?)
            .map_err(OperationError::Io)
    }
}

impl SocketBind for TokioScheduler {
    async fn socket_bind(
        &self,
        socket: &TokioSocket,
        address: SocketAddress,
        cancellation: &Cancellation,
    ) -> OperationResult<()> {
        self.socket_operation(
            socket,
            (),
            cancellation,
            Interest::Writable,
            move |socket, _| socket.bind(&address.into()),
        )
        .await
        .0
    }
}

impl SocketListen for TokioScheduler {
    async fn socket_listen(
        &self,
        socket: &TokioSocket,
        backlog: i32,
        cancellation: &Cancellation,
    ) -> OperationResult<()> {
        self.socket_operation(
            socket,
            (),
            cancellation,
            Interest::Writable,
            move |socket, _| socket.listen(backlog),
        )
        .await
        .0
    }
}

impl SocketLocalAddress for TokioScheduler {
    fn socket_local_address(&self, socket: &TokioSocket) -> io::Result<SocketAddress> {
        self.check_socket(socket)?;
        socket.local_addr()
    }
}

impl SocketPeerAddress for TokioScheduler {
    fn socket_peer_address(&self, socket: &TokioSocket) -> io::Result<SocketAddress> {
        self.check_socket(socket)?;
        socket.peer_addr()
    }
}

impl SocketConnect for TokioScheduler {
    async fn socket_connect(
        &self,
        socket: &TokioSocket,
        address: SocketAddress,
        cancellation: &Cancellation,
    ) -> OperationResult<()> {
        self.socket_operation(
            socket,
            false,
            cancellation,
            Interest::Writable,
            move |socket, started| socket_io::connect(socket, address, started),
        )
        .await
        .0
    }
}

impl SocketAccept for TokioScheduler {
    async fn socket_accept(
        &self,
        socket: &TokioSocket,
        cancellation: &Cancellation,
    ) -> OperationResult<(TokioSocket, SocketAddress)> {
        self.socket_operation(socket, (), cancellation, Interest::Readable, |socket, _| {
            socket.accept().and_then(|(socket, address)| {
                TokioSocket::new(&self.runtime, socket)
                    .map(|socket| (socket, socket_io::address(address)))
            })
        })
        .await
        .0
    }
}

impl TokioScheduler {
    pub(crate) async fn socket_write<B: IoBuf>(
        &self,
        socket: &TokioSocket,
        buffer: B,
        cancellation: &Cancellation,
    ) -> BufferResult<B> {
        self.socket_operation(
            socket,
            buffer,
            cancellation,
            Interest::Writable,
            |socket, buffer| socket_io::send(socket, buffer.as_ref()),
        )
        .await
    }
}

impl TokioScheduler {
    pub(crate) async fn socket_send_poll(
        &self,
        socket: &TokioSocket,
        buffer: &[u8],
        flags: SocketSendFlags,
        cancellation: &Cancellation,
    ) -> OperationResult<usize> {
        self.socket_operation(
            socket,
            buffer,
            cancellation,
            Interest::Writable,
            |socket, buffer| socket_io::send_poll(socket, buffer, flags),
        )
        .await
        .0
    }
}

impl TokioScheduler {
    pub(crate) async fn socket_recvmsg_poll(
        &self,
        socket: &TokioSocket,
        buffer: &mut [std::io::IoSliceMut<'_>],
        flags: SocketReceiveFlags,
        receive: socket_io::Receive,
        mut probe: socket_io::ShutdownProbe,
        cancellation: &Cancellation,
    ) -> OperationResult<SocketReceiveResult> {
        self.socket_operation(
            socket,
            buffer,
            cancellation,
            Interest::Readable,
            move |socket, buffer| {
                let result = socket_io::recvmsg_poll(socket, buffer, flags, receive);
                match receive {
                    socket_io::Receive::Packet => probe.check(socket, result),
                    socket_io::Receive::Stream => result,
                }
            },
        )
        .await
        .0
    }
}

impl TokioScheduler {
    pub(crate) async fn socket_sendmsg_poll(
        &self,
        socket: &TokioSocket,
        buffer: &[std::io::IoSlice<'_>],
        address: Option<SocketAddress>,
        flags: SocketSendFlags,
        cancellation: &Cancellation,
    ) -> OperationResult<usize> {
        self.socket_operation(
            socket,
            buffer,
            cancellation,
            Interest::Writable,
            |socket, buffer| socket_io::sendmsg_poll(socket, buffer, address, flags),
        )
        .await
        .0
    }
}

impl TokioScheduler {
    /// Wait until `socket` is ready for `interest`. On Unix, a wait for readability on a socket other than a stream also returns at error readiness, since `ready_io` adds error interest there; the pooled packet reader, its only caller on such sockets, then receives and reports the error. On Linux and Android, a wait for writability that finds write closure without writability waits on a fresh registration, as writes do, and returns at its writability or error readiness, leaving the error to the next operation; see `stale_write_closure`.
    pub(crate) async fn socket_wait(
        &self,
        socket: &TokioSocket,
        interest: Interest,
        cancellation: &Cancellation,
    ) -> OperationResult<()> {
        self.socket_result(socket, cancellation, || socket.wait(interest))
            .await
    }
}

impl TokioScheduler {
    pub(crate) async fn socket_sendmsg<B: IoBufSequence>(
        &self,
        socket: &TokioSocket,
        message: SocketMessage<B>,
        flags: SocketSendFlags,
        transfer: socket_io::Transfer,
        cancellation: &Cancellation,
    ) -> (OperationResult<usize>, SocketMessage<B>) {
        let mut vectors = IoVectors::new();
        self.socket_operation(
            socket,
            message,
            cancellation,
            Interest::Writable,
            move |socket, message| {
                vectors.send(socket, &message.buffers, message.address, flags, transfer)
            },
        )
        .await
    }
}

impl TokioScheduler {
    pub(crate) async fn socket_recvmsg<B: IoBufSequenceMut>(
        &self,
        socket: &TokioSocket,
        buffers: B,
        flags: SocketReceiveFlags,
        receive: socket_io::Receive,
        cancellation: &Cancellation,
    ) -> (OperationResult<SocketReceiveResult>, B) {
        let mut vectors = IoVectors::new();
        let mut probe = socket_io::ShutdownProbe::default();
        self.socket_operation(
            socket,
            buffers,
            cancellation,
            Interest::Readable,
            move |socket, buffers| {
                let result = vectors.recv(socket, buffers, flags, receive);
                match receive {
                    socket_io::Receive::Packet => probe.check(socket, result),
                    socket_io::Receive::Stream => result,
                }
            },
        )
        .await
    }
}

impl SocketClose for TokioScheduler {
    async fn socket_close(&self, socket: TokioSocket) -> io::Result<()> {
        self.check_socket(&socket)?;
        let close = socket.into_close();
        let completion = self
            .cleanup
            .submit(close)
            .await
            .map_err(|error| io::Error::from(admission_error(error)))?;
        wait_close(completion).await
    }

    async fn socket_close_submit(&self, socket: TokioSocket) -> io::Result<()> {
        self.check_socket(&socket)?;
        let close = socket.into_close();
        self.cleanup
            .submit(close)
            .await
            .map(drop)
            .map_err(|error| io::Error::from(admission_error(error)))
    }
}

impl SocketShutdown for TokioScheduler {
    async fn socket_shutdown(&self, socket: &TokioSocket, how: Shutdown) -> io::Result<()> {
        self.check_socket(socket)?;
        let socket = socket.retain();
        let completion = self
            .cleanup
            .submit(move || socket.shutdown(how))
            .await
            .map_err(|error| io::Error::from(admission_error(error)))?;
        wait_close(completion).await
    }

    async fn socket_shutdown_submit(&self, socket: &TokioSocket, how: Shutdown) -> io::Result<()> {
        self.check_socket(socket)?;
        let socket = socket.retain();
        self.cleanup
            .submit(move || socket.shutdown(how))
            .await
            .map(drop)
            .map_err(|error| io::Error::from(admission_error(error)))
    }
}

#[cfg(test)]
mod tests;

impl TokioScheduler {
    pub(crate) fn socket_type(&self, socket: &TokioSocket) -> io::Result<SocketType> {
        self.check_socket(socket)?;
        crate::socket_io::recvmsg_socket_type(socket.get_ref())
    }
}
