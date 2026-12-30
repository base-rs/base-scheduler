// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{Interest, SocketMessage};
use crate::{
    NativeSocket, ReadinessSelector,
    blocking_pool::admission_error,
    readiness_selector::wait_close,
    socket_io::{self, IoVectors},
};
use base_scheduler::*;
use socket2::Socket;
use std::{io, net::Shutdown};

/// A handle's retained readiness registration for its socket, which [`ReadinessSelector::socket_io_eager`] uses in place of a lookup, as bound stream writers retain theirs; obtained on the first `WouldBlock`.
#[cfg(unix)]
pub(crate) type Retained = Option<std::sync::Arc<crate::readiness_driver::Registration>>;
/// Without readiness registration there is nothing to retain.
#[cfg(not(unix))]
pub(crate) type Retained = ();

/// How an operation's first attempt, by [`ReadinessSelector::socket_io_now`], would block.
pub(crate) enum Blocked<'a> {
    /// Without readiness registration: wait through the socket's own fallback.
    Fallback(std::marker::PhantomData<&'a ()>),
    /// The socket was not registered: register it, then retry.
    #[cfg(unix)]
    Unregistered(&'a std::sync::Arc<crate::readiness_driver::DriverGroup>),
    /// The socket was registered: clear the observation snapshotted before the attempt, then wait.
    #[cfg(unix)]
    Registered(
        &'a std::sync::Arc<crate::readiness_driver::DriverGroup>,
        std::sync::Arc<crate::readiness_driver::Registration>,
        usize,
    ),
}

impl ReadinessSelector {
    // All payload access happens synchronously inside the readiness callback. Pending futures retain their owners; the reactor retains no payload pointers.
    pub(crate) async fn socket_operation<Input: Send, Output: Send>(
        &self,
        socket: &NativeSocket,
        mut input: Input,
        cancellation: &Cancellation,
        interest: Interest,
        mut operation: impl FnMut(&Socket, &mut Input) -> io::Result<Output> + Send,
    ) -> (OperationResult<Output>, Input) {
        let result = self
            .socket_io_charged(socket, interest, cancellation, |socket| {
                operation(socket, &mut input)
            })
            .await;
        (result, input)
    }

    /// One attempt with [`socket_io_now`](Self::socket_io_now), then [`socket_io_wait`](Self::socket_io_wait) under
    /// [`cancellable`](Self::cancellable) if it would block. The attempt is charged and made after the checks, before
    /// either future is built, so that the attempt itself settles the unit.
    pub(crate) async fn socket_io_charged<T>(
        &self,
        socket: &NativeSocket,
        interest: Interest,
        cancellation: &Cancellation,
        mut operation: impl FnMut(&Socket) -> io::Result<T> + Send,
    ) -> OperationResult<T> {
        // Its first attempt can complete at once: charged before the checks, so that they follow any give-way, and
        // given back if it would block. A failed check completes the operation, so it keeps the unit.
        let progress = std::future::poll_fn(base_scheduler::budget::poll_proceed).await;
        let checked = cancellation
            .check()
            .map_err(OperationError::from)
            .and_then(|()| self.check_open().map_err(OperationError::from));
        if let Err(error) = checked {
            progress.made_progress();
            return Err(error);
        }
        match self.socket_io_now(socket, interest, &mut operation) {
            Ok(result) => {
                progress.made_progress();
                result.map_err(Into::into)
            }
            Err(blocked) => {
                drop(progress);
                // Its retries, after registration or a read shutdown, can complete without waiting: one more attempt,
                // given back if it waits. The unit was just given back, so this charge is never refused.
                base_scheduler::budget::charge(self.cancellable(
                    cancellation,
                    self.socket_io_wait(socket, interest, blocked, &mut Retained::default(), operation),
                ))
                .await
            }
        }
    }
    // The uncharged form, for the readiness tests of the wait itself.
    #[cfg(all(test, unix))]
    pub(crate) async fn socket_io<T>(
        &self,
        socket: &NativeSocket,
        interest: Interest,
        mut operation: impl FnMut(&Socket) -> io::Result<T> + Send,
    ) -> io::Result<T> {
        match self.socket_io_now(socket, interest, &mut operation) {
            Ok(result) => result,
            Err(blocked) => {
                self.socket_io_wait(
                    socket,
                    interest,
                    blocked,
                    &mut Retained::default(),
                    operation,
                )
                .await
            }
        }
    }

    /// As [`socket_io_charged`](Self::socket_io_charged), for a handle that retains its registration: the first attempt is made before either future is built, so that an operation that completes at once builds no future to wait with and looks nothing up. The caller has checked the cancellation, as a handle does before its own checks.
    pub(crate) async fn socket_io_eager<T>(
        &self,
        socket: &NativeSocket,
        retained: &mut Retained,
        interest: Interest,
        cancellation: &Cancellation,
        mut operation: impl FnMut(&Socket) -> io::Result<T> + Send,
    ) -> OperationResult<T> {
        // Its first attempt can complete at once: charged before the check, so that it follows any give-way, and given
        // back if it would block. A failed check completes the operation, so it keeps the unit.
        let progress = std::future::poll_fn(base_scheduler::budget::poll_proceed).await;
        if let Err(error) = self.check_open() {
            progress.made_progress();
            return Err(error.into());
        }
        match self.attempt(retained, socket, interest, &mut operation) {
            Ok(result) => {
                progress.made_progress();
                result.map_err(Into::into)
            }
            Err(blocked) => {
                drop(progress);
                // Its retries, after registration or a read shutdown, can complete without waiting: one more attempt,
                // given back if it waits. The unit was just given back, so this charge is never refused.
                base_scheduler::budget::charge(self.cancellable(
                    cancellation,
                    self.socket_io_wait(socket, interest, blocked, retained, operation),
                ))
                .await
            }
        }
    }

    /// The first attempt of [`socket_io_charged`](Self::socket_io_charged), made synchronously, so that a caller whose operation completes at once builds no future to wait with: the result, or how the operation would block, for [`socket_io_wait`](Self::socket_io_wait).
    pub(crate) fn socket_io_now<T>(
        &self,
        socket: &NativeSocket,
        interest: Interest,
        operation: &mut impl FnMut(&Socket) -> io::Result<T>,
    ) -> Result<io::Result<T>, Blocked<'_>> {
        #[cfg(unix)]
        let registration = self
            .readiness
            .as_ref()
            .and_then(|group| socket.registrations.existing(group));
        #[cfg(not(unix))]
        let registration = ();
        self.attempt(&registration, socket, interest, operation)
    }

    /// One attempt, given the socket's registration in this selector's group if it has one.
    fn attempt<T>(
        &self,
        registration: &Retained,
        socket: &NativeSocket,
        interest: Interest,
        operation: &mut impl FnMut(&Socket) -> io::Result<T>,
    ) -> Result<io::Result<T>, Blocked<'_>> {
        // Snapshot an existing edge generation before the syscall. A
        // WouldBlock then clears only the observation that preceded it,
        // without an immediate redundant retry on an already registered socket.
        #[cfg(unix)]
        let observed = registration
            .as_ref()
            .map(|registration| registration.direction(interest).snapshot());
        #[cfg(not(unix))]
        let _ = (registration, interest);
        let result = operation(socket.get_ref());
        if !matches!(&result, Err(error) if error.kind() == io::ErrorKind::WouldBlock) {
            return Ok(result);
        }
        #[cfg(unix)]
        let blocked = match (&self.readiness, registration, observed) {
            (Some(group), Some(registration), Some(observed)) => {
                Blocked::Registered(group, std::sync::Arc::clone(registration), observed)
            }
            (Some(group), ..) => Blocked::Unregistered(group),
            (None, ..) => Blocked::Fallback(std::marker::PhantomData),
        };
        #[cfg(not(unix))]
        let blocked = Blocked::Fallback(std::marker::PhantomData);
        Err(blocked)
    }

    /// Continue an operation whose first attempt, by [`socket_io_now`](Self::socket_io_now), would block, until it completes, keeping in `retained` a registration it obtains.
    pub(crate) async fn socket_io_wait<T>(
        &self,
        socket: &NativeSocket,
        interest: Interest,
        blocked: Blocked<'_>,
        retained: &mut Retained,
        operation: impl FnMut(&Socket) -> io::Result<T> + Send,
    ) -> io::Result<T> {
        #[cfg(unix)]
        {
            let mut operation = operation;
            let (group, registration, mut observed) = match blocked {
                Blocked::Fallback(_) => return socket.io_blocked(interest, operation).await,
                // Unregistered sockets still attempt ready progress before
                // registration. Retry after registration to cover that boundary.
                Blocked::Unregistered(group) => {
                    let registration = socket.registrations.get(group, socket.get_ref())?;
                    *retained = Some(std::sync::Arc::clone(&registration));
                    (group, registration, None)
                }
                Blocked::Registered(group, registration, observed) => {
                    (group, registration, Some(observed))
                }
            };
            let direction = registration.direction(interest);
            #[cfg(any(target_os = "linux", target_os = "android"))]
            let mut retries = 0;
            loop {
                if let Some(observed) = observed {
                    // Read closure (`Direction`'s EOF bit, 2) is reported once, as an edge, and stays set. A packet receive whose reads are shut down returns `WouldBlock` on Linux and Android, and would then park for good, so it is retried twice before its first wait and once after each wait: its `ShutdownProbe` finds the shutdown at one `WouldBlock` and reports it closed at the next. Retries spent before the shutdown, on a bit set earlier, such as by the epoll compatibility backend, which sets it with every event, must not leave the wake that the shutdown brings without one. Any other operation parks after those retries. Other systems report the shutdown in the receive itself.
                    #[cfg(any(target_os = "linux", target_os = "android"))]
                    if interest == Interest::Readable && observed & 2 != 0 && retries < 2 {
                        retries += 1;
                    } else {
                        direction.clear(observed);
                        direction.wait(group).await?;
                        retries = 1;
                    }
                    #[cfg(not(any(target_os = "linux", target_os = "android")))]
                    {
                        direction.clear(observed);
                        direction.wait(group).await?;
                    }
                }
                let tick = direction.snapshot();
                let result = operation(socket.get_ref());
                if !matches!(&result, Err(error) if error.kind() == io::ErrorKind::WouldBlock) {
                    return result;
                }
                observed = Some(tick);
            }
        }
        #[cfg(not(unix))]
        {
            let (Blocked::Fallback(_), ()) = (blocked, retained);
            socket.io_blocked(interest, operation).await
        }
    }

    pub(crate) async fn cancellable<T>(
        &self,
        cancellation: &Cancellation,
        operation: impl std::future::Future<Output = io::Result<T>> + Send,
    ) -> OperationResult<T> {
        use std::{
            future::{Future, poll_fn},
            pin::pin,
            task::Poll,
        };
        cancellation.check()?;
        self.check_open()?;
        #[cfg(unix)]
        if cancellation.is_never() && self.readiness.is_some() {
            // Worker direction waits already wake and report driver closure.
            // Neither cancellation listener can contribute on this path.
            return operation.await.map_err(Into::into);
        }
        let mut operation = pin!(operation);
        #[cfg(unix)]
        if cancellation.is_watched() && self.readiness.is_some() {
            // A watched signal's waits share its registration, so poll it
            // directly rather than through a cancellation future of their own.
            return poll_fn(|context| {
                if let Poll::Ready(result) = operation.as_mut().poll(context) {
                    return Poll::Ready(result.map_err(Into::into));
                }
                cancellation
                    .poll_watched(context)
                    .unwrap_or(Poll::Pending)
                    .map(|()| Err(Cancelled.into()))
            })
            .await;
        }
        let mut cancelled = pin!(cancellation.cancelled());
        let mut closed = pin!(self.closed.cancelled());
        poll_fn(|context| {
            match operation.as_mut().poll(context) {
                Poll::Ready(result) => return Poll::Ready(result.map_err(Into::into)),
                Poll::Pending => (),
            }
            if cancelled.as_mut().poll(context).is_ready() {
                return Poll::Ready(Err(Cancelled.into()));
            }
            // Worker-owned readiness wakes every direction when the group
            // closes, and its wait checks this same closure signal. Register a
            // separate shutdown listener only for independently driven I/O.
            #[cfg(unix)]
            if self.readiness.is_some() {
                return Poll::Pending;
            }
            if closed.as_mut().poll(context).is_ready() {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "scheduler is closed",
                )
                .into()));
            }
            Poll::Pending
        })
        .await
    }
}

impl SocketOperation for ReadinessSelector {
    type Socket = NativeSocket;
}

impl SocketOpen for ReadinessSelector {
    async fn socket_open(
        &self,
        domain: SocketDomain,
        kind: SocketType,
        protocol: Option<SocketProtocol>,
        cancellation: &Cancellation,
    ) -> OperationResult<NativeSocket> {
        cancellation.check()?;
        self.check_open()?;
        NativeSocket::new(socket_io::open(domain, kind, protocol)?).map_err(OperationError::Io)
    }
}

impl SocketBind for ReadinessSelector {
    async fn socket_bind(
        &self,
        socket: &NativeSocket,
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

impl SocketListen for ReadinessSelector {
    async fn socket_listen(
        &self,
        socket: &NativeSocket,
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

impl SocketLocalAddress for ReadinessSelector {
    fn socket_local_address(&self, socket: &NativeSocket) -> io::Result<SocketAddress> {
        self.check_open()?;
        socket.local_addr()
    }
}

impl SocketPeerAddress for ReadinessSelector {
    fn socket_peer_address(&self, socket: &NativeSocket) -> io::Result<SocketAddress> {
        self.check_open()?;
        socket.peer_addr()
    }
}

impl SocketConnect for ReadinessSelector {
    async fn socket_connect(
        &self,
        socket: &NativeSocket,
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

impl SocketAccept for ReadinessSelector {
    async fn socket_accept(
        &self,
        socket: &NativeSocket,
        cancellation: &Cancellation,
    ) -> OperationResult<(NativeSocket, SocketAddress)> {
        self.socket_operation(socket, (), cancellation, Interest::Readable, |socket, _| {
            socket.accept().and_then(|(socket, address)| {
                NativeSocket::new(socket).map(|socket| (socket, socket_io::address(address)))
            })
        })
        .await
        .0
    }
}

// Bound stream readers and writers perform owned scalar I/O on their cached
// registrations. These generic operations remain for driver tests.
#[cfg(test)]
impl ReadinessSelector {
    pub(crate) async fn socket_read<B: IoBufMut>(
        &self,
        socket: &NativeSocket,
        buffer: B,
        cancellation: &Cancellation,
    ) -> BufferResult<B> {
        self.socket_operation(
            socket,
            buffer,
            cancellation,
            Interest::Readable,
            |socket, buffer| socket_io::recv(socket, buffer.as_mut()),
        )
        .await
    }
}

// Only the epoll driver tests issue generic owned writes.
#[cfg(all(test, any(target_os = "linux", target_os = "android")))]
impl ReadinessSelector {
    pub(crate) async fn socket_write<B: IoBuf>(
        &self,
        socket: &NativeSocket,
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

// Bound stream readers receive pooled chunks on their cached registrations.
// This generic receive remains for driver tests.
#[cfg(test)]
impl ReadinessSelector {
    pub(crate) async fn socket_recv_poll(
        &self,
        socket: &NativeSocket,
        buffer: &mut [u8],
        flags: SocketReceiveFlags,
        cancellation: &Cancellation,
    ) -> OperationResult<usize> {
        self.socket_operation(
            socket,
            buffer,
            cancellation,
            Interest::Readable,
            |socket, buffer| socket_io::recv_poll(socket, buffer, flags),
        )
        .await
        .0
    }
}

impl ReadinessSelector {
    /// Receive one datagram, completing as closed once the socket's reads are shut down; `probe` is [`ShutdownProbe::woken`](socket_io::ShutdownProbe::woken) for a caller that has already waited.
    pub(crate) async fn socket_recvmsg_poll(
        &self,
        socket: &NativeSocket,
        buffer: &mut [std::io::IoSliceMut<'_>],
        flags: SocketReceiveFlags,
        mut probe: socket_io::ShutdownProbe,
        cancellation: &Cancellation,
    ) -> OperationResult<SocketReceiveResult> {
        self.socket_operation(
            socket,
            buffer,
            cancellation,
            Interest::Readable,
            move |socket, buffer| {
                let result =
                    socket_io::recvmsg_poll(socket, buffer, flags, socket_io::Receive::Packet);
                probe.check(socket, result)
            },
        )
        .await
        .0
    }
}

impl ReadinessSelector {
    pub(crate) async fn socket_sendmsg_poll(
        &self,
        socket: &NativeSocket,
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

impl ReadinessSelector {
    pub(crate) async fn socket_wait(
        &self,
        socket: &NativeSocket,
        interest: Interest,
        cancellation: &Cancellation,
    ) -> OperationResult<()> {
        #[cfg(unix)]
        let attempt = move |socket: &Socket, _: &mut ()| socket_io::wait(socket, interest);
        #[cfg(windows)]
        let attempt = move |_: &Socket, _: &mut ()| socket.wait_attempt(interest);
        self.socket_operation(socket, (), cancellation, interest, attempt)
        .await
        .0
    }
}

impl ReadinessSelector {
    pub(crate) async fn socket_sendmsg<B: IoBufSequence>(
        &self,
        socket: &NativeSocket,
        message: SocketMessage<B>,
        flags: SocketSendFlags,
        cancellation: &Cancellation,
    ) -> (OperationResult<usize>, SocketMessage<B>) {
        let mut vectors = IoVectors::new();
        self.socket_operation(
            socket,
            message,
            cancellation,
            Interest::Writable,
            move |socket, message| {
                vectors.send(
                    socket,
                    &message.buffers,
                    message.address,
                    flags,
                    socket_io::Transfer::Packet,
                )
            },
        )
        .await
    }
}

impl ReadinessSelector {
    pub(crate) async fn socket_recvmsg<B: IoBufSequenceMut>(
        &self,
        socket: &NativeSocket,
        buffers: B,
        flags: SocketReceiveFlags,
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
                let result = vectors.recv(socket, buffers, flags, socket_io::Receive::Packet);
                probe.check(socket, result)
            },
        )
        .await
    }
}

impl SocketClose for ReadinessSelector {
    async fn socket_close(&self, socket: NativeSocket) -> io::Result<()> {
        self.check_open()?;
        let close = socket.into_close();
        let completion = self
            .cleanup
            .submit(close)
            .await
            .map_err(|error| io::Error::from(admission_error(error)))?;
        wait_close(completion).await
    }

    async fn socket_close_submit(&self, socket: NativeSocket) -> io::Result<()> {
        self.check_open()?;
        let close = socket.into_close();
        self.cleanup
            .submit(close)
            .await
            .map(drop)
            .map_err(|error| io::Error::from(admission_error(error)))
    }
}

impl SocketShutdown for ReadinessSelector {
    async fn socket_shutdown(&self, socket: &NativeSocket, how: Shutdown) -> io::Result<()> {
        self.check_open()?;
        let socket = socket.retain();
        let completion = self
            .cleanup
            .submit(move || socket.shutdown(how))
            .await
            .map_err(|error| io::Error::from(admission_error(error)))?;
        wait_close(completion).await
    }

    async fn socket_shutdown_submit(&self, socket: &NativeSocket, how: Shutdown) -> io::Result<()> {
        self.check_open()?;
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

impl ReadinessSelector {
    pub(crate) fn socket_type(&self, socket: &NativeSocket) -> io::Result<SocketType> {
        self.check_open()?;
        crate::socket_io::recvmsg_socket_type(socket.get_ref())
    }
}
