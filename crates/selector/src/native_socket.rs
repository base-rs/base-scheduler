// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::Interest;
use base_scheduler::{SocketReceiveFlags, SocketReceiveResult, SocketSendFlags};
use std::{
    io,
    net::SocketAddr,
    sync::{Arc, Mutex, OnceLock},
};

/// A native socket shared with backends, which registers with the portable reactor only when a fallback wait first needs it.
#[derive(Debug)]
pub struct RegisteredSocket {
    // Declared first, so the reactor deregisters before the socket closes.
    fallback: OnceLock<async_io::Async<Descriptor>>,
    registering: Mutex<()>,
    #[cfg(windows)]
    read_shutdown: crate::read_shutdown::ReadShutdown,
    socket: socket2::Socket,
}
impl RegisteredSocket {
    /// Own a socket, switching it to nonblocking mode.
    pub fn new(socket: socket2::Socket) -> io::Result<Self> {
        socket.set_nonblocking(true).map(|()| Self {
            fallback: OnceLock::new(),
            registering: Mutex::new(()),
            #[cfg(windows)]
            read_shutdown: Default::default(),
            socket,
        })
    }
    /// The underlying nonblocking socket.
    pub fn get_ref(&self) -> &socket2::Socket {
        &self.socket
    }
    fn fallback(&self) -> io::Result<&async_io::Async<Descriptor>> {
        // Serialize registration: the reactor rejects a second addition of the same descriptor.
        // Only fallback waits get here, so the lock stays off readiness-driven paths.
        let _registering = self.registering.lock().unwrap();
        if let Some(fallback) = self.fallback.get() {
            return Ok(fallback);
        }
        let registered = async_io::Async::new_nonblocking(Descriptor::new(&self.socket));
        #[cfg(test)]
        let registered = tests::registration_result(registered);
        registered.map(|registered| self.fallback.get_or_init(|| registered))
    }
    fn into_inner(self) -> io::Result<socket2::Socket> {
        let Self {
            fallback, socket, ..
        } = self;
        // Report reactor deregistration failure before the descriptor closes.
        match fallback.into_inner() {
            Some(fallback) => fallback.into_inner().map(|_| socket),
            None => Ok(socket),
        }
    }
}

#[cfg(unix)]
impl std::os::fd::AsFd for RegisteredSocket {
    fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        self.socket.as_fd()
    }
}
#[cfg(unix)]
impl std::os::fd::AsRawFd for RegisteredSocket {
    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        self.socket.as_raw_fd()
    }
}
#[cfg(windows)]
impl std::os::windows::io::AsSocket for RegisteredSocket {
    fn as_socket(&self) -> std::os::windows::io::BorrowedSocket<'_> {
        self.socket.as_socket()
    }
}
#[cfg(windows)]
impl std::os::windows::io::AsRawSocket for RegisteredSocket {
    fn as_raw_socket(&self) -> std::os::windows::io::RawSocket {
        self.socket.as_raw_socket()
    }
}

// A borrowed view of the socket for the portable reactor, which never closes it.
#[derive(Debug)]
struct Descriptor(
    #[cfg(unix)] std::os::fd::RawFd,
    #[cfg(windows)] std::os::windows::io::RawSocket,
);
impl Descriptor {
    fn new(socket: &socket2::Socket) -> Self {
        #[cfg(unix)]
        return Self(std::os::fd::AsRawFd::as_raw_fd(socket));
        #[cfg(windows)]
        return Self(std::os::windows::io::AsRawSocket::as_raw_socket(socket));
    }
}
#[cfg(unix)]
impl std::os::fd::AsFd for Descriptor {
    fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        // SAFETY: RegisteredSocket drops this view before closing its socket.
        unsafe { std::os::fd::BorrowedFd::borrow_raw(self.0) }
    }
}
#[cfg(windows)]
impl std::os::windows::io::AsSocket for Descriptor {
    fn as_socket(&self) -> std::os::windows::io::BorrowedSocket<'_> {
        // SAFETY: RegisteredSocket drops this view before closing its socket.
        unsafe { std::os::windows::io::BorrowedSocket::borrow_raw(self.0) }
    }
}

// Wait for the portable reactor to report readiness. Unix reactors observe interest registered from any thread.
#[cfg(unix)]
async fn reported(ready: impl std::future::Future<Output = io::Result<()>>) -> io::Result<()> {
    ready.await
}

// How far ahead the timer which carries a reactor notification is set. Its expiry only polls the wait again, which renews it, so it need never fire.
#[cfg(windows)]
const NOTIFICATION_TIMER: std::time::Duration = std::time::Duration::from_secs(3600);

// Wait for the portable reactor to report readiness, notifying it after each poll that leaves the wait registered.
//
// polling's IOCP backend can leave interest registered from a thread other than async-io's reactor thread queued while the reactor thread blocks without a timeout (smol-rs/polling#271), so a ready socket is never reported. Inserting an async-io timer notifies the reactor, which then submits the queued poll before waiting again. async-io registers interest again when a wait is polled after an event from the reactor turn it registered during, so every pending poll notifies, not only the first. The wait still completes only when the reactor reports readiness, so unrelated wakes do not retry the operation. The Tokio adapter works around the same race; remove both once a polling release includes the fix (smol-rs/polling#272).
#[cfg(windows)]
async fn reported(ready: impl std::future::Future<Output = io::Result<()>>) -> io::Result<()> {
    use std::{
        future::Future,
        pin::{Pin, pin},
    };
    let mut ready = pin!(ready);
    let mut notification = None;
    std::future::poll_fn(|context| {
        let result = ready.as_mut().poll(context);
        if result.is_pending() {
            // Replacing the timer removes the previous one; inserting this one notifies the reactor after the registration above.
            let timer = notification.insert(async_io::Timer::after(NOTIFICATION_TIMER));
            let _ = Pin::new(timer).poll(context);
        }
        result
    })
    .await
}

/// An owned nonblocking socket with lazily retained readiness registrations.
///
/// Usable by any native scheduler instance. Readiness operations retain their buffers in the waiting future without leaving payload pointers in the reactor. Completion backends retain the socket and buffers independently until their operations retire. Finish outstanding operations before exclusive close. Imported TCP resources must remain nonblocking through external aliases. Borrow its native descriptor through `AsFd` and `AsRawFd`, or `AsSocket` and `AsRawSocket` on Windows, for options the interface does not provide; it must stay open and nonblocking.
#[derive(Debug)]
pub struct NativeSocket {
    // Drop registrations before the final native owner. They hold only a weak native reference.
    #[cfg(unix)]
    pub(crate) registrations: Arc<crate::readiness_driver::SocketRegistrations>,
    pub(crate) inner: Arc<RegisteredSocket>,
}

// Borrowing the descriptor cannot close it or outlive this owner. The backend relies on the socket staying open and nonblocking, which external aliases must preserve.
#[cfg(unix)]
impl std::os::fd::AsFd for NativeSocket {
    fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        std::os::fd::AsFd::as_fd(self.get_ref())
    }
}
#[cfg(unix)]
impl std::os::fd::AsRawFd for NativeSocket {
    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        std::os::fd::AsRawFd::as_raw_fd(self.get_ref())
    }
}
#[cfg(windows)]
impl std::os::windows::io::AsSocket for NativeSocket {
    fn as_socket(&self) -> std::os::windows::io::BorrowedSocket<'_> {
        std::os::windows::io::AsSocket::as_socket(self.get_ref())
    }
}
#[cfg(windows)]
impl std::os::windows::io::AsRawSocket for NativeSocket {
    fn as_raw_socket(&self) -> std::os::windows::io::RawSocket {
        std::os::windows::io::AsRawSocket::as_raw_socket(self.get_ref())
    }
}
impl NativeSocket {
    /// Retain the registered native socket for another I/O backend.
    ///
    /// # Safety
    /// Keep this owner alive until all submitted operations using its handle have retired, including after cancellation or abandonment. Do not close or replace the raw handle, remove its readiness registrations, including a lazily added portable reactor registration, or change its nonblocking mode. Release the retained owner before reporting completion to callers that may immediately close the socket.
    pub unsafe fn retain_native(&self) -> Arc<RegisteredSocket> {
        Arc::clone(&self.inner)
    }

    pub(crate) fn new(socket: socket2::Socket) -> io::Result<Self> {
        RegisteredSocket::new(socket).map(|inner| {
            let inner = Arc::new(inner);
            Self {
                #[cfg(unix)]
                registrations: Arc::new(crate::readiness_driver::SocketRegistrations::new(&inner)),
                inner,
            }
        })
    }
    pub(crate) fn retain(&self) -> Self {
        Self {
            #[cfg(unix)]
            registrations: Arc::clone(&self.registrations),
            inner: Arc::clone(&self.inner),
        }
    }
    pub(crate) fn into_close(self) -> impl FnOnce() -> io::Result<()> + Send + 'static {
        #[cfg(unix)]
        drop(self.registrations);
        let inner = Arc::try_unwrap(self.inner)
            .expect("cannot close a socket with outstanding operations; await them first");
        move || inner.into_inner().and_then(crate::socket_io::close)
    }
    pub(crate) fn get_ref(&self) -> &socket2::Socket {
        self.inner.get_ref()
    }
    /// Shut down reads, writes, or both. On Windows a read shutdown also wakes the reads waiting on this socket, which Windows itself does not.
    pub(crate) fn shutdown(&self, how: std::net::Shutdown) -> io::Result<()> {
        let result = self.get_ref().shutdown(how);
        #[cfg(windows)]
        if result.is_ok() && how != std::net::Shutdown::Write {
            self.inner.read_shutdown.shut();
        }
        result
    }
    /// Test once, without waiting, whether the socket is ready for `interest`. After the scheduler has shut the socket's reads down, a test for readability succeeds, as `poll` reports on Unix, where `WSAPoll` reports nothing, so a wait for readability then completes and the receive that follows fails or ends the stream, rather than the wait parking again.
    #[cfg(windows)]
    pub(crate) fn wait_attempt(&self, interest: Interest) -> io::Result<()> {
        let result = crate::socket_io::wait(self.get_ref(), interest);
        if interest == Interest::Readable
            && matches!(&result, Err(error) if error.kind() == io::ErrorKind::WouldBlock)
            && self.inner.read_shutdown.is_shut()
        {
            return Ok(());
        }
        result
    }
    pub(crate) async fn io<Output, Operation>(
        &self,
        interest: Interest,
        mut operation: Operation,
    ) -> io::Result<Output>
    where
        Operation: FnMut(&socket2::Socket) -> io::Result<Output> + Send,
    {
        // The attempt can complete at once: charged, and given back if it would block.
        let progress = std::future::poll_fn(base_scheduler::budget::poll_proceed).await;
        // Preserve immediate progress/errors.
        let result = operation(self.get_ref());
        if !matches!(&result, Err(error) if error.kind() == io::ErrorKind::WouldBlock) {
            progress.made_progress();
            return result;
        }
        drop(progress);
        self.io_blocked(interest, operation).await
    }
    /// Continue an operation whose attempt would block, as [`io`](Self::io) does after its first attempt.
    pub(crate) async fn io_blocked<Output, Operation>(
        &self,
        interest: Interest,
        mut operation: Operation,
    ) -> io::Result<Output>
    where
        Operation: FnMut(&socket2::Socket) -> io::Result<Output> + Send,
    {
        #[cfg(windows)]
        let mut shutdown_seen = false;
        loop {
            // A pending descriptor must observe actual readiness before
            // retrying: an unrelated wake of the containing task says nothing
            // about this socket.
            let fallback = self.inner.fallback()?;
            let ready = match interest {
                #[cfg(unix)]
                Interest::Readable => reported(fallback.readable()).await,
                // Windows reports a read shutdown to no read already waiting; the scheduler's own shutdown wakes it.
                #[cfg(windows)]
                Interest::Readable => {
                    let ready = std::pin::pin!(reported(fallback.readable()));
                    self.inner
                        .read_shutdown
                        .or_ready(ready, &mut shutdown_seen)
                        .await
                }
                Interest::Writable => reported(fallback.writable()).await,
            };
            #[cfg(test)]
            let ready = tests::readiness_result(ready);
            ready?;
            let result = operation(self.get_ref());
            if !matches!(&result, Err(error) if error.kind() == io::ErrorKind::WouldBlock) {
                return result;
            }
        }
    }
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.get_ref().local_addr().map(crate::socket_io::address)
    }
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.get_ref().peer_addr().map(crate::socket_io::address)
    }

    /// Attempt a synchronous nonblocking receive. No buffer access survives this call; `WouldBlock` requires a separate readiness wait.
    #[inline]
    pub fn try_recv(&self, buffer: &mut [u8], flags: SocketReceiveFlags) -> io::Result<usize> {
        crate::socket_io::recv_poll(self.get_ref(), buffer, flags)
    }

    /// Attempt a synchronous nonblocking send. No buffer access survives this call; `WouldBlock` requires a separate readiness wait.
    #[inline]
    pub fn try_send(&self, buffer: &[u8], flags: SocketSendFlags) -> io::Result<usize> {
        crate::socket_io::send_poll(self.get_ref(), buffer, flags)
    }

    /// Attempt a synchronous nonblocking message receive using the borrowed I/O vectors directly. No payload, vector, or metadata pointer survives this call.
    ///
    /// Every vector is passed, as for a packet, even on a stream socket: more than the system's vector limit (`IOV_MAX`, 1024 on Linux and macOS) fails with `EMSGSIZE` rather than receiving into a prefix. A stream reader caps its scatter instead.
    ///
    /// It reports a read shutdown as a packet receive does where the system does so in the receive itself, so on a stream socket `closed` can be set too on Windows, after a read shutdown, where a stream reader's receive instead ends the stream. On Linux and Android a datagram socket's read shutdown that leaves nothing to receive returns `WouldBlock`, since only a reader's wait tells it apart, while a stream socket's returns zero bytes, the end of the stream.
    #[inline]
    pub fn try_recvmsg(
        &self,
        buffers: &mut [io::IoSliceMut<'_>],
        flags: SocketReceiveFlags,
    ) -> io::Result<SocketReceiveResult> {
        crate::socket_io::recvmsg_poll(
            self.get_ref(),
            buffers,
            flags,
            crate::socket_io::Receive::Packet,
        )
    }

    /// Attempt a synchronous nonblocking message send using the borrowed I/O vectors directly. No payload, vector, or address pointer survives this call.
    ///
    /// Every vector is passed, as for a packet, even on a stream socket: more than the system's vector limit (`IOV_MAX`, 1024 on Linux and macOS) fails with `EMSGSIZE` rather than sending a prefix. A stream writer caps its gather instead.
    #[inline]
    pub fn try_sendmsg(
        &self,
        buffers: &[io::IoSlice<'_>],
        address: Option<SocketAddr>,
        flags: SocketSendFlags,
    ) -> io::Result<usize> {
        crate::socket_io::sendmsg_poll(self.get_ref(), buffers, address, flags)
    }
}

#[cfg(test)]
mod tests;
