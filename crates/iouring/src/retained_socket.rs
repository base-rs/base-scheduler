// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::MonitorStorage;
use base_scheduler::vectors;
use base_scheduler::{SocketReceiveFlags, SocketReceiveResult, SocketSendFlags};
use base_scheduler_selector::{NativeSocket, ecn};
use socket2::SockAddr;
use std::{
    io::{self, IoSlice, IoSliceMut},
    net::SocketAddr,
    os::fd::AsRawFd,
    sync::Arc,
};

type RegisteredSocket = Arc<base_scheduler_selector::RegisteredSocket>;

// Factories and queued requests can retain either a native endpoint or an already-retained registration.
pub(crate) trait SocketSource: Send + Sync {
    /// The source an operation's attempts use: the socket itself, or the registration that a handle's monitor holds, so that the attempts of a handle's operations are the same code as those on its retained socket.
    type Attempts: SocketSource;
    fn attempts(&self) -> &Self::Attempts;
    fn retain_socket(&self) -> RegisteredSocket;
    /// The socket monitor of the handle an operation runs on, whose persistent poll its waits use once one-shot polls would keep reporting readiness (see `readiness::persists`); `None` for a bare socket.
    #[inline]
    fn monitor(&self) -> Option<&MonitorStorage> {
        None
    }
}

/// A source that holds its registration: a retained socket, or a handle's monitor that holds one.
pub(crate) trait RegisteredSource: SocketSource {
    fn registered(&self) -> &RegisteredSocket;
}
impl SocketSource for NativeSocket {
    type Attempts = Self;
    #[inline]
    fn attempts(&self) -> &Self {
        self
    }
    fn retain_socket(&self) -> RegisteredSocket {
        // SAFETY: Backend state retains the owner through registration and operation retirement, without changing its descriptor or nonblocking mode.
        unsafe { self.retain_native() }
    }
}
impl SocketSource for RegisteredSocket {
    type Attempts = Self;
    #[inline]
    fn attempts(&self) -> &Self {
        self
    }
    fn retain_socket(&self) -> RegisteredSocket {
        Arc::clone(self)
    }
}
impl RegisteredSource for RegisteredSocket {
    #[inline]
    fn registered(&self) -> &RegisteredSocket {
        self
    }
}
impl SocketSource for MonitorStorage {
    type Attempts = RegisteredSocket;
    #[inline]
    fn attempts(&self) -> &RegisteredSocket {
        self.socket()
    }
    fn retain_socket(&self) -> RegisteredSocket {
        Arc::clone(self.socket())
    }
    #[inline]
    fn monitor(&self) -> Option<&MonitorStorage> {
        Some(self)
    }
}
impl RegisteredSource for MonitorStorage {
    #[inline]
    fn registered(&self) -> &RegisteredSocket {
        self.socket()
    }
}
#[inline]
pub(crate) fn recv(
    socket: &RegisteredSocket,
    bytes: &mut [u8],
    flags: SocketReceiveFlags,
) -> io::Result<usize> {
    // SAFETY: The mutable initialized range remains valid through this synchronous call. MSG_DONTWAIT never extends payload access beyond return.
    result_count(unsafe {
        libc::recv(
            socket.as_raw_fd(),
            bytes.as_mut_ptr().cast(),
            bytes.len(),
            libc::MSG_DONTWAIT | recv_flags(flags),
        )
    })
}
#[inline]
pub(crate) fn send(
    socket: &RegisteredSocket,
    bytes: &[u8],
    flags: SocketSendFlags,
) -> io::Result<usize> {
    // SAFETY: The readable range remains valid through this synchronous call. MSG_DONTWAIT never retains the payload beyond return.
    result_count(unsafe {
        libc::send(
            socket.as_raw_fd(),
            bytes.as_ptr().cast(),
            bytes.len(),
            libc::MSG_DONTWAIT | send_flags(flags),
        )
    })
}
/// Whether a receive is of a packet socket, which passes control storage and reports its ECN marking, or of a stream, which reports none.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Receive {
    Stream,
    Packet,
}

/// Whether a send is of a stream, which may transfer a prefix and so passes only the window [`vectors`](base_scheduler::vectors) selects, or of a packet, which cannot be split and passes every vector.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Transfer {
    Stream,
    Packet,
}

#[inline]
pub(crate) fn recvmsg(
    socket: &RegisteredSocket,
    buffers: &mut [IoSliceMut<'_>],
    flags: SocketReceiveFlags,
    receive: Receive,
) -> io::Result<SocketReceiveResult> {
    // A stream receive may be short, so it passes only its window of the caller's ranges. Unlike `sendmsg`, which passes whatever it is given and so expects a stream writer to slice its gather first, this applies the window itself.
    let buffers = match receive {
        Receive::Stream => vectors::stream_slices_mut(buffers),
        Receive::Packet => buffers,
    };
    validate(buffers.len(), buffers.iter().map(|buffer| buffer.len()))?;
    let empty = libc::iovec {
        iov_base: std::ptr::null_mut(),
        iov_len: 0,
    };
    let (vectors, count) = if buffers.is_empty() {
        (&empty as *const libc::iovec, 1)
    } else {
        (buffers.as_ptr().cast(), buffers.len())
    };
    let mut control = ecn::Control::default();
    let mut control_length = 0;
    // SAFETY: IoSliceMut is ABI-compatible with iovec; header, control and exclusive payload pointers remain live through recvmsg and are not retained afterward.
    let ((bytes, truncated, control_truncated), address) = unsafe {
        SockAddr::try_init(|address, length| {
            let mut header: libc::msghdr = std::mem::zeroed();
            header.msg_iov = vectors.cast_mut();
            header.msg_iovlen = count;
            header.msg_name = address.cast();
            header.msg_namelen = *length;
            // Every packet receive passes room for one ECN marking; with reporting disabled the system attaches nothing.
            if receive == Receive::Packet {
                header.msg_control = control.0.as_mut_ptr().cast();
                header.msg_controllen = ecn::CONTROL_SPACE;
            }
            let bytes = result_count(libc::recvmsg(
                socket.as_raw_fd(),
                &mut header,
                libc::MSG_DONTWAIT | recv_flags(flags),
            ))?;
            *length = header.msg_namelen;
            control_length = header.msg_controllen.min(ecn::CONTROL_SPACE);
            Ok((
                bytes,
                header.msg_flags & libc::MSG_TRUNC != 0,
                header.msg_flags & libc::MSG_CTRUNC != 0,
            ))
        })
    }?;
    Ok(SocketReceiveResult {
        bytes,
        address: address.as_socket(),
        truncated,
        control_truncated,
        ecn: ecn::parse(&control.0[..control_length], control_truncated),
        segment_size: ecn::segment_size(&control.0[..control_length]),
        closed: false,
    })
}
/// Send every given vector. A stream writer passes only its window ([`vectors::stream_slices`]), while `recvmsg` applies the window itself for a stream receive.
#[inline]
pub(crate) fn sendmsg(
    socket: &RegisteredSocket,
    buffers: &[IoSlice<'_>],
    address: Option<SocketAddr>,
    flags: SocketSendFlags,
) -> io::Result<usize> {
    validate(buffers.len(), buffers.iter().map(|buffer| buffer.len()))?;
    let empty = libc::iovec {
        iov_base: std::ptr::null_mut(),
        iov_len: 0,
    };
    let (vectors, count) = if buffers.is_empty() {
        (&empty as *const libc::iovec, 1)
    } else {
        (buffers.as_ptr().cast(), buffers.len())
    };
    let address = address.map(SockAddr::from);
    // SAFETY: IoSlice is ABI-compatible with iovec. Header, address and readable payloads remain live for this synchronous sendmsg only.
    let mut header: libc::msghdr = unsafe { std::mem::zeroed() };
    header.msg_iov = vectors.cast_mut();
    header.msg_iovlen = count;
    if let Some(address) = &address {
        header.msg_name = address.as_ptr().cast_mut().cast();
        header.msg_namelen = address.len();
    }
    // SAFETY: All header pointers refer to the live values above; nonblocking send does not retain them after return.
    result_count(unsafe {
        libc::sendmsg(
            socket.as_raw_fd(),
            &header,
            libc::MSG_DONTWAIT | send_flags(flags),
        )
    })
}
fn validate(count: usize, mut lengths: impl Iterator<Item = usize>) -> io::Result<()> {
    if count > i32::MAX as usize
        || lengths
            .try_fold(0usize, usize::checked_add)
            .is_none_or(|length| length > i32::MAX as usize)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "message exceeds native length limits",
        ));
    }
    Ok(())
}
fn send_flags(flags: SocketSendFlags) -> i32 {
    libc::MSG_NOSIGNAL
        | if flags.dont_route {
            libc::MSG_DONTROUTE
        } else {
            0
        }
}
fn recv_flags(flags: SocketReceiveFlags) -> i32 {
    if flags.peek { libc::MSG_PEEK } else { 0 }
}
/// The result of a packet receive that found the socket's reads shut down.
pub(crate) fn closed() -> SocketReceiveResult {
    SocketReceiveResult {
        closed: true,
        ..SocketReceiveResult::default()
    }
}

/// Whether the socket's reads are shut down, from a zero-timeout `poll` reporting `POLLRDHUP`. A failed `poll` reports reads open, so the receive waits as it otherwise would.
pub(crate) fn reads_shut_down(socket: &impl AsRawFd) -> bool {
    let mut descriptor = libc::pollfd {
        fd: socket.as_raw_fd(),
        events: libc::POLLIN | libc::POLLRDHUP,
        revents: 0,
    };
    // SAFETY: One initialized pollfd, retained through a zero-timeout poll; no pointer is retained.
    let result = unsafe { libc::poll(&mut descriptor, 1, 0) };
    result > 0 && descriptor.revents & libc::POLLRDHUP != 0
}

/// Whether every datagram the socket receives names its sender, so that an empty receive from no sender can only be the end of input: true of IPv4 and IPv6 datagram and raw sockets, whose protocols (UDP, UDP-Lite, ping, L2TP and raw IP) all report the source address. Others, such as an imported Unix domain socket or DCCP, can deliver an empty datagram from an unnamed sender.
pub(crate) fn names_every_sender(socket: &impl AsRawFd) -> bool {
    let option = |name| {
        let mut value: libc::c_int = 0;
        let mut length = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        // SAFETY: One initialized integer and its length, retained through the call; no pointer is retained.
        let result = unsafe {
            libc::getsockopt(
                socket.as_raw_fd(),
                libc::SOL_SOCKET,
                name,
                (&raw mut value).cast(),
                &mut length,
            )
        };
        (result == 0).then_some(value)
    };
    matches!(
        option(libc::SO_TYPE),
        Some(libc::SOCK_DGRAM | libc::SOCK_RAW)
    ) && matches!(
        option(libc::SO_DOMAIN),
        Some(libc::AF_INET | libc::AF_INET6)
    )
}

/// Completes a packet receive as closed once the socket's reads are shut down: such a receive returns `WouldBlock` with nothing queued while readiness keeps reporting the socket readable. An operation's first `WouldBlock` is taken at its word; a later one means a wake found no datagram, and only then does [`reads_shut_down`] ask the system.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ShutdownProbe {
    woken: bool,
    /// It found the reads shut down, which no later event undoes, so a `WouldBlock` since then has nothing left that was queued at the shutdown.
    shut: bool,
}

impl ShutdownProbe {
    /// Whether this probe has found the reads shut down, so that its next `WouldBlock` completes the operation as closed.
    #[inline]
    pub(crate) fn found(&self) -> bool {
        self.shut
    }
    /// A probe for an operation that has already waited, so that its next `WouldBlock` asks.
    pub(crate) fn woken() -> Self {
        Self {
            woken: true,
            shut: false,
        }
    }

    /// Pass `result` on, or `closed()` in place of a `WouldBlock` once the socket's reads are found shut down. A datagram can arrive between a `WouldBlock` and the `poll` that follows it, before a concurrent shutdown that the `poll` sees, and Linux still delivers it, so the `WouldBlock` that finds the shutdown stands, and the operation's next attempt, which the scheduler makes at once while read closure stays reported, decides: a datagram, or a `WouldBlock` that leaves nothing queued at the shutdown. A probe of a receive that succeeds costs no more than the test of its result.
    #[inline]
    pub(crate) fn check<T>(
        &mut self,
        socket: &impl AsRawFd,
        result: io::Result<T>,
        closed: impl FnOnce() -> T,
    ) -> io::Result<T> {
        match result {
            Ok(value) => Ok(value),
            Err(error) => match self.failed(socket.as_raw_fd(), error) {
                Ok(()) => Ok(closed()),
                Err(error) => Err(error),
            },
        }
    }

    /// `Ok` for a `WouldBlock` once the socket's reads are found shut down, else the error, remembering a shutdown that this `WouldBlock` finds. Out of line, so that a receive which succeeds pays for no more than the test of its result.
    #[cold]
    #[inline(never)]
    fn failed(&mut self, socket: std::os::fd::RawFd, error: io::Error) -> io::Result<()> {
        if error.kind() == io::ErrorKind::WouldBlock {
            if self.shut {
                return Ok(());
            }
            self.shut = std::mem::replace(&mut self.woken, true) && reads_shut_down(&socket);
        }
        Err(error)
    }
}

#[inline]
fn result_count(result: isize) -> io::Result<usize> {
    if result >= 0 {
        Ok(result as usize)
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(all(test, target_pointer_width = "64"))]
mod tests;
