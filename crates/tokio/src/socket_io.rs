// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Synchronous, nonblocking IP syscalls. No native pointer escapes a call.

use crate::Interest;
use base_scheduler::vectors;
use base_scheduler::{
    IoBufSequence, IoBufSequenceMut, SocketDomain, SocketProtocol, SocketReceiveFlags,
    SocketReceiveResult, SocketSendFlags, SocketType,
};
use socket2::{Domain, Protocol, SockAddr, SockAddrStorage, Socket, Type, socklen_t};
#[cfg(windows)]
use std::ptr;
use std::{
    io::{self, IoSlice, IoSliceMut},
    net::SocketAddr,
    ops::Range,
};

#[cfg(unix)]
use std::os::fd::{AsRawFd, IntoRawFd};
#[cfg(windows)]
use std::os::windows::io::{AsRawSocket, IntoRawSocket};
#[cfg(windows)]
use windows_sys::Win32::Networking::WinSock::*;

// A one-shot local shim tests a failed SO_TYPE query without invalidating an owned socket.
#[cfg(test)]
thread_local! {
    pub(crate) static SOCKET_TYPE_ERROR: std::cell::Cell<Option<io::ErrorKind>> = const { std::cell::Cell::new(None) };
}

pub(crate) fn socket_type(socket: &Socket) -> io::Result<Type> {
    #[cfg(test)]
    if let Some(error) = SOCKET_TYPE_ERROR.with(|slot| slot.take()) {
        return Err(error.into());
    }
    socket.r#type()
}

pub(crate) fn recvmsg_socket_type(socket: &Socket) -> io::Result<SocketType> {
    let kind = socket_type(socket)?;
    Ok(if kind == Type::STREAM {
        SocketType::Stream
    } else {
        SocketType::Other(kind.into())
    })
}

pub(crate) fn open(
    domain: SocketDomain,
    kind: SocketType,
    protocol: Option<SocketProtocol>,
) -> io::Result<Socket> {
    let domain = match domain {
        SocketDomain::Ipv4 => Domain::IPV4,
        SocketDomain::Ipv6 => Domain::IPV6,
    };
    let kind = match kind {
        SocketType::Stream => Type::STREAM,
        SocketType::Datagram => Type::DGRAM,
        SocketType::Raw => Type::RAW,
        SocketType::Other(value) => Type::from(value),
    };
    let protocol = protocol.map(|protocol| match protocol {
        SocketProtocol::Tcp => Protocol::TCP,
        SocketProtocol::Udp => Protocol::UDP,
        SocketProtocol::Other(value) => Protocol::from(value),
    });
    Socket::new(domain, kind, protocol)
}

pub(crate) fn address(address: SockAddr) -> SocketAddr {
    address.as_socket().expect("tokio only creates IP sockets")
}

pub(crate) fn close(socket: Socket) -> io::Result<()> {
    #[cfg(unix)]
    // SAFETY: Exclusive ownership was established before cleanup admission. Transfer the descriptor to exactly one close attempt, including on EINTR.
    let result = unsafe { libc::close(socket.into_raw_fd()) };
    #[cfg(windows)]
    // SAFETY: This backend exposes no linger option or native aliases. The nonblocking socket is exclusively owned and transferred to exactly one closesocket call.
    let result = unsafe { closesocket(socket.into_raw_socket() as _) };
    result_count(result as isize).map(drop)
}

pub(crate) fn recv(socket: &Socket, bytes: &mut [u8]) -> io::Result<usize> {
    // SAFETY: The exclusive initialized byte range lives through this synchronous call. Socket::recv only writes initialized bytes and never extends the range.
    let bytes = unsafe { std::slice::from_raw_parts_mut(bytes.as_mut_ptr().cast(), bytes.len()) };
    socket.recv(bytes)
}

pub(crate) fn send(socket: &Socket, bytes: &[u8]) -> io::Result<usize> {
    socket.send_with_flags(bytes, send_flags(SocketSendFlags::default()))
}

pub(crate) fn connect_pending(error: &io::Error) -> bool {
    #[cfg(unix)]
    let pending = error.raw_os_error() == Some(libc::EINPROGRESS);
    #[cfg(windows)]
    let pending = error.raw_os_error() == Some(WSAEWOULDBLOCK);
    pending || error.kind() == io::ErrorKind::WouldBlock
}

pub(crate) fn connect(socket: &Socket, address: SocketAddr, started: &mut bool) -> io::Result<()> {
    if !*started {
        *started = true;
        match socket.connect(&address.into()) {
            Err(error) if connect_pending(&error) => (),
            result => return result,
        }
    }
    wait(socket, Interest::Writable)?;
    connected(socket.take_error(), || socket.peer_addr())
}

fn connected(
    error: io::Result<Option<io::Error>>,
    peer: impl FnOnce() -> io::Result<SockAddr>,
) -> io::Result<()> {
    if let Some(error) = error? {
        return Err(error);
    }
    // Readiness can be spurious; a successful SO_ERROR check alone does not establish connection.
    match peer() {
        Err(error) if error.kind() == io::ErrorKind::NotConnected => {
            Err(io::ErrorKind::WouldBlock.into())
        }
        result => result.map(drop),
    }
}

pub(crate) fn wait(socket: &Socket, interest: Interest) -> io::Result<()> {
    // A per-thread, one-shot test shim makes connect readiness failures deterministic without depending on network timing.
    #[cfg(test)]
    if let Some(error) = tests::WAIT_ERROR.with(|slot| slot.take()) {
        return Err(error.into());
    }
    #[cfg(unix)]
    let (result, events) = {
        let mut descriptor = libc::pollfd {
            fd: socket.as_raw_fd(),
            events: match interest {
                Interest::Readable => libc::POLLIN,
                Interest::Writable => libc::POLLOUT,
            },
            revents: 0,
        };
        // SAFETY: One initialized pollfd, retained through a zero-timeout poll; no pointer is retained.
        let result = unsafe { libc::poll(&mut descriptor, 1, 0) };
        (result, descriptor.revents)
    };
    #[cfg(windows)]
    let (result, events) = {
        let mut descriptor = WSAPOLLFD {
            fd: socket.as_raw_socket() as _,
            events: match interest {
                Interest::Readable => POLLRDNORM,
                Interest::Writable => POLLWRNORM,
            },
            revents: 0,
        };
        // SAFETY: One initialized poll entry lives through this synchronous zero-timeout call.
        let result = unsafe { WSAPoll(&mut descriptor, 1, 0) };
        (result, descriptor.revents)
    };
    wait_result(result, events)
}

fn wait_result(result: i32, events: i16) -> io::Result<()> {
    result_count(result as isize)?;
    if events == 0 {
        Err(io::ErrorKind::WouldBlock.into())
    } else {
        Ok(())
    }
}

#[cfg(unix)]
type NativeVector = libc::iovec;
#[cfg(windows)]
type NativeVector = WSABUF;

/// Whether a send is of a stream, which may transfer a prefix and so passes only the window [`vectors`](base_scheduler::vectors) selects, or of a packet, which cannot be split and passes every vector.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Transfer {
    Stream,
    Packet,
}

/// The ranges of an owned sequence one transfer passes: a stream's window, or every range of a packet.
fn window<B: IoBufSequence + ?Sized>(buffers: &B, stream: bool) -> Range<usize> {
    if stream {
        vectors::sequence_window(buffers)
    } else {
        0..buffers.buffer_count()
    }
}

/// Scratch capacity is reused between attempts; raw pointers are rebuilt before every syscall and never used after it returns. Prepared packages bypass scratch entirely.
pub(crate) struct IoVectors {
    scratch: Vec<NativeVector>,
    empty: NativeVector,
}

// SAFETY: Scratch contains no independently usable pointers. Its pointers are only dereferenced synchronously while the operation exclusively retains the sequence from which they were rebuilt.
unsafe impl Send for IoVectors {}

impl IoVectors {
    pub(crate) fn new() -> Self {
        Self {
            scratch: Vec::new(),
            empty: native_vector(&[]),
        }
    }

    fn empty(&self) -> (*const NativeVector, usize) {
        (&self.empty, 1)
    }

    fn sending<B: IoBufSequence>(
        &mut self,
        buffers: &B,
        transfer: Transfer,
    ) -> io::Result<(*const NativeVector, usize)> {
        let window = window(buffers, transfer == Transfer::Stream);
        validate_lengths(
            window.len(),
            window.clone().map(|index| buffers.buffer(index).len()),
        )?;
        if window.is_empty() {
            return Ok(self.empty());
        }
        if let Some(vectors) = buffers.io_slices() {
            let vectors = &vectors[window];
            // IoSlice is ABI-compatible with iovec/WSABUF. The retained sequence keeps this array and its bytes alive through the synchronous call.
            return Ok((vectors.as_ptr().cast(), vectors.len()));
        }
        self.scratch.clear();
        self.scratch
            .extend(window.map(|index| native_vector(buffers.buffer(index))));
        Ok((self.scratch.as_ptr(), self.scratch.len()))
    }

    fn receiving<B: IoBufSequenceMut>(
        &mut self,
        buffers: &mut B,
        receive: Receive,
    ) -> io::Result<(*const NativeVector, usize)> {
        let window = window(&*buffers, receive == Receive::Stream);
        validate_lengths(
            window.len(),
            window.clone().map(|index| buffers.buffer(index).len()),
        )?;
        if window.is_empty() {
            return Ok(self.empty());
        }
        if let Some(vectors) = buffers.io_slices_mut() {
            let vectors = &vectors[window];
            // IoSliceMut supplies native layout. The syscall only reads the vector array and writes the exclusively borrowed payload; it never changes vector entries.
            return Ok((vectors.as_ptr().cast(), vectors.len()));
        }
        self.scratch.clear();
        for index in window {
            let bytes = buffers.buffer_mut(index);
            #[cfg(unix)]
            self.scratch.push(libc::iovec {
                iov_base: bytes.as_mut_ptr().cast(),
                iov_len: bytes.len(),
            });
            #[cfg(windows)]
            self.scratch.push(WSABUF {
                buf: bytes.as_mut_ptr(),
                len: bytes.len() as u32,
            });
        }
        Ok((self.scratch.as_ptr(), self.scratch.len()))
    }

    pub(crate) fn send<B: IoBufSequence>(
        &mut self,
        socket: &Socket,
        buffers: &B,
        address: Option<SocketAddr>,
        flags: SocketSendFlags,
        transfer: Transfer,
    ) -> io::Result<usize> {
        let (vectors, count) = self.sending(buffers, transfer)?;
        // SAFETY: The sequence retains the vector array and all payload ranges until this synchronous call returns.
        unsafe { send_vectors(socket, vectors, count, address, send_flags(flags)) }
    }

    pub(crate) fn recv<B: IoBufSequenceMut>(
        &mut self,
        socket: &Socket,
        buffers: &mut B,
        flags: SocketReceiveFlags,
        receive: Receive,
    ) -> io::Result<SocketReceiveResult> {
        let (vectors, count) = self.receiving(buffers, receive)?;
        // SAFETY: The sequence retains the vector array and all payload ranges until this synchronous call returns.
        unsafe { recv_vectors(socket, vectors, count, recv_flags(flags), receive) }
    }
}

// SAFETY: The caller must retain the I/O-vector array and every payload range through this synchronous call; receive ranges must be exclusive. No pointers are retained after return.
unsafe fn send_vectors(
    socket: &Socket,
    vectors: *const NativeVector,
    count: usize,
    address: Option<SocketAddr>,
    flags: i32,
) -> io::Result<usize> {
    let address = address.map(SockAddr::from);
    #[cfg(unix)]
    {
        // SAFETY: Zero initializes valid msghdr metadata. Payload and vectors remain alive and immobile until the syscall returns; no control or zero-copy flags extend access.
        let mut header: libc::msghdr = unsafe { std::mem::zeroed() };
        header.msg_iov = vectors.cast_mut();
        header.msg_iovlen = count as _;
        if let Some(address) = &address {
            header.msg_name = address.as_ptr().cast_mut().cast();
            header.msg_namelen = address.len();
        }
        // SAFETY: Header, address, vector array, and all initialized byte ranges are retained for this synchronous nonblocking send.
        result_count(unsafe { libc::sendmsg(socket.as_raw_fd(), &header, flags) })
    }
    #[cfg(windows)]
    {
        let mut bytes = 0;
        let (address, length) = address.as_ref().map_or((ptr::null(), 0), |address| {
            (address.as_ptr().cast(), address.len())
        });
        // SAFETY: All pointers are valid through this non-overlapped call. Winsock reads vector entries without modifying them; null overlapped/completion arguments prohibit deferred buffer access.
        result_count(unsafe {
            WSASendTo(
                socket.as_raw_socket() as _,
                vectors,
                count as u32,
                &mut bytes,
                flags as u32,
                address,
                length,
                ptr::null_mut(),
                None,
            )
        } as isize)?;
        Ok(bytes as usize)
    }
}

/// Whether a receive is of a packet socket, which passes control storage and reports its ECN marking, or of a stream, which reports none.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Receive {
    Stream,
    Packet,
}

// SAFETY: The caller must retain the I/O-vector array and every payload range through this synchronous call; receive ranges must be exclusive. No pointers are retained after return.
unsafe fn recv_vectors(
    socket: &Socket,
    vectors: *const NativeVector,
    count: usize,
    flags: i32,
    receive: Receive,
) -> io::Result<SocketReceiveResult> {
    // `SockAddr::try_init`, written out: an instance of that generic is placed in a codegen unit of socket2's module, which may not be this function's, and then can't be inlined here.
    let mut storage = SockAddrStorage::zeroed();
    let mut capacity = storage.size_of();
    let receive_into = |address: *mut SockAddrStorage, length: *mut socklen_t| -> io::Result<_> {
        // SAFETY: As `try_init` would, the caller passes zeroed address storage and its length initialized to capacity. The syscall fills only this storage and the control storage, writes initialized payload within supplied ranges, and retains no pointers after return.
        unsafe {
            #[cfg(unix)]
            {
                let mut header: libc::msghdr = std::mem::zeroed();
                header.msg_iov = vectors.cast_mut();
                header.msg_iovlen = count as _;
                header.msg_name = address.cast();
                header.msg_namelen = *length;
                // Every packet receive passes room for one ECN marking and one segment size; with reporting and coalescing disabled the system attaches nothing.
                #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
                let mut control = crate::ecn::Control::default();
                #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
                if receive == Receive::Packet {
                    header.msg_control = control.0.as_mut_ptr().cast();
                    header.msg_controllen = crate::ecn::CONTROL_SPACE as _;
                }
                let bytes = result_count(libc::recvmsg(socket.as_raw_fd(), &mut header, flags))?;
                *length = header.msg_namelen;
                let control_truncated = header.msg_flags & libc::MSG_CTRUNC != 0;
                #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
                let (ecn, segment_size) = {
                    let control = &control.0
                        [..(header.msg_controllen as usize).min(crate::ecn::CONTROL_SPACE)];
                    (
                        crate::ecn::parse(control, control_truncated),
                        crate::ecn::segment_size(control),
                    )
                };
                #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
                let (ecn, segment_size) = (None, None);
                // Linux and Android report a read shutdown as `WouldBlock`, which `ShutdownProbe` resolves; Apple systems and FreeBSD return an empty receive from no sender, as an empty datagram from an unnamed sender also is, which only a socket that names every sender rules out. Other systems keep their own behaviour.
                #[cfg(any(target_vendor = "apple", target_os = "freebsd"))]
                let closed = receive == Receive::Packet
                    && bytes == 0
                    && header.msg_namelen == 0
                    && reads_shut_down(socket)
                    && names_every_sender(socket);
                #[cfg(not(any(target_vendor = "apple", target_os = "freebsd")))]
                let (closed, _) = (false, receive);
                Ok((
                    bytes,
                    header.msg_flags & libc::MSG_TRUNC != 0,
                    control_truncated,
                    ecn,
                    segment_size,
                    closed,
                ))
            }
            #[cfg(windows)]
            {
                let mut bytes = 0;
                let mut flags = flags as u32;
                let result = WSARecvFrom(
                    socket.as_raw_socket() as _,
                    vectors,
                    count as u32,
                    &mut bytes,
                    &mut flags,
                    address.cast(),
                    length,
                    ptr::null_mut(),
                    None,
                );
                match result_count(result as isize) {
                    Ok(_) => Ok((bytes as usize, false, false, None, None, false)),
                    Err(error) if error.raw_os_error() == Some(WSAEMSGSIZE) => {
                        Ok((bytes as usize, true, false, None, None, false))
                    }
                    // Windows refuses every receive after a read shutdown, even of data it has queued: a packet read completes as closed and a stream read ends the stream, as the standard library's `recv` does.
                    Err(error) if error.raw_os_error() == Some(WSAESHUTDOWN) => {
                        Ok((0, false, false, None, None, receive == Receive::Packet))
                    }
                    Err(error) => Err(error),
                }
            }
        }
    };
    let (bytes, truncated, control_truncated, ecn, segment_size, closed) =
        receive_into(&mut storage, &mut capacity)?;
    // SAFETY: The receive wrote at most `capacity` bytes of its socket's own address family into the storage.
    let address = unsafe { SockAddr::new(storage, capacity) };
    Ok(SocketReceiveResult {
        bytes,
        address: address.as_socket(),
        truncated,
        control_truncated,
        ecn,
        segment_size,
        closed,
    })
}

/// What a packet receive returns in place of a `WouldBlock` that found the socket's reads shut down.
#[cfg(any(target_os = "linux", target_os = "android"))]
pub(crate) trait Closed {
    fn closed() -> Self;
}

#[cfg(any(target_os = "linux", target_os = "android"))]
impl Closed for SocketReceiveResult {
    fn closed() -> Self {
        SocketReceiveResult {
            closed: true,
            ..SocketReceiveResult::default()
        }
    }
}

/// A batch receive's count of messages.
#[cfg(any(target_os = "linux", target_os = "android"))]
impl Closed for usize {
    fn closed() -> Self {
        0
    }
}

/// Whether the socket's reads are shut down, from a zero-timeout `poll`: Linux, Android and FreeBSD report `POLLRDHUP`, and Apple systems, whose `poll` derives its events from kqueue, `POLLHUP` for a read filter's `EV_EOF`. A failed `poll` reports reads open, so the receive waits as it otherwise would.
#[cfg(any(
    target_os = "linux",
    target_os = "android",
    target_os = "freebsd",
    target_vendor = "apple"
))]
pub(crate) fn reads_shut_down(socket: &Socket) -> bool {
    #[cfg(not(target_vendor = "apple"))]
    const HANGUP: libc::c_short = libc::POLLRDHUP;
    #[cfg(target_vendor = "apple")]
    const HANGUP: libc::c_short = libc::POLLHUP;
    let mut descriptor = libc::pollfd {
        fd: socket.as_raw_fd(),
        events: libc::POLLIN | HANGUP,
        revents: 0,
    };
    // SAFETY: One initialized pollfd, retained through a zero-timeout poll; no pointer is retained.
    let result = unsafe { libc::poll(&mut descriptor, 1, 0) };
    result > 0 && descriptor.revents & HANGUP != 0
}

/// Whether every datagram the socket receives names its sender, so that an empty receive from no sender can only be the end of input: true of IPv4 and IPv6 datagram and raw sockets, whose protocols all report the source address. Others, such as an imported Unix domain socket, can deliver an empty datagram from an unnamed sender.
#[cfg(any(target_vendor = "apple", target_os = "freebsd"))]
fn names_every_sender(socket: &Socket) -> bool {
    matches!(
        socket.r#type().map(libc::c_int::from),
        Ok(libc::SOCK_DGRAM | libc::SOCK_RAW)
    ) && matches!(
        socket
            .local_addr()
            .map(|address| i32::from(address.family())),
        Ok(libc::AF_INET | libc::AF_INET6)
    )
}

/// Completes a packet receive as closed once the socket's reads are shut down. On Linux and Android such a receive returns `WouldBlock` with nothing queued while readiness keeps reporting the socket readable, so its wait would wake at once, every time. An operation's first `WouldBlock` is taken at its word; a later one means a wake found no datagram, and only then does [`reads_shut_down`] ask the system. Other systems report the shutdown in the receive itself.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ShutdownProbe {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    woken: bool,
    /// It found the reads shut down, which no later event undoes, so a `WouldBlock` since then has nothing left that was queued at the shutdown.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    shut: bool,
}

impl ShutdownProbe {
    /// A probe for an operation that has already waited, so that its next `WouldBlock` asks.
    pub(crate) fn woken() -> Self {
        Self {
            #[cfg(any(target_os = "linux", target_os = "android"))]
            woken: true,
            #[cfg(any(target_os = "linux", target_os = "android"))]
            shut: false,
        }
    }

    /// Pass `result` on, or `T::closed()` in place of a `WouldBlock` once the socket's reads are found shut down. A datagram can arrive between a `WouldBlock` and the `poll` that follows it, before a concurrent shutdown that the `poll` sees, and Linux still delivers it, so the `WouldBlock` that finds the shutdown stands, and the operation's next attempt, which the scheduler makes at once while read closure stays reported, decides: a datagram, or a `WouldBlock` that leaves nothing queued at the shutdown. A probe of a receive that succeeds costs no more than the test of its result.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[inline]
    pub(crate) fn check<T: Closed>(
        &mut self,
        socket: &Socket,
        result: io::Result<T>,
    ) -> io::Result<T> {
        if let Err(error) = result {
            return match self.failed(socket, error) {
                Ok(()) => Ok(T::closed()),
                Err(error) => Err(error),
            };
        }
        result
    }

    /// Pass `result` on: other systems report a read shutdown in the receive itself.
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    #[inline]
    pub(crate) fn check<T>(&mut self, socket: &Socket, result: io::Result<T>) -> io::Result<T> {
        let _ = socket;
        result
    }

    /// `Ok` for a `WouldBlock` once the socket's reads are found shut down, else the error, remembering a shutdown that this `WouldBlock` finds. Out of line, so that a receive which succeeds pays for no more than the test of its result.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[cold]
    #[inline(never)]
    fn failed(&mut self, socket: &Socket, error: io::Error) -> io::Result<()> {
        if error.kind() == io::ErrorKind::WouldBlock {
            if self.shut {
                return Ok(());
            }
            self.shut = std::mem::replace(&mut self.woken, true) && reads_shut_down(socket);
        }
        Err(error)
    }
}

#[cfg(unix)]
const POLL_FLAGS: i32 = libc::MSG_DONTWAIT;
#[cfg(windows)]
const POLL_FLAGS: i32 = 0;

// Windows mode changes persist; aliases must not concurrently reset them. Unix instead supplies MSG_DONTWAIT directly to each syscall.
#[cfg(windows)]
pub(crate) fn poll_nonblocking(socket: &Socket) -> io::Result<()> {
    #[cfg(not(test))]
    {
        socket.set_nonblocking(true)
    }
    #[cfg(test)]
    {
        tests::NONBLOCKING_ERROR.with(|slot| match slot.take() {
            Some(error) => Err(io::Error::from(error)),
            None => socket.set_nonblocking(true),
        })
    }
}

pub(crate) fn recv_poll(
    socket: &Socket,
    bytes: &mut [u8],
    flags: SocketReceiveFlags,
) -> io::Result<usize> {
    #[cfg(windows)]
    poll_nonblocking(socket)?;
    let flags = POLL_FLAGS | recv_flags(flags);
    // SAFETY: This initialized, exclusive byte range remains alive until the synchronous receive returns.
    let bytes = unsafe { std::slice::from_raw_parts_mut(bytes.as_mut_ptr().cast(), bytes.len()) };
    socket.recv_with_flags(bytes, flags)
}

pub(crate) fn send_poll(
    socket: &Socket,
    bytes: &[u8],
    flags: SocketSendFlags,
) -> io::Result<usize> {
    #[cfg(windows)]
    poll_nonblocking(socket)?;
    socket.send_with_flags(bytes, POLL_FLAGS | send_flags(flags))
}

pub(crate) fn sendmsg_poll(
    socket: &Socket,
    buffers: &[IoSlice<'_>],
    address: Option<SocketAddr>,
    flags: SocketSendFlags,
) -> io::Result<usize> {
    send_message(socket, buffers, address, flags, true)
}

/// As [`sendmsg_poll`], for a caller that has made the socket nonblocking for a run of calls: a batch writer does so once per call rather than once per datagram.
#[cfg(not(any(target_os = "linux", target_os = "android")))]
pub(crate) fn sendmsg_polled(
    socket: &Socket,
    buffers: &[IoSlice<'_>],
    address: Option<SocketAddr>,
    flags: SocketSendFlags,
) -> io::Result<usize> {
    send_message(socket, buffers, address, flags, false)
}

fn send_message(
    socket: &Socket,
    buffers: &[IoSlice<'_>],
    address: Option<SocketAddr>,
    flags: SocketSendFlags,
    ensure_nonblocking: bool,
) -> io::Result<usize> {
    #[cfg(not(windows))]
    let _ = ensure_nonblocking;
    validate_lengths(buffers.len(), buffers.iter().map(|buffer| buffer.len()))?;
    let empty = native_vector(&[]);
    let (vectors, count) = if buffers.is_empty() {
        (&empty as *const NativeVector, 1)
    } else {
        (buffers.as_ptr().cast(), buffers.len())
    };
    #[cfg(windows)]
    if ensure_nonblocking {
        poll_nonblocking(socket)?;
    }
    let flags = POLL_FLAGS | send_flags(flags);
    // SAFETY: IoSlice has the native iovec/WSABUF layout. The borrowed array and its initialized payload remain live throughout this synchronous call, including the empty-vector fallback.
    unsafe { send_vectors(socket, vectors, count, address, flags) }
}

pub(crate) fn recvmsg_poll(
    socket: &Socket,
    buffers: &mut [IoSliceMut<'_>],
    flags: SocketReceiveFlags,
    receive: Receive,
) -> io::Result<SocketReceiveResult> {
    receive_message(socket, buffers, flags, receive, true)
}

/// As [`recvmsg_poll`], for a caller that has made the socket nonblocking for a run of calls, as [`sendmsg_polled`] is.
#[cfg(not(any(target_os = "linux", target_os = "android")))]
pub(crate) fn recvmsg_polled(
    socket: &Socket,
    buffers: &mut [IoSliceMut<'_>],
    flags: SocketReceiveFlags,
    receive: Receive,
) -> io::Result<SocketReceiveResult> {
    receive_message(socket, buffers, flags, receive, false)
}

fn receive_message(
    socket: &Socket,
    buffers: &mut [IoSliceMut<'_>],
    flags: SocketReceiveFlags,
    receive: Receive,
    ensure_nonblocking: bool,
) -> io::Result<SocketReceiveResult> {
    #[cfg(not(windows))]
    let _ = ensure_nonblocking;
    // A stream receive may be short, so it passes only its window of the caller's ranges.
    let buffers = match receive {
        Receive::Stream => vectors::stream_slices_mut(buffers),
        Receive::Packet => buffers,
    };
    validate_lengths(buffers.len(), buffers.iter().map(|buffer| buffer.len()))?;
    let empty = native_vector(&[]);
    let (vectors, count) = if buffers.is_empty() {
        (&empty as *const NativeVector, 1)
    } else {
        (buffers.as_ptr().cast(), buffers.len())
    };
    #[cfg(windows)]
    if ensure_nonblocking {
        poll_nonblocking(socket)?;
    }
    let flags = POLL_FLAGS | recv_flags(flags);
    // SAFETY: IoSliceMut has the native layout. The array and exclusive payload ranges remain live throughout this synchronous call; vector entries are read only.
    unsafe { recv_vectors(socket, vectors, count, flags, receive) }
}

fn native_vector(bytes: &[u8]) -> NativeVector {
    #[cfg(unix)]
    return libc::iovec {
        iov_base: bytes.as_ptr().cast_mut().cast(),
        iov_len: bytes.len(),
    };
    #[cfg(windows)]
    WSABUF {
        buf: bytes.as_ptr().cast_mut(),
        len: bytes.len() as u32,
    }
}

fn validate_lengths(count: usize, mut lengths: impl Iterator<Item = usize>) -> io::Result<()> {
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
    #[cfg(unix)]
    let (base, dont_route) = (libc::MSG_NOSIGNAL, libc::MSG_DONTROUTE);
    #[cfg(windows)]
    let (base, dont_route) = (0, MSG_DONTROUTE);
    base | if flags.dont_route { dont_route } else { 0 }
}

fn recv_flags(flags: SocketReceiveFlags) -> i32 {
    #[cfg(unix)]
    let peek = libc::MSG_PEEK;
    #[cfg(windows)]
    let peek = MSG_PEEK;
    if flags.peek { peek } else { 0 }
}

fn result_count(result: isize) -> io::Result<usize> {
    if result >= 0 {
        return Ok(result as usize);
    }
    #[cfg(unix)]
    let error = io::Error::last_os_error();
    #[cfg(windows)]
    // SAFETY: Reads the calling thread's most recent Winsock error.
    let error = io::Error::from_raw_os_error(unsafe { WSAGetLastError() });
    Err(error)
}

#[cfg(test)]
mod tests;
/// Fails the next nonblocking setup on this thread, for tests of the callers that make it.
#[cfg(all(test, windows))]
pub(crate) use tests::NONBLOCKING_ERROR;
