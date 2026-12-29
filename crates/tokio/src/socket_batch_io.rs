// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Batched packet system calls, synchronous and nonblocking: `sendmmsg` with `UDP_SEGMENT`, and `recvmmsg`, on Linux and Android; one datagram per call elsewhere. Each handle's message storage is allocated when it is made, and no native pointer is used after a call returns. The readiness selector keeps the same implementation; backends do not depend on each other.

use base_scheduler::{PacketBatch, PacketBatchLimits, ReceivedPacketBatch};
use socket2::Socket;
use std::{io, net::SocketAddr};

#[cfg(any(target_os = "linux", target_os = "android"))]
use std::{
    mem::size_of,
    net::{SocketAddrV4, SocketAddrV6},
    os::fd::AsRawFd,
};
#[cfg(not(any(target_os = "linux", target_os = "android")))]
use {
    base_scheduler::{SocketReceiveFlags, SocketSendFlags},
    std::io::{IoSlice, IoSliceMut},
};

/// The most messages one call takes: Linux's `UIO_MAXIOV`, which caps `sendmmsg` and `recvmmsg`, on every platform.
pub(crate) const CAPACITY_LIMIT: usize = 1024;

/// The most payload one segmented message carries: the largest UDP payload over IPv4, which also bounds a dual-stack socket's IPv4-mapped sends.
pub(crate) const MESSAGE_BYTES: usize = 65_507;

/// The most segments one message carries: `UDP_MAX_SEGMENTS` of every Linux kernel with `UDP_SEGMENT`; later kernels accept more.
#[cfg(any(target_os = "linux", target_os = "android"))]
const SEGMENTS: usize = 64;

/// A handle's capacity: nonzero, and at most [`CAPACITY_LIMIT`].
pub(crate) fn capacity(capacity: usize) -> io::Result<usize> {
    if capacity == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "a batch capacity must be nonzero",
        ));
    }
    Ok(capacity.min(CAPACITY_LIMIT))
}

/// Reject a zero segment size before anything is sent.
pub(crate) fn validate(batches: &[PacketBatch<'_>]) -> io::Result<()> {
    if batches.iter().any(|batch| batch.segment_size == 0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "a batch's segment size must be nonzero",
        ));
    }
    Ok(())
}

/// One system message: one datagram, or several of `segment_size` bytes for the system to segment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Message<'a> {
    payload: &'a [u8],
    datagrams: usize,
    segment_size: Option<u16>,
    address: Option<SocketAddr>,
}

/// Visit the batches' messages in order, each within `limits`, while `visit` returns true. The segment sizes are nonzero. Inlined into each caller, so that the messages are never built as values.
#[inline(always)]
fn split<'a>(
    batches: &[PacketBatch<'a>],
    limits: PacketBatchLimits,
    mut visit: impl FnMut(Message<'a>) -> bool,
) {
    for batch in batches {
        let segment_size = batch.segment_size;
        // A single datagram, the common case, needs no division.
        let stride = if batch.payload.len() <= segment_size || limits.segments == 1 {
            segment_size
        } else {
            // At most `limits.bytes`, so it does not overflow.
            limits.segments.min(limits.bytes / segment_size).max(1) * segment_size
        };
        let mut rest = batch.payload;
        loop {
            let (payload, tail) = rest.split_at(rest.len().min(stride));
            let datagrams = if payload.len() > segment_size {
                payload.len().div_ceil(segment_size)
            } else {
                1
            };
            let message = Message {
                payload,
                datagrams,
                // Several datagrams fit in `limits.bytes`, so the size fits in 16 bits.
                segment_size: (datagrams > 1).then_some(segment_size as u16),
                address: batch.address,
            };
            if !visit(message) {
                return;
            }
            if tail.is_empty() {
                break;
            }
            rest = tail;
        }
    }
}

// A one-shot local shim for the next `sendmmsg` or `recvmmsg` of this thread: fail it with an error number, or pass the kernel at most this many messages.
#[cfg(all(test, any(target_os = "linux", target_os = "android")))]
#[derive(Clone, Copy, Debug)]
pub(crate) enum Fault {
    Error(i32),
    Limit(usize),
}

#[cfg(all(test, any(target_os = "linux", target_os = "android")))]
thread_local! {
    pub(crate) static FAULT: std::cell::Cell<Option<Fault>> = const { std::cell::Cell::new(None) };
}

// A local shim for the loops of other platforms: let this many receives of this thread pass, then fail the next with this error.
#[cfg(all(test, not(any(target_os = "linux", target_os = "android"))))]
thread_local! {
    pub(crate) static RECEIVE_FAULT: std::cell::Cell<Option<(usize, io::ErrorKind)>> = const { std::cell::Cell::new(None) };
}

/// Whether the next receive of another platform's loop may go to the system, under the test shim.
#[cfg(not(any(target_os = "linux", target_os = "android")))]
fn admit_receive() -> io::Result<()> {
    #[cfg(test)]
    if let Some((remaining, kind)) = RECEIVE_FAULT.take() {
        if remaining == 0 {
            return Err(kind.into());
        }
        RECEIVE_FAULT.set(Some((remaining - 1, kind)));
    }
    Ok(())
}

/// The number of messages to pass the system, or the error to return instead, under the test shim.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn admit(count: usize) -> io::Result<usize> {
    #[cfg(test)]
    {
        match FAULT.with(|fault| fault.take()) {
            Some(Fault::Error(error)) => return Err(io::Error::from_raw_os_error(error)),
            Some(Fault::Limit(limit)) => return Ok(count.min(limit)),
            None => {}
        }
    }
    Ok(count)
}

/// `CMSG_SPACE(sizeof(uint16_t))`, the room for one `UDP_SEGMENT` message.
#[cfg(any(target_os = "linux", target_os = "android"))]
// SAFETY: `CMSG_SPACE` only computes an aligned length.
const SEGMENT_SPACE: usize =
    unsafe { libc::CMSG_SPACE(std::mem::size_of::<u16>() as u32) } as usize;

/// The offset of a control message's data, `CMSG_LEN(0)`.
#[cfg(any(target_os = "linux", target_os = "android"))]
// SAFETY: `CMSG_LEN` only computes a length.
const SEGMENT_DATA: usize = unsafe { libc::CMSG_LEN(0) } as usize;

/// One message's `UDP_SEGMENT` control message. Its header is written once, and each send sets only the size.
#[cfg(any(target_os = "linux", target_os = "android"))]
#[derive(Clone, Copy)]
#[repr(C, align(8))]
struct SegmentControl([u8; SEGMENT_SPACE]);

#[cfg(any(target_os = "linux", target_os = "android"))]
impl SegmentControl {
    fn new() -> Self {
        let mut control = Self([0; SEGMENT_SPACE]);
        // SAFETY: An all-zero `cmsghdr` is valid; this also clears any platform padding fields.
        let mut header: libc::cmsghdr = unsafe { std::mem::zeroed() };
        // SAFETY: `CMSG_LEN` only computes a length.
        header.cmsg_len = unsafe { libc::CMSG_LEN(size_of::<u16>() as u32) } as _;
        header.cmsg_level = libc::SOL_UDP;
        header.cmsg_type = libc::UDP_SEGMENT;
        // SAFETY: The storage is aligned for and larger than a `cmsghdr`; the write is unaligned regardless.
        unsafe { std::ptr::write_unaligned(control.0.as_mut_ptr().cast(), header) };
        control
    }

    fn set(&mut self, segment_size: u16) {
        self.0[SEGMENT_DATA..SEGMENT_DATA + 2].copy_from_slice(&segment_size.to_ne_bytes());
    }
}

/// One message's address, in the form the system takes and returns for an IP socket.
#[cfg(any(target_os = "linux", target_os = "android"))]
#[derive(Clone, Copy)]
#[repr(C)]
union Address {
    v4: libc::sockaddr_in,
    v6: libc::sockaddr_in6,
}

#[cfg(any(target_os = "linux", target_os = "android"))]
impl Address {
    fn new() -> Self {
        // SAFETY: An all-zero address is a valid value of either form.
        unsafe { std::mem::zeroed() }
    }

    /// Store `address`, and return its length.
    fn set(&mut self, address: SocketAddr) -> libc::socklen_t {
        match address {
            SocketAddr::V4(address) => {
                self.v4 = libc::sockaddr_in {
                    sin_family: libc::AF_INET as _,
                    sin_port: address.port().to_be(),
                    sin_addr: libc::in_addr {
                        s_addr: u32::from_ne_bytes(address.ip().octets()),
                    },
                    sin_zero: [0; 8],
                };
                size_of::<libc::sockaddr_in>() as _
            }
            SocketAddr::V6(address) => {
                self.v6 = libc::sockaddr_in6 {
                    sin6_family: libc::AF_INET6 as _,
                    sin6_port: address.port().to_be(),
                    sin6_flowinfo: address.flowinfo(),
                    sin6_addr: libc::in6_addr {
                        s6_addr: address.ip().octets(),
                    },
                    sin6_scope_id: address.scope_id(),
                };
                size_of::<libc::sockaddr_in6>() as _
            }
        }
    }

    /// The address the system wrote, `length` bytes of it, if it is an IP address.
    fn get(&self, length: libc::socklen_t) -> Option<SocketAddr> {
        let length = length as usize;
        // SAFETY: Both forms begin with the family, and every bit pattern of either is valid.
        let (family, v4, v6) = unsafe { (i32::from(self.v4.sin_family), self.v4, self.v6) };
        if family == libc::AF_INET && length >= size_of::<libc::sockaddr_in>() {
            Some(SocketAddr::V4(SocketAddrV4::new(
                u32::from_be(v4.sin_addr.s_addr).into(),
                u16::from_be(v4.sin_port),
            )))
        } else if family == libc::AF_INET6 && length >= size_of::<libc::sockaddr_in6>() {
            Some(SocketAddr::V6(SocketAddrV6::new(
                v6.sin6_addr.s6_addr.into(),
                u16::from_be(v6.sin6_port),
                v6.sin6_flowinfo,
                v6.sin6_scope_id,
            )))
        } else {
            None
        }
    }
}

/// Whether a failure of a segmented first message means the route cannot segment: `EIO` always, and `EINVAL` until a segmented send has succeeded, after which it is the caller's error, such as a segment above the path's limit.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn segmentation_failed(error: &io::Error, segmented: bool) -> bool {
    match error.raw_os_error() {
        Some(libc::EIO) => true,
        Some(libc::EINVAL) => !segmented,
        _ => false,
    }
}

/// Whether the socket accepts `UDP_SEGMENT`, which getting it shows.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn segmentation(socket: &Socket) -> bool {
    let mut value: libc::c_int = 0;
    let mut length = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
    // SAFETY: The value and length outlive this synchronous call, which writes at most `length` bytes.
    let result = unsafe {
        libc::getsockopt(
            socket.as_raw_fd(),
            libc::SOL_UDP,
            libc::UDP_SEGMENT,
            (&mut value as *mut libc::c_int).cast(),
            &mut length,
        )
    };
    result == 0
}

/// The storage of one message a [`BatchSender`] sends, beside its header, which `sendmmsg` takes in an array of its own.
#[cfg(any(target_os = "linux", target_os = "android"))]
#[derive(Clone, Copy)]
struct SendSlot {
    vector: libc::iovec,
    address: Address,
    control: SegmentControl,
    /// The datagrams in the prepared messages up to and including this one.
    total: usize,
}

/// A batch writer's message storage and its segmentation state. Each header's vector, address and control pointers are set once, into this sender's own heap storage, which moves with it; a send writes only what varies.
pub(crate) struct BatchSender {
    limits: PacketBatchLimits,
    capacity: usize,
    /// The first prepared message that is segmented, or `usize::MAX`.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    first_segmented: usize,
    /// Whether a segmented send has succeeded, after which `EINVAL` no longer turns segmentation off.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    segmented: bool,
    #[cfg(any(target_os = "linux", target_os = "android"))]
    headers: Vec<libc::mmsghdr>,
    #[cfg(any(target_os = "linux", target_os = "android"))]
    slots: Vec<SendSlot>,
}

// SAFETY: The headers point only into this sender's own heap storage, and the vectors into payloads only during one synchronous call on the owning thread; between calls those are dead values that are overwritten before use.
unsafe impl Send for BatchSender {}

impl BatchSender {
    /// Storage for `capacity` messages, which [`capacity`] has checked, with segmentation if the socket accepts it.
    pub(crate) fn new(socket: &Socket, capacity: usize) -> Self {
        #[cfg(any(target_os = "linux", target_os = "android"))]
        {
            let segments = if segmentation(socket) { SEGMENTS } else { 1 };
            let mut sender = Self {
                limits: PacketBatchLimits::new(segments, MESSAGE_BYTES),
                capacity,
                first_segmented: usize::MAX,
                segmented: false,
                // SAFETY: All-zero headers are valid empty values.
                headers: vec![unsafe { std::mem::zeroed() }; capacity],
                slots: vec![
                    SendSlot {
                        vector: libc::iovec {
                            iov_base: std::ptr::null_mut(),
                            iov_len: 0,
                        },
                        address: Address::new(),
                        control: SegmentControl::new(),
                        total: 0,
                    };
                    capacity
                ],
            };
            let slots = sender.slots.as_mut_ptr();
            for (index, header) in sender.headers.iter_mut().enumerate() {
                // SAFETY: `index` is below the capacity, the length of both arrays; the field pointers are taken without references.
                unsafe {
                    let slot = slots.add(index);
                    header.msg_hdr.msg_iov = &raw mut (*slot).vector;
                    header.msg_hdr.msg_iovlen = 1;
                    header.msg_hdr.msg_name = (&raw mut (*slot).address).cast();
                    header.msg_hdr.msg_control = (&raw mut (*slot).control).cast();
                }
            }
            sender
        }
        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        {
            let _ = socket;
            Self {
                limits: PacketBatchLimits::new(1, MESSAGE_BYTES),
                capacity,
            }
        }
    }

    pub(crate) fn limits(&self) -> PacketBatchLimits {
        self.limits
    }

    /// Send a prefix of the batches, whose segment sizes are nonzero, and return its datagrams; an error only if nothing was sent.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    pub(crate) fn send(
        &mut self,
        socket: &Socket,
        batches: &[PacketBatch<'_>],
    ) -> io::Result<usize> {
        loop {
            let count = self.prepare(batches);
            let result = admit(count).and_then(|count| {
                // SAFETY: The first `count` headers point only into this sender's vectors, addresses and controls, and the vectors into the borrowed payloads, all of which outlive this synchronous call; the kernel reads them and writes only each header's `msg_len`.
                let sent = unsafe {
                    libc::sendmmsg(
                        socket.as_raw_fd(),
                        self.headers.as_mut_ptr(),
                        count as _,
                        (libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL) as _,
                    )
                };
                if sent < 0 {
                    Err(io::Error::last_os_error())
                } else {
                    Ok(sent as usize)
                }
            });
            match result {
                Ok(sent) => {
                    if sent > self.first_segmented {
                        self.segmented = true;
                    }
                    return Ok(sent.checked_sub(1).map_or(0, |last| self.slots[last].total));
                }
                // The first message failed; resend it and the rest one datagram per message.
                Err(error)
                    if self.first_segmented == 0 && segmentation_failed(&error, self.segmented) =>
                {
                    self.limits.segments = 1;
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Prepare the first messages, at most the capacity, and return their number.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    fn prepare(&mut self, batches: &[PacketBatch<'_>]) -> usize {
        let capacity = self.capacity;
        let headers = self.headers.as_mut_ptr();
        let slots = self.slots.as_mut_ptr();
        let (mut count, mut total, mut first_segmented) = (0, 0, usize::MAX);
        split(batches, self.limits, |message| {
            // SAFETY: `count` is below the capacity, the length of both arrays, whose values `new` made valid; the header's pointers, which it set, are left in place, and the slot is reached without a reference to its array.
            unsafe {
                let header = &mut (*headers.add(count)).msg_hdr;
                let slot = &mut *slots.add(count);
                slot.vector = libc::iovec {
                    iov_base: message.payload.as_ptr().cast_mut().cast(),
                    iov_len: message.payload.len(),
                };
                // Linux ignores a name of zero length, so the name pointer stays set.
                header.msg_namelen = match message.address {
                    Some(address) => slot.address.set(address),
                    None => 0,
                };
                header.msg_controllen = match message.segment_size {
                    Some(segment_size) => {
                        slot.control.set(segment_size);
                        first_segmented = first_segmented.min(count);
                        SEGMENT_SPACE as _
                    }
                    None => 0,
                };
                total += message.datagrams;
                slot.total = total;
            }
            count += 1;
            count < capacity
        });
        self.first_segmented = first_segmented;
        count
    }

    /// Send a prefix of the batches one datagram per system call, and return its datagrams; an error only if nothing was sent. A failure after the first datagram ends the call, and the next call, which starts with the failed datagram, sends it again, as Linux's `sendmmsg` leaves a later message's error to be met again.
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    pub(crate) fn send(
        &mut self,
        socket: &Socket,
        batches: &[PacketBatch<'_>],
    ) -> io::Result<usize> {
        // Windows mode changes persist, so the socket is made nonblocking once for the call's datagrams, as each single operation does for itself.
        #[cfg(windows)]
        crate::socket_io::poll_nonblocking(socket)?;
        let (capacity, mut sent, mut failure) = (self.capacity, 0, None);
        split(batches, self.limits, |message| {
            let result = crate::socket_io::sendmsg_polled(
                socket,
                &[IoSlice::new(message.payload)],
                message.address,
                SocketSendFlags::default(),
            );
            match result {
                Ok(_) => {
                    sent += 1;
                    sent < capacity
                }
                Err(error) => {
                    if sent == 0 {
                        failure = Some(error);
                    }
                    false
                }
            }
        });
        match failure {
            Some(error) => Err(error),
            None => Ok(sent),
        }
    }
}

/// The storage of one message a [`BatchReceiver`] receives, beside its header.
#[cfg(any(target_os = "linux", target_os = "android"))]
#[derive(Clone, Copy)]
struct ReceiveSlot {
    address: Address,
    control: crate::ecn::Control,
}

/// A batch reader's message storage. As for [`BatchSender`], each header's address and control pointers are set once; a receive writes only what the system changes and the caller's slots.
pub(crate) struct BatchReceiver {
    capacity: usize,
    /// An error met after a receive succeeded, returned by the next call: these platforms report some errors, such as a port unreachable, once.
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    pending: Option<io::Error>,
    #[cfg(any(target_os = "linux", target_os = "android"))]
    headers: Vec<libc::mmsghdr>,
    #[cfg(any(target_os = "linux", target_os = "android"))]
    slots: Vec<ReceiveSlot>,
}

// SAFETY: As for `BatchSender`.
unsafe impl Send for BatchReceiver {}

impl BatchReceiver {
    /// Storage for `capacity` messages, which [`capacity`] has checked.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    pub(crate) fn new(capacity: usize) -> Self {
        let mut receiver = Self {
            capacity,
            // SAFETY: All-zero headers are valid empty values.
            headers: vec![unsafe { std::mem::zeroed() }; capacity],
            slots: vec![
                ReceiveSlot {
                    address: Address::new(),
                    control: crate::ecn::Control::default(),
                };
                capacity
            ],
        };
        let slots = receiver.slots.as_mut_ptr();
        for (index, header) in receiver.headers.iter_mut().enumerate() {
            // SAFETY: `index` is below the capacity, the length of both arrays; the field pointers are taken without references.
            unsafe {
                let slot = slots.add(index);
                header.msg_hdr.msg_iovlen = 1;
                header.msg_hdr.msg_name = (&raw mut (*slot).address).cast();
                header.msg_hdr.msg_control = (&raw mut (*slot).control).cast();
            }
        }
        receiver
    }

    /// Storage for `capacity` messages, which [`capacity`] has checked.
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            pending: None,
        }
    }

    /// Receive into a prefix of the slots, describing each in `results`, and return its length; an error only if nothing was received.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    pub(crate) fn receive(
        &mut self,
        socket: &Socket,
        slots: &mut [std::io::IoSliceMut<'_>],
        results: &mut [ReceivedPacketBatch],
    ) -> io::Result<usize> {
        let count = slots.len().min(results.len()).min(self.capacity);
        let headers = self.headers.as_mut_ptr();
        for (index, slot) in slots[..count].iter_mut().enumerate() {
            // SAFETY: `index` is below the capacity, the length of the headers, whose pointers `new` set; the system rewrites these lengths on each receive.
            let header = unsafe { &mut (*headers.add(index)).msg_hdr };
            // `IoSliceMut` has the layout of `iovec`.
            header.msg_iov = (slot as *mut std::io::IoSliceMut<'_>).cast();
            header.msg_namelen = size_of::<Address>() as _;
            header.msg_controllen = crate::ecn::CONTROL_SPACE as _;
        }
        let count = admit(count)?;
        // SAFETY: The first `count` headers point only into this receiver's addresses and controls, and into the exclusively borrowed slots, all of which outlive this synchronous call; the kernel writes within their lengths and into the headers.
        let received = unsafe {
            libc::recvmmsg(
                socket.as_raw_fd(),
                self.headers.as_mut_ptr(),
                count as _,
                libc::MSG_DONTWAIT as _,
                std::ptr::null_mut(),
            )
        };
        if received < 0 {
            return Err(io::Error::last_os_error());
        }
        let received = received as usize;
        let messages = self.headers[..received].iter().zip(&self.slots);
        for (result, (header, slot)) in results[..received].iter_mut().zip(messages) {
            let flags = header.msg_hdr.msg_flags;
            let control_truncated = flags & libc::MSG_CTRUNC != 0;
            // musl's `msg_controllen` is a `socklen_t`.
            #[allow(clippy::unnecessary_cast)]
            let length = (header.msg_hdr.msg_controllen as usize).min(crate::ecn::CONTROL_SPACE);
            let control = &slot.control.0[..length];
            let address = slot.address.get(header.msg_hdr.msg_namelen);
            let mut batch = ReceivedPacketBatch::new(header.msg_len as usize, address);
            batch.segment_size = crate::ecn::segment_size(control);
            batch.truncated = flags & libc::MSG_TRUNC != 0;
            batch.control_truncated = control_truncated;
            batch.ecn = crate::ecn::parse(control, control_truncated);
            *result = batch;
        }
        Ok(received)
    }

    /// Receive into a prefix of the slots one datagram per system call, until one would block, describing each in `results`; an error only if nothing was received. Another error after a receive ends the call and is returned by the next, which Linux's `recvmmsg` does in the kernel.
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    pub(crate) fn receive(
        &mut self,
        socket: &Socket,
        slots: &mut [IoSliceMut<'_>],
        results: &mut [ReceivedPacketBatch],
    ) -> io::Result<usize> {
        if let Some(error) = self.pending.take() {
            return Err(error);
        }
        #[cfg(windows)]
        crate::socket_io::poll_nonblocking(socket)?;
        let count = slots.len().min(results.len()).min(self.capacity);
        let mut received = 0;
        while received < count {
            let result = admit_receive().and_then(|()| {
                crate::socket_io::recvmsg_polled(
                    socket,
                    std::slice::from_mut(&mut slots[received]),
                    SocketReceiveFlags::default(),
                    crate::socket_io::Receive::Packet,
                )
            });
            match result {
                // A read shutdown ends the call; a call that has received nothing returns zero.
                Ok(receive) if receive.closed => break,
                Ok(receive) => {
                    let mut batch = ReceivedPacketBatch::new(receive.bytes, receive.address);
                    batch.segment_size = receive.segment_size;
                    batch.truncated = receive.truncated;
                    batch.control_truncated = receive.control_truncated;
                    batch.ecn = receive.ecn;
                    results[received] = batch;
                    received += 1;
                }
                Err(error) if received == 0 => return Err(error),
                Err(error) => {
                    if error.kind() != io::ErrorKind::WouldBlock {
                        self.pending = Some(error);
                    }
                    break;
                }
            }
        }
        Ok(received)
    }
}

#[cfg(test)]
mod tests;
