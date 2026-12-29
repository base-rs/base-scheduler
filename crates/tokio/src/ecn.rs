// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! ECN on packet sockets: the `ReceiveEcn` and `SendEcn` options, and the control storage and parsing every packet receive uses. The readiness selector keeps the same implementation; backends do not depend on each other.

use base_scheduler::Ecn;
use socket2::{Socket, Type};
use std::io;

// Streams are rejected before support is considered: TCP manages ECN itself, and Linux would accept and then ignore the ECN bits of a stream's `IP_TOS`.
fn packet(socket: &Socket) -> io::Result<()> {
    if crate::socket_io::socket_type(socket)? == Type::STREAM {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "ECN options apply to packet sockets",
        ));
    }
    Ok(())
}

// A one-shot local shim fails the system call with this index, counting from zero, of one set or get: `getsockname`, then `IPV6_V6ONLY` on an IPv6 socket, then the options themselves. A test can so fail the second option call of a dual-stack set.
#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
#[cfg(test)]
thread_local! {
    pub(crate) static OPTION_FAILURE: std::cell::Cell<Option<(usize, io::ErrorKind)>> = const { std::cell::Cell::new(None) };
}

// Each system call of one set or get, in order.
#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
struct Calls {
    #[cfg(test)]
    index: usize,
}

#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
impl Calls {
    fn new() -> Self {
        Self {
            #[cfg(test)]
            index: 0,
        }
    }
    fn call<T>(&mut self, call: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
        #[cfg(test)]
        {
            let index = self.index;
            self.index += 1;
            if let Some((failing, error)) = OPTION_FAILURE.with(|slot| slot.get())
                && failing == index
            {
                OPTION_FAILURE.with(|slot| slot.take());
                return Err(error.into());
            }
        }
        call()
    }
}

#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
mod options {
    use super::Calls;
    use base_scheduler::Ecn;
    use socket2::Socket;
    use std::io;

    const ECN_MASK: u32 = 0b11;

    #[derive(Clone, Copy)]
    enum Family {
        V4,
        /// An IPv6 socket, IPv6-only or, where the IPv4 options do not apply to it, dual-stack.
        V6,
        /// A dual-stack IPv6 socket, whose IPv4-mapped traffic the IPv4 options report and mark.
        #[cfg(any(target_os = "linux", target_os = "android"))]
        DualStack,
    }

    fn family(socket: &Socket, calls: &mut Calls) -> io::Result<Family> {
        let address = calls.call(|| socket.local_addr())?;
        if address.is_ipv4() {
            return Ok(Family::V4);
        }
        if !address.is_ipv6() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "ECN options apply to IP sockets",
            ));
        }
        // macOS rejects the IPv4 options on any IPv6 socket.
        #[cfg(any(target_os = "linux", target_os = "android"))]
        if !calls.call(|| socket.only_v6())? {
            return Ok(Family::DualStack);
        }
        Ok(Family::V6)
    }

    fn mark(byte: u32, ecn: Ecn) -> u32 {
        (byte & !ECN_MASK) | u32::from(ecn.bits())
    }

    pub(super) fn set_receive(socket: &Socket, enabled: bool) -> io::Result<()> {
        let mut calls = Calls::new();
        match family(socket, &mut calls)? {
            Family::V4 => calls.call(|| socket.set_recv_tos_v4(enabled)),
            Family::V6 => calls.call(|| socket.set_recv_tclass_v6(enabled)),
            // Mapped IPv4 datagrams are reported through the IPv4 option.
            #[cfg(any(target_os = "linux", target_os = "android"))]
            Family::DualStack => {
                calls.call(|| socket.set_recv_tclass_v6(enabled))?;
                calls.call(|| socket.set_recv_tos_v4(enabled))
            }
        }
    }

    pub(super) fn receive(socket: &Socket) -> io::Result<bool> {
        let mut calls = Calls::new();
        match family(socket, &mut calls)? {
            Family::V4 => calls.call(|| socket.recv_tos_v4()),
            _ => calls.call(|| socket.recv_tclass_v6()),
        }
    }

    pub(super) fn set_send(socket: &Socket, ecn: Ecn) -> io::Result<()> {
        let mut calls = Calls::new();
        let set_v4 = |calls: &mut Calls| {
            let tos = calls.call(|| socket.tos_v4())?;
            calls.call(|| socket.set_tos_v4(mark(tos, ecn)))
        };
        let set_v6 = |calls: &mut Calls| {
            let class = calls.call(|| socket.tclass_v6())?;
            calls.call(|| socket.set_tclass_v6(mark(class, ecn)))
        };
        match family(socket, &mut calls)? {
            Family::V4 => set_v4(&mut calls),
            Family::V6 => set_v6(&mut calls),
            // Mapped IPv4 destinations use the IPv4 option.
            #[cfg(any(target_os = "linux", target_os = "android"))]
            Family::DualStack => {
                set_v6(&mut calls)?;
                set_v4(&mut calls)
            }
        }
    }

    pub(super) fn send(socket: &Socket) -> io::Result<Ecn> {
        let mut calls = Calls::new();
        let byte = match family(socket, &mut calls)? {
            Family::V4 => calls.call(|| socket.tos_v4())?,
            _ => calls.call(|| socket.tclass_v6())?,
        };
        Ok(Ecn::from_bits(byte as u8))
    }
}

#[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
mod options {
    use base_scheduler::Ecn;
    use socket2::Socket;
    use std::io;

    pub(super) fn set_receive(_: &Socket, _: bool) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }
    pub(super) fn receive(_: &Socket) -> io::Result<bool> {
        Err(io::ErrorKind::Unsupported.into())
    }
    pub(super) fn set_send(_: &Socket, _: Ecn) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }
    pub(super) fn send(_: &Socket) -> io::Result<Ecn> {
        Err(io::ErrorKind::Unsupported.into())
    }
}

/// Set `ReceiveEcn`.
pub(crate) fn set_receive(socket: &Socket, enabled: bool) -> io::Result<()> {
    packet(socket)?;
    options::set_receive(socket, enabled)
}

/// Get `ReceiveEcn`: the IPv6 option's value on a dual-stack socket.
pub(crate) fn receive(socket: &Socket) -> io::Result<bool> {
    packet(socket)?;
    options::receive(socket)
}

/// Set `SendEcn`, preserving the DSCP bits.
pub(crate) fn set_send(socket: &Socket, ecn: Ecn) -> io::Result<()> {
    packet(socket)?;
    options::set_send(socket, ecn)
}

/// Get `SendEcn`: the ECN bits of `IPV6_TCLASS` on a dual-stack socket.
pub(crate) fn send(socket: &Socket) -> io::Result<Ecn> {
    packet(socket)?;
    options::send(socket)
}

/// Control storage for one ECN marking message of either form, a one-byte IPv4 TOS or an `int` IPv6 traffic class, and on Linux and Android one `UDP_GRO` segment size, an `int`.
#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
#[derive(Clone, Copy)]
#[repr(C, align(8))]
pub(crate) struct Control(pub(crate) [u8; CONTROL_SPACE]);

#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
impl Default for Control {
    fn default() -> Self {
        Self([0; CONTROL_SPACE])
    }
}

/// `CMSG_SPACE(sizeof(int))` for each message, the room [`Control`] provides.
#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
pub(crate) const CONTROL_SPACE: usize = MESSAGES * MESSAGE_SPACE;

// The marking, and on Linux and Android the segment size.
#[cfg(any(target_os = "linux", target_os = "android"))]
const MESSAGES: usize = 2;
#[cfg(target_os = "macos")]
const MESSAGES: usize = 1;

#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
// SAFETY: `CMSG_SPACE` only computes an aligned length.
const MESSAGE_SPACE: usize =
    unsafe { libc::CMSG_SPACE(std::mem::size_of::<libc::c_int>() as u32) } as usize;

/// The marking in `control`, the control data a receive returned, unless the system `truncated` it: another control message can displace the marking, so truncation reports none even if the marking arrived intact. Other control messages are ignored.
#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
pub(crate) fn parse(control: &[u8], truncated: bool) -> Option<Ecn> {
    if truncated {
        return None;
    }
    messages(control).find_map(|(level, kind, data)| marking(level, kind, data).map(Ecn::from_bits))
}

/// The `UDP_GRO` segment size in `control`, when its message arrived intact, even if later control data was truncated: the kernel attaches it before the marking. Always `None` on macOS, which does not coalesce.
#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
pub(crate) fn segment_size(control: &[u8]) -> Option<usize> {
    messages(control).find_map(|(level, kind, data)| segment(level, kind, data))
}

// Each intact control message's level, type and data, in order, ending at the first malformed or cut header.
#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
fn messages(control: &[u8]) -> impl Iterator<Item = (libc::c_int, libc::c_int, &[u8])> {
    let header_size = std::mem::size_of::<libc::cmsghdr>();
    // SAFETY: `CMSG_LEN` and `CMSG_SPACE` only compute aligned lengths.
    let data_offset = unsafe { libc::CMSG_LEN(0) } as usize;
    let mut offset = 0;
    std::iter::from_fn(move || {
        if offset + header_size > control.len() {
            return None;
        }
        // SAFETY: `header_size` bytes from `offset` are in bounds; the read is unaligned because control data inside a provided buffer need not be aligned.
        let header: libc::cmsghdr =
            unsafe { std::ptr::read_unaligned(control.as_ptr().add(offset).cast()) };
        let length = header.cmsg_len as usize;
        if length < data_offset || length > control.len() - offset {
            return None;
        }
        let data = &control[offset + data_offset..offset + length];
        // SAFETY: As above.
        offset += unsafe { libc::CMSG_SPACE((length - data_offset) as u32) } as usize;
        Some((header.cmsg_level, header.cmsg_type, data))
    })
}

// The segment size of a `UDP_GRO` message, an `int`.
#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
fn segment(level: libc::c_int, kind: libc::c_int, data: &[u8]) -> Option<usize> {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    if (level, kind) == (libc::SOL_UDP, libc::UDP_GRO)
        && let [a, b, c, d, ..] = data
    {
        return usize::try_from(libc::c_int::from_ne_bytes([*a, *b, *c, *d])).ok();
    }
    let _ = (level, kind, data);
    None
}

// The TOS or traffic class byte of a marking message, of either form.
#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
fn marking(level: libc::c_int, kind: libc::c_int, data: &[u8]) -> Option<u8> {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    const IPV4_TOS: libc::c_int = libc::IP_TOS;
    #[cfg(target_os = "macos")]
    const IPV4_TOS: libc::c_int = libc::IP_RECVTOS;
    match (level, kind) {
        (libc::IPPROTO_IP, IPV4_TOS) => byte(data),
        (libc::IPPROTO_IPV6, libc::IPV6_TCLASS) => byte(data),
        _ => None,
    }
}

// A one-byte value, or the low byte of an `int`.
#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
fn byte(data: &[u8]) -> Option<u8> {
    match data {
        [byte] => Some(*byte),
        [a, b, c, d, ..] => Some(libc::c_int::from_ne_bytes([*a, *b, *c, *d]) as u8),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
