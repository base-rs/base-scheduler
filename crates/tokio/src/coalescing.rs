// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Receive coalescing on packet sockets: the `ReceiveCoalescing` option, `UDP_GRO` on Linux and Android. The readiness selector keeps the same implementation; backends do not depend on each other.

use socket2::{Socket, Type};
use std::io;

// Streams are rejected before support is considered, as for the ECN options.
fn packet(socket: &Socket) -> io::Result<()> {
    if crate::socket_io::socket_type(socket)? == Type::STREAM {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "receive coalescing applies to packet sockets",
        ));
    }
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "android"))]
mod option {
    use socket2::Socket;
    use std::{io, os::fd::AsRawFd};

    // A kernel older than 5.0 has no `UDP_GRO` (`ENOPROTOOPT`), and a packet socket of another protocol does not take UDP options (`EOPNOTSUPP` on a Unix datagram socket).
    pub(super) fn result(result: libc::c_int) -> io::Result<()> {
        if result == 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        match error.raw_os_error() {
            Some(libc::ENOPROTOOPT | libc::EOPNOTSUPP) => Err(io::ErrorKind::Unsupported.into()),
            _ => Err(error),
        }
    }

    pub(super) fn set(socket: &Socket, enabled: bool) -> io::Result<()> {
        let value = libc::c_int::from(enabled);
        // SAFETY: The value outlives this synchronous call, which reads `size_of::<c_int>()` bytes of it.
        result(unsafe {
            libc::setsockopt(
                socket.as_raw_fd(),
                libc::SOL_UDP,
                libc::UDP_GRO,
                (&value as *const libc::c_int).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            )
        })
    }

    pub(super) fn get(socket: &Socket) -> io::Result<bool> {
        let mut value: libc::c_int = 0;
        let mut length = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        // SAFETY: The value and length outlive this synchronous call, which writes at most `length` bytes.
        result(unsafe {
            libc::getsockopt(
                socket.as_raw_fd(),
                libc::SOL_UDP,
                libc::UDP_GRO,
                (&mut value as *mut libc::c_int).cast(),
                &mut length,
            )
        })?;
        Ok(value != 0)
    }
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
mod option {
    use socket2::Socket;
    use std::io;

    pub(super) fn set(_: &Socket, _: bool) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }
    pub(super) fn get(_: &Socket) -> io::Result<bool> {
        Err(io::ErrorKind::Unsupported.into())
    }
}

/// Set `ReceiveCoalescing`.
pub(crate) fn set_receive(socket: &Socket, enabled: bool) -> io::Result<()> {
    packet(socket)?;
    option::set(socket, enabled)
}

/// Get `ReceiveCoalescing`: the kernel option.
pub(crate) fn receive(socket: &Socket) -> io::Result<bool> {
    packet(socket)?;
    option::get(socket)
}

#[cfg(test)]
mod tests;
