// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::*;
use socket2::{Domain, Protocol, SockAddr};

fn udp() -> Socket {
    let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP)).unwrap();
    socket
        .bind(&SockAddr::from(
            "127.0.0.1:0".parse::<std::net::SocketAddr>().unwrap(),
        ))
        .unwrap();
    socket
}

#[test]
fn streams_are_rejected_before_support() {
    let stream = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
    assert_eq!(
        set_receive(&stream, true).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(
        receive(&stream).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    // A failed socket-type query is returned.
    crate::socket_io::SOCKET_TYPE_ERROR.with(|slot| slot.set(Some(io::ErrorKind::NotFound)));
    assert_eq!(receive(&udp()).unwrap_err().kind(), io::ErrorKind::NotFound);
}

#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn the_option_follows_the_kernel() {
    let socket = udp();
    assert!(!receive(&socket).unwrap());
    set_receive(&socket, true).unwrap();
    assert!(receive(&socket).unwrap());
    set_receive(&socket, false).unwrap();
    assert!(!receive(&socket).unwrap());
}

// A packet socket of another protocol takes no UDP options, which reports as unsupported; other errors are returned as they are.
#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn other_protocols_are_unsupported() {
    let (socket, _) = Socket::pair(Domain::UNIX, Type::DGRAM, None).unwrap();
    assert_eq!(
        set_receive(&socket, true).unwrap_err().kind(),
        io::ErrorKind::Unsupported
    );
    assert_eq!(
        receive(&socket).unwrap_err().kind(),
        io::ErrorKind::Unsupported
    );
    // SAFETY: Closing an invalid descriptor only sets `errno` to `EBADF`.
    assert_eq!(unsafe { libc::close(-1) }, -1);
    assert_eq!(
        option::result(-1).unwrap_err().raw_os_error(),
        Some(libc::EBADF)
    );
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
#[test]
fn other_platforms_are_unsupported() {
    let socket = udp();
    assert_eq!(
        set_receive(&socket, true).unwrap_err().kind(),
        io::ErrorKind::Unsupported
    );
    assert_eq!(
        receive(&socket).unwrap_err().kind(),
        io::ErrorKind::Unsupported
    );
}
