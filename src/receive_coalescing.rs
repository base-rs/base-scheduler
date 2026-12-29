// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

/// Boolean receive coalescing on a packet socket: `UDP_GRO` on Linux and Android. While enabled, the system may deliver a run of datagrams from one sender, of one length except a shorter last, as one receive, which reports that length through `SocketReceiveResult::segment_size`, `SocketReceiveMessage::segment_size` and `ReceivedPacketBatch::segment_size`. This applies to every reader and receive of the socket, whenever it was constructed.
///
/// A receive smaller than the run truncates it, and the rest of the run is lost, so readers of a coalescing socket need room for the largest UDP payload, 65,535 bytes. Disabled by default. Stream sockets reject the option with `ErrorKind::InvalidInput`; a platform or kernel without it returns `ErrorKind::Unsupported` from both set and get. Getting reads the kernel option.
#[derive(Clone, Copy, Debug)]
pub struct ReceiveCoalescing;

impl crate::SocketOption for ReceiveCoalescing {
    type Value = bool;
}
