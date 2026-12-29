// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_scheduler::{
    Cancellation, ReceiveCoalescing, SocketAddress, SocketBind, SocketClose, SocketDomain,
    SocketLocalAddress, SocketOpen, SocketOperation, SocketOptions, SocketPacketBatchReading,
    SocketPacketBatchWriting, SocketPacketReading, SocketPacketWriting, SocketProtocol, SocketType,
};

/// A packet socket and a stream socket, for the coalescing option's support and rejections. Each case receives a fresh fixture.
pub trait CoalescingOptionFixture {
    type Scheduler: SocketOptions<ReceiveCoalescing>;
    fn scheduler(&self) -> &Self::Scheduler;
    /// A packet socket; for a [`PacketBatchFixture`], its receiver.
    fn packet(&self) -> &<Self::Scheduler as SocketOperation>::Socket;
    /// A stream socket.
    fn stream(&self) -> &<Self::Scheduler as SocketOperation>::Socket;
}

/// A bound packet socket pair of one family over loopback, and a stream socket, for the packet batching suite. Each case receives a fresh fixture whose sockets have the kernel's default options.
pub trait PacketBatchFixture:
    CoalescingOptionFixture<
    Scheduler: SocketPacketBatchWriting
                   + SocketPacketBatchReading
                   + SocketPacketReading
                   + SocketPacketWriting,
>
{
    /// The sending socket, which also receives datagrams sent to [`sender_address`](Self::sender_address).
    fn sender(&self) -> &<Self::Scheduler as SocketOperation>::Socket;
    /// The receiving socket.
    fn receiver(&self) -> &<Self::Scheduler as SocketOperation>::Socket;
    /// The receiver's address.
    fn destination(&self) -> SocketAddress;
    /// The sender's own address, a second destination.
    fn sender_address(&self) -> SocketAddress;
}

/// The packet socket family a [`LoopbackBatchFixture`] opens.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BatchFamily {
    Ipv4,
    Ipv6,
}

/// A [`PacketBatchFixture`] over loopback, opened through the scheduler's own socket capabilities.
pub struct LoopbackBatchFixture<'s, S: SocketOperation> {
    scheduler: &'s S,
    sender: S::Socket,
    receiver: S::Socket,
    stream: S::Socket,
    destination: SocketAddress,
    sender_address: SocketAddress,
}

impl<'s, S> LoopbackBatchFixture<'s, S>
where
    S: SocketOpen + SocketBind + SocketLocalAddress + SocketClose,
{
    /// Open the fixture's sockets.
    pub async fn open(scheduler: &'s S, family: BatchFamily) -> Self {
        let never = Cancellation::never();
        let (domain, local): (_, SocketAddress) = match family {
            BatchFamily::Ipv4 => (SocketDomain::Ipv4, "127.0.0.1:0".parse().unwrap()),
            BatchFamily::Ipv6 => (SocketDomain::Ipv6, "[::1]:0".parse().unwrap()),
        };
        let datagram = || async {
            let socket = scheduler
                .socket_open(
                    domain,
                    SocketType::Datagram,
                    Some(SocketProtocol::Udp),
                    &never,
                )
                .await
                .unwrap();
            scheduler.socket_bind(&socket, local, &never).await.unwrap();
            socket
        };
        let sender = datagram().await;
        let receiver = datagram().await;
        let stream = scheduler
            .socket_open(
                domain,
                SocketType::Stream,
                Some(SocketProtocol::Tcp),
                &never,
            )
            .await
            .unwrap();
        let destination = scheduler.socket_local_address(&receiver).unwrap();
        let sender_address = scheduler.socket_local_address(&sender).unwrap();
        Self {
            scheduler,
            sender,
            receiver,
            stream,
            destination,
            sender_address,
        }
    }

    /// Close the fixture's sockets.
    pub async fn close(self) {
        for socket in [self.sender, self.receiver, self.stream] {
            self.scheduler.socket_close_submit(socket).await.unwrap();
        }
    }
}

impl<S: SocketOptions<ReceiveCoalescing>> CoalescingOptionFixture for LoopbackBatchFixture<'_, S> {
    type Scheduler = S;
    fn scheduler(&self) -> &S {
        self.scheduler
    }
    fn packet(&self) -> &S::Socket {
        &self.receiver
    }
    fn stream(&self) -> &S::Socket {
        &self.stream
    }
}

impl<S> PacketBatchFixture for LoopbackBatchFixture<'_, S>
where
    S: SocketPacketBatchWriting
        + SocketPacketBatchReading
        + SocketPacketReading
        + SocketPacketWriting
        + SocketOptions<ReceiveCoalescing>,
{
    fn sender(&self) -> &S::Socket {
        &self.sender
    }
    fn receiver(&self) -> &S::Socket {
        &self.receiver
    }
    fn destination(&self) -> SocketAddress {
        self.destination
    }
    fn sender_address(&self) -> SocketAddress {
        self.sender_address
    }
}
