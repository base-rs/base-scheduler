// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Keep the concrete io_uring control separate from the portable pooled receive benchmark.

use base_scheduler::*;

#[cfg(target_os = "linux")]
pub trait Receiver: Send {
    type Message: SocketReceiveMessage;
    #[cfg(target_os = "linux")]
    fn receive(
        &mut self,
        cancellation: &Cancellation,
    ) -> impl std::future::Future<Output = OperationResult<Option<Self::Message>>> + Send;
    #[cfg(target_os = "linux")]
    fn close(&mut self) -> impl std::future::Future<Output = std::io::Result<()>> + Send;
}

pub trait Multishot: SocketOperation + BufferPooling + Sync {
    #[cfg(target_os = "linux")]
    type Receiver: Receiver;
    #[cfg(all(not(target_os = "linux"), test))]
    type Receiver: Send;

    #[cfg(any(target_os = "linux", test))]
    fn multishot(
        &self,
        _socket: &Self::Socket,
        _buffer_count: usize,
        _size: usize,
        _cancellation: &Cancellation,
    ) -> impl std::future::Future<Output = OperationResult<Self::Receiver>> + Send {
        async move {
            Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "the multishot control requires io_uring; use pool for portable receives",
            )
            .into())
        }
    }
}

impl Multishot for base_scheduler_tokio::TokioScheduler {
    #[cfg(target_os = "linux")]
    type Receiver = iouring::RingReceiver;
    #[cfg(all(not(target_os = "linux"), test))]
    type Receiver = std::convert::Infallible;
}

impl Multishot for base_scheduler_native::NativeScheduler {
    #[cfg(target_os = "linux")]
    type Receiver = iouring::RingReceiver;
    #[cfg(all(not(target_os = "linux"), test))]
    type Receiver = std::convert::Infallible;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn portable_backends_reject_the_retired_multishot_control() {
        crate::test_support::run(|| {
            let scheduler = base_scheduler_native::NativeScheduler::with_options(
                base_scheduler_native::NativeOptions {
                    worker_count: 1,
                    ..Default::default()
                },
            )
            .unwrap();
            scheduler.block_on(async {
                let never = Cancellation::never();
                let socket = scheduler
                    .socket_open(SocketDomain::Ipv4, SocketType::Datagram, None, &never)
                    .await
                    .unwrap();
                let error = scheduler
                    .multishot(&socket, 8, 64, &never)
                    .await
                    .err()
                    .unwrap();
                assert_eq!(error.kind(), std::io::ErrorKind::Unsupported);
                scheduler.socket_close(socket).await.unwrap();
                scheduler.shutdown().await;
            });
        });
    }
}

#[cfg(target_os = "linux")]
mod iouring {
    use super::*;
    use base_scheduler_iouring::{IoUringSelector, RecvMsgMultishot, RecvMsgMultishotOptions};
    use base_scheduler_native::NativeScheduler;

    pub struct RingReceiver(RecvMsgMultishot);

    impl Receiver for RingReceiver {
        type Message =
            base_scheduler_iouring::IoUringReceiveMessage<base_scheduler_iouring::RecvMsgBuffer>;

        async fn receive(
            &mut self,
            cancellation: &Cancellation,
        ) -> OperationResult<Option<Self::Message>> {
            self.0.receive(cancellation).await
        }

        async fn close(&mut self) -> std::io::Result<()> {
            self.0.close().await
        }
    }

    impl Multishot for NativeScheduler<IoUringSelector> {
        type Receiver = RingReceiver;

        async fn multishot(
            &self,
            socket: &Self::Socket,
            buffer_count: usize,
            size: usize,
            cancellation: &Cancellation,
        ) -> OperationResult<Self::Receiver> {
            self.selector()
                .socket_recvmsg_multishot(
                    socket,
                    RecvMsgMultishotOptions {
                        buffer_count: buffer_count.try_into().unwrap(),
                        buffer_size: size,
                    },
                    SocketReceiveFlags::default(),
                    cancellation,
                )
                .await
                .map(RingReceiver)
        }
    }
}
