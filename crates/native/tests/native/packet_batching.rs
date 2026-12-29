// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// The packet batching conformance suite over loopback, for both families.

use crate::support::watchdog;
use base_scheduler_conformance::{BatchFamily, LoopbackBatchFixture};
use base_scheduler_native::{NativeOptions, NativeScheduler};
use futures_lite::future::block_on;
use std::panic::{AssertUnwindSafe, catch_unwind};

macro_rules! family {
    ($module:ident, $family:ident) => {
        mod $module {
            use super::*;

            fn run(
                test: impl AsyncFnOnce(&LoopbackBatchFixture<'_, NativeScheduler>) + Send + 'static,
            ) {
                super::run(BatchFamily::$family, test);
            }

            base_scheduler_conformance::packet_batch_tests!(run: run);
            #[cfg(any(target_os = "linux", target_os = "android"))]
            base_scheduler_conformance::packet_coalescing_tests!(run: run);
            #[cfg(not(any(target_os = "linux", target_os = "android")))]
            base_scheduler_conformance::packet_coalescing_unsupported_tests!(run: run);
        }
    };
}

family!(ipv4, Ipv4);
family!(ipv6, Ipv6);

fn run(
    family: BatchFamily,
    test: impl AsyncFnOnce(&LoopbackBatchFixture<'_, NativeScheduler>) + Send + 'static,
) {
    watchdog(move || {
        let scheduler = NativeScheduler::with_options(NativeOptions {
            worker_count: 1,
            blocking_operation_thread_count: 1,
            ..Default::default()
        })
        .unwrap();
        let fixture = block_on(LoopbackBatchFixture::open(&scheduler, family));
        let result = catch_unwind(AssertUnwindSafe(|| block_on(test(&fixture))));
        block_on(fixture.close());
        block_on(scheduler.shutdown());
        if let Err(payload) = result {
            std::panic::resume_unwind(payload);
        }
    });
}

// Linux segments datagrams on loopback: a Native batch writer starts with segmentation.
#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn linux_writers_segment() {
    use base_scheduler::{
        Cancellation, SocketBind, SocketClose, SocketDomain, SocketOpen, SocketPacketBatchWriter,
        SocketPacketBatchWriting, SocketProtocol, SocketType,
    };
    watchdog(|| {
        let scheduler = NativeScheduler::new().unwrap();
        block_on(async {
            let never = Cancellation::never();
            let socket = scheduler
                .socket_open(
                    SocketDomain::Ipv4,
                    SocketType::Datagram,
                    Some(SocketProtocol::Udp),
                    &never,
                )
                .await
                .unwrap();
            scheduler
                .socket_bind(&socket, "127.0.0.1:0".parse().unwrap(), &never)
                .await
                .unwrap();
            let mut writer = scheduler.socket_packet_batch_writer(&socket, 4).unwrap();
            let limits = writer.limits();
            assert_eq!((limits.segments, limits.bytes), (64, 65_507));
            writer.close().await.unwrap();
            drop(writer);
            scheduler.socket_close_submit(socket).await.unwrap();
            scheduler.shutdown().await;
        });
    });
}
