// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// The packet batching conformance suite over loopback, for both families.

use crate::support::watchdog;
use base_scheduler_conformance::{BatchFamily, LoopbackBatchFixture};
use base_scheduler_tokio::TokioScheduler;
use futures_lite::future::block_on;
use std::panic::{AssertUnwindSafe, catch_unwind};

macro_rules! family {
    ($module:ident, $family:ident) => {
        mod $module {
            use super::*;

            fn run(
                test: impl AsyncFnOnce(&LoopbackBatchFixture<'_, TokioScheduler>) + Send + 'static,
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

// The suite again on a current-thread runtime the caller drives, where only the waiting thread runs Tokio's driver.
mod current_thread {
    use super::*;

    fn run(test: impl AsyncFnOnce(&LoopbackBatchFixture<'_, TokioScheduler>) + Send + 'static) {
        watchdog(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let scheduler = TokioScheduler::new(runtime.handle().clone());
            runtime.block_on(async {
                let fixture = LoopbackBatchFixture::open(&scheduler, BatchFamily::Ipv4).await;
                test(&fixture).await;
                fixture.close().await;
                scheduler.shutdown().await;
            });
        });
    }

    base_scheduler_conformance::packet_batch_tests!(run: run);
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

fn run(
    family: BatchFamily,
    test: impl AsyncFnOnce(&LoopbackBatchFixture<'_, TokioScheduler>) + Send + 'static,
) {
    watchdog(move || {
        let runtime = runtime();
        let scheduler = TokioScheduler::new(runtime.handle().clone());
        let fixture = block_on(LoopbackBatchFixture::open(&scheduler, family));
        let result = catch_unwind(AssertUnwindSafe(|| block_on(test(&fixture))));
        block_on(fixture.close());
        block_on(scheduler.shutdown());
        if let Err(payload) = result {
            std::panic::resume_unwind(payload);
        }
    });
}

// Linux segments datagrams on loopback: a Tokio batch writer starts with segmentation.
#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn linux_writers_segment() {
    use base_scheduler::{
        Cancellation, SocketBind, SocketClose, SocketDomain, SocketOpen, SocketPacketBatchWriter,
        SocketPacketBatchWriting, SocketProtocol, SocketType,
    };
    watchdog(|| {
        let runtime = runtime();
        let scheduler = TokioScheduler::new(runtime.handle().clone());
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
