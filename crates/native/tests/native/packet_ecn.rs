// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// The packet ECN conformance suite over loopback, for every family.

use crate::support::watchdog;
use base_scheduler_conformance::{EcnFamily, LoopbackEcnFixture};
use base_scheduler_native::{NativeOptions, NativeScheduler};
use futures_lite::future::block_on;
use std::panic::{AssertUnwindSafe, catch_unwind};

mod readiness {
    use super::*;
    macro_rules! family {
        ($module:ident, $family:ident, $suite:ident) => {
            mod $module {
                use super::*;
                fn run(
                    test: impl AsyncFnOnce(&LoopbackEcnFixture<'_, NativeScheduler>) + Send + 'static,
                ) {
                    super::run(EcnFamily::$family, test);
                }
                base_scheduler_conformance::$suite!(run: run);
            }
        };
    }
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    family!(ipv4, Ipv4, packet_ecn_tests);
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    family!(ipv6, Ipv6, packet_ecn_tests);
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    family!(dual_stack, DualStack, packet_ecn_tests);
    #[cfg(any(target_os = "linux", target_os = "android"))]
    family!(coalesced_ipv4, Ipv4, packet_coalescing_reporting_tests);
    #[cfg(any(target_os = "linux", target_os = "android"))]
    family!(coalesced_ipv6, Ipv6, packet_coalescing_reporting_tests);
    #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
    family!(unsupported_ipv4, Ipv4, packet_ecn_unsupported_tests);
    #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
    family!(unsupported_ipv6, Ipv6, packet_ecn_unsupported_tests);

    fn run(
        family: EcnFamily,
        test: impl AsyncFnOnce(&LoopbackEcnFixture<'_, NativeScheduler>) + Send + 'static,
    ) {
        watchdog(move || {
            let scheduler = NativeScheduler::with_options(NativeOptions {
                worker_count: 1,
                blocking_operation_thread_count: 1,
                ..Default::default()
            })
            .unwrap();
            let fixture = block_on(LoopbackEcnFixture::open(&scheduler, family));
            let result = catch_unwind(AssertUnwindSafe(|| block_on(test(&fixture))));
            block_on(fixture.close());
            block_on(scheduler.shutdown());
            if let Err(payload) = result {
                std::panic::resume_unwind(payload);
            }
        });
    }
}
