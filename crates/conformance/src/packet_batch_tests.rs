// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

/// Generate separately reported packet batching tests. The runner supplies a fresh `PacketBatchFixture` reference per case.
///
/// Invoke inside a dedicated module for each family, IPv4 and IPv6, together with `packet_coalescing_tests!` where the backend supports receive coalescing and `packet_coalescing_unsupported_tests!` elsewhere. The runner awaits the async closure exactly once, enforces deadlines, and propagates panics.
#[macro_export]
macro_rules! packet_batch_tests {
    (run: $run:path $(,)?) => {
        $crate::__conformance_test_cases! { $run;
            batches_arrive_in_order => |fixture| {
                $crate::packet_batching::in_order(fixture).await;
            },
            large_batches_are_split_within_the_limits => |fixture| {
                $crate::packet_batching::split(fixture).await;
            },
            capacity_bounds_each_call => |fixture| {
                $crate::packet_batching::capacity(fixture).await;
            },
            invalid_batches_and_handles_are_rejected => |fixture| {
                $crate::packet_batching::rejections(fixture).await;
            },
            reads_fill_the_shortest_bound_and_report_truncation => |fixture| {
                $crate::packet_batching::reader_bounds(fixture).await;
            },
            closed_handles_refuse_transfers => |fixture| {
                $crate::packet_batching::closed(fixture).await;
            },
            pending_reads_cancel => |fixture| {
                $crate::packet_batching::pending_reads_cancel(fixture).await;
            },
            pending_read_completes_when_a_datagram_arrives => |fixture| {
                $crate::packet_batching::pending_read_completes(fixture).await;
            },
            reads_return_zero_after_a_read_shutdown => |fixture| {
                $crate::packet_batching::reads_return_zero_after_a_read_shutdown(fixture).await;
            },
            // Not built on Windows, which reports a read shutdown to no read already waiting (see `SocketShutdown::socket_shutdown`), until such reads are woken there.
            #[cfg(not(windows))]
            a_pending_read_returns_zero_at_a_read_shutdown => |fixture| {
                $crate::packet_batching::a_pending_read_returns_zero_at_a_read_shutdown(fixture).await;
            },
            a_pending_read_fails_with_a_closed_peer_port_s_refusal => |fixture| {
                $crate::packet_batching::a_pending_read_fails_with_a_closed_peer_port_s_refusal(fixture).await;
            },
            writes_after_a_write_shutdown_fail_with_broken_pipe => |fixture| {
                $crate::packet_batching::writes_after_a_write_shutdown_fail_with_broken_pipe(fixture).await;
            },
        }
    };
}

/// Generate the receive coalescing tests for a backend and platform that support it, and so segment sends. The runner supplies a fresh `PacketBatchFixture` reference per case.
#[macro_export]
macro_rules! packet_coalescing_tests {
    (run: $run:path $(,)?) => {
        $crate::__conformance_test_cases! { $run;
            coalesced_runs_reach_every_reader => |fixture| {
                $crate::packet_batching::coalescing(fixture).await;
            },
            short_slots_truncate_a_run => |fixture| {
                $crate::packet_batching::truncated_run(fixture).await;
            },
            coalescing_gets_read_the_kernel_option => |fixture| {
                $crate::packet_batching::coalescing_option(fixture).await;
            },
            streams_reject_coalescing => |fixture| {
                $crate::packet_batching::coalescing_streams(fixture).await;
            },
        }
    };
}

/// Generate the receive coalescing tests for a backend or platform without it. The runner supplies a fresh `CoalescingOptionFixture` reference per case.
#[macro_export]
macro_rules! packet_coalescing_unsupported_tests {
    (run: $run:path $(,)?) => {
        $crate::__conformance_test_cases! { $run;
            packet_sockets_report_coalescing_unsupported => |fixture| {
                $crate::packet_batching::coalescing_unsupported(fixture).await;
            },
            streams_reject_coalescing => |fixture| {
                $crate::packet_batching::coalescing_streams(fixture).await;
            },
        }
    };
}

/// Generate the check that a backend's single-datagram receives report a natively coalesced run's segment size, on Linux and Android. The runner supplies a fresh `NativeCoalescingFixture` reference per case.
#[macro_export]
macro_rules! packet_coalescing_reporting_tests {
    (run: $run:path $(,)?) => {
        $crate::__conformance_test_cases! { $run;
            single_receives_report_native_runs => |fixture| {
                $crate::packet_batching::coalesced_single_receives(fixture).await;
            },
        }
    };
}
