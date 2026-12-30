// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

/// Generate cooperative budget tests over a connected stream pair. The runner supplies the scheduler, the sending end
/// and the receiving end, and must poll the test inside the backend's budget, as Native's `block_on` and a Tokio
/// runtime do; a bare selector driven by another executor has no budget.
///
/// Invoke inside a dedicated module. The runner awaits the async closure exactly once, enforces deadlines, and
/// propagates panics.
#[macro_export]
macro_rules! budget_stream_tests {
    (run: $run:path $(,)?) => {
        $crate::__conformance_test_cases! { $run;
            stream_writes_give_way => |scheduler, sender, receiver| {
                let _ = receiver;
                $crate::budget::stream_writes(scheduler, sender).await;
            },
            stream_submissions_give_way => |scheduler, sender, receiver| {
                $crate::budget::stream_submissions(scheduler, sender, receiver).await;
            },
            stream_reads_and_peeks_give_way => |scheduler, sender, receiver| {
                $crate::budget::stream_reads(scheduler, sender, receiver).await;
            },
            pooled_stream_reads_give_way_when_the_budget_is_spent => |scheduler, sender, receiver| {
                $crate::budget::pooled_stream_read(scheduler, sender, receiver).await;
            },
            fresh_reads_that_would_block_park => |scheduler, sender, receiver| {
                let _ = sender;
                $crate::budget::fresh_reads_that_would_block(scheduler, receiver).await;
            },
            fresh_peeks_that_would_block_park => |scheduler, sender, receiver| {
                $crate::budget::fresh_peeks_that_would_block(scheduler, sender, receiver).await;
            },
        }
    };
}

/// Generate cooperative budget tests of sleeps, timeouts and reusable timers, which need `Timers` but no sockets. The
/// runner is a [`budget_stream_tests`] runner, whose stream pair these cases leave unused.
#[macro_export]
macro_rules! budget_timer_tests {
    (run: $run:path $(,)?) => {
        $crate::__conformance_test_cases! { $run;
            due_sleeps_give_way => |scheduler, sender, receiver| {
                let _ = (sender, receiver);
                $crate::budget::due_sleeps(scheduler).await;
            },
            timeouts_fire_around_operations_that_never_wait => |scheduler, sender, receiver| {
                let _ = (sender, receiver);
                $crate::budget::timeouts(scheduler).await;
            },
            due_timer_waits_give_way => |scheduler, sender, receiver| {
                let _ = (sender, receiver);
                $crate::budget::due_timer_waits(scheduler).await;
            },
            timers_fire_beside_operations_that_never_wait => |scheduler, sender, receiver| {
                let _ = (sender, receiver);
                $crate::budget::timer_races(scheduler).await;
            },
        }
    };
}

/// Generate cooperative budget tests over two bound datagram sockets, as [`budget_stream_tests`] does over a stream
/// pair.
#[macro_export]
macro_rules! budget_datagram_tests {
    (run: $run:path $(,)?) => {
        $crate::__conformance_test_cases! { $run;
            datagram_sends_give_way => |scheduler, sender, receiver| {
                $crate::budget::datagram_sends(scheduler, sender, receiver).await;
            },
            pooled_packet_reads_give_way_when_the_budget_is_spent => |scheduler, sender, receiver| {
                $crate::budget::pooled_packet_read(scheduler, sender, receiver).await;
            },
            fresh_packet_reads_that_would_block_park => |scheduler, sender, receiver| {
                let _ = sender;
                $crate::budget::fresh_packet_reads_that_would_block(scheduler, receiver).await;
            },

        }
    };
}

/// Generate cooperative budget tests of packet batch reads, over a [`budget_datagram_tests`] runner whose scheduler reads
/// packet batches.
#[macro_export]
macro_rules! budget_packet_batch_tests {
    (run: $run:path $(,)?) => {
        $crate::__conformance_test_cases! { $run;
            closed_batch_reads_give_way => |scheduler, sender, receiver| {
                $crate::budget::closed_batch_reads(scheduler, sender, receiver).await;
            },
        }
    };
}
