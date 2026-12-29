// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::support::watchdog;
use base_scheduler::*;
use base_scheduler_conformance::socket;
use base_scheduler_native::{NativeOptions, NativeScheduler, NativeSocket, TaskPlacement};
use futures_lite::future::block_on;
use std::future::Future;

mod selector_packet_handles {
    use super::*;

    fn run_case(
        test: impl AsyncFnOnce(
            &base_scheduler_selector::ReadinessSelector,
            &NativeSocket,
            &NativeSocket,
        ) + Send
        + 'static,
    ) {
        run_datagram(
            SocketDomain::Ipv4,
            async move |scheduler, sender, receiver| {
                test(scheduler.selector(), sender, receiver).await;
            },
        );
    }

    base_scheduler_conformance::socket_packet_io_tests!(run: run_case);
}

fn scheduler() -> NativeScheduler {
    NativeScheduler::with_options(NativeOptions {
        worker_count: 1,
        blocking_operation_thread_count: 1,
        ..Default::default()
    })
    .unwrap()
}

// Four workers under exclusive placement, so that a socket's operations and their wakes cross workers that take nothing from each other (`design/exclusive-placement.md`, requirement 5).
fn exclusive_scheduler() -> NativeScheduler {
    NativeScheduler::with_options(NativeOptions {
        worker_count: 4,
        blocking_operation_thread_count: 1,
        placement: TaskPlacement::Exclusive,
        ..Default::default()
    })
    .unwrap()
}

fn run_stream(
    domain: SocketDomain,
    test: impl AsyncFnOnce(&NativeScheduler, &NativeSocket, &NativeSocket) + Send + 'static,
) {
    run_stream_on(scheduler, domain, Poller::Foreign, test);
}

// Who polls a case: another executor's `block_on`, which sets no budget, or the scheduler's own, whose root polls
// each carry its budget.
#[derive(Clone, Copy)]
enum Poller {
    Foreign,
    Scheduler,
}

fn poll_case<F: Future>(scheduler: &NativeScheduler, poller: Poller, case: F) -> F::Output {
    match poller {
        Poller::Foreign => block_on(case),
        Poller::Scheduler => scheduler.block_on(case),
    }
}

fn run_stream_on(
    build: fn() -> NativeScheduler,
    domain: SocketDomain,
    poller: Poller,
    test: impl AsyncFnOnce(&NativeScheduler, &NativeSocket, &NativeSocket) + Send + 'static,
) {
    watchdog(move || {
        let scheduler = build();
        let (client, server) = block_on(socket::stream_pair(&scheduler, domain));
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            poll_case(&scheduler, poller, test(&scheduler, &client, &server))
        }));
        block_on(async {
            if result.is_ok() {
                scheduler.socket_close(client).await.unwrap();
                scheduler.socket_close(server).await.unwrap();
            }
            scheduler.shutdown().await;
        });
        if let Err(payload) = result {
            std::panic::resume_unwind(payload);
        }
    });
}

// The budget suites below poll each case on `block_on`'s root; a worker's task polls carry the budget too, under
// either placement.
#[test]
fn worker_tasks_give_way_after_their_budget() {
    worker_tasks_give_way(scheduler);
}

#[test]
fn exclusive_worker_tasks_give_way_after_their_budget() {
    worker_tasks_give_way(exclusive_scheduler);
}

fn worker_tasks_give_way(build: fn() -> NativeScheduler) {
    watchdog(move || {
        let scheduler = build();
        let (client, server) = block_on(socket::stream_pair(&scheduler, SocketDomain::Ipv4));
        scheduler.scope(async |scope| {
            let budget = base_scheduler_conformance::budget::due_sleeps(&scheduler);
            scope.spawn(budget).unwrap().await.unwrap();
            let budget = base_scheduler_conformance::budget::stream_writes(&scheduler, &client);
            scope.spawn(budget).unwrap().await.unwrap();
        });
        block_on(async {
            scheduler.socket_close(client).await.unwrap();
            scheduler.socket_close(server).await.unwrap();
            scheduler.shutdown().await;
        });
    });
}

fn run_datagram(
    domain: SocketDomain,
    test: impl AsyncFnOnce(&NativeScheduler, &NativeSocket, &NativeSocket) + Send + 'static,
) {
    run_datagram_on(scheduler, domain, Poller::Foreign, test);
}

fn run_datagram_on(
    build: fn() -> NativeScheduler,
    domain: SocketDomain,
    poller: Poller,
    test: impl AsyncFnOnce(&NativeScheduler, &NativeSocket, &NativeSocket) + Send + 'static,
) {
    watchdog(move || {
        let scheduler = build();
        let never = Cancellation::never();
        let local: SocketAddress = match domain {
            SocketDomain::Ipv4 => "127.0.0.1:0",
            SocketDomain::Ipv6 => "[::1]:0",
        }
        .parse()
        .unwrap();
        let (sender, receiver) = block_on(async {
            let sender = scheduler
                .socket_open(
                    domain,
                    SocketType::Datagram,
                    Some(SocketProtocol::Udp),
                    &never,
                )
                .await
                .unwrap();
            let receiver = scheduler
                .socket_open(
                    domain,
                    SocketType::Datagram,
                    Some(SocketProtocol::Udp),
                    &never,
                )
                .await
                .unwrap();
            scheduler.socket_bind(&sender, local, &never).await.unwrap();
            scheduler
                .socket_bind(&receiver, local, &never)
                .await
                .unwrap();
            (sender, receiver)
        });
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            poll_case(&scheduler, poller, test(&scheduler, &sender, &receiver))
        }));
        block_on(async {
            if result.is_ok() {
                scheduler.socket_close_submit(sender).await.unwrap();
                scheduler.socket_close(receiver).await.unwrap();
            }
            scheduler.shutdown().await;
        });
        if let Err(payload) = result {
            std::panic::resume_unwind(payload);
        }
    });
}

mod ipv4 {
    use super::*;
    fn run_stream_case(
        test: impl AsyncFnOnce(&NativeScheduler, &NativeSocket, &NativeSocket) + Send + 'static,
    ) {
        run_stream(SocketDomain::Ipv4, test);
    }
    fn run_datagram_case(
        test: impl AsyncFnOnce(&NativeScheduler, &NativeSocket, &NativeSocket) + Send + 'static,
    ) {
        run_datagram(SocketDomain::Ipv4, test);
    }
    #[test]
    fn pooled_stream_receiver() {
        run_stream_case(async |scheduler, sender, socket| {
            base_scheduler_conformance::socket_receiving::demand_driven(scheduler, sender, socket)
                .await;
            base_scheduler_conformance::socket_receiving::stream(scheduler, sender, socket).await;
        });
    }
    #[test]
    fn pooled_datagram_receiver() {
        run_datagram_case(async |scheduler, sender, socket| {
            base_scheduler_conformance::socket_poll::datagram_first_poll(scheduler, sender, socket)
                .await;
            base_scheduler_conformance::socket_receiving::datagram(scheduler, sender, socket).await;
        });
    }
    mod borrowed_scalar {
        use super::*;
        base_scheduler_conformance::socket_poll_tests!(run: run_stream_case);
    }
    mod borrowed_messages {
        use super::*;
        base_scheduler_conformance::socket_message_poll_tests!(run: run_stream_case);
    }
    mod borrowed_datagrams {
        use super::*;
        base_scheduler_conformance::socket_datagram_poll_tests!(run: run_datagram_case);
    }
    mod packet_handles {
        use super::*;
        base_scheduler_conformance::socket_packet_io_tests!(run: run_datagram_case);
    }
    mod scalar {
        use super::*;
        base_scheduler_conformance::socket_tests!(run: run_stream_case);
    }
    mod messages {
        use super::*;
        base_scheduler_conformance::socket_message_tests!(run: run_stream_case);
    }
    mod datagrams {
        use super::*;
        base_scheduler_conformance::socket_datagram_tests!(run: run_datagram_case);
    }
    fn run_budget_stream_case(
        test: impl AsyncFnOnce(&NativeScheduler, &NativeSocket, &NativeSocket) + Send + 'static,
    ) {
        run_stream_on(scheduler, SocketDomain::Ipv4, Poller::Scheduler, test);
    }
    fn run_budget_datagram_case(
        test: impl AsyncFnOnce(&NativeScheduler, &NativeSocket, &NativeSocket) + Send + 'static,
    ) {
        run_datagram_on(scheduler, SocketDomain::Ipv4, Poller::Scheduler, test);
    }
    mod budget_streams {
        use super::*;
        base_scheduler_conformance::budget_stream_tests!(run: run_budget_stream_case);
    }
    mod budget_timers {
        use super::*;
        base_scheduler_conformance::budget_timer_tests!(run: run_budget_stream_case);
    }
    mod budget_datagrams {
        use super::*;
        base_scheduler_conformance::budget_datagram_tests!(run: run_budget_datagram_case);
    }
    mod budget_packet_batches {
        use super::*;
        base_scheduler_conformance::budget_packet_batch_tests!(run: run_budget_datagram_case);
    }
}

mod ipv6 {
    use super::*;
    fn run_stream_case(
        test: impl AsyncFnOnce(&NativeScheduler, &NativeSocket, &NativeSocket) + Send + 'static,
    ) {
        run_stream(SocketDomain::Ipv6, test);
    }
    fn run_datagram_case(
        test: impl AsyncFnOnce(&NativeScheduler, &NativeSocket, &NativeSocket) + Send + 'static,
    ) {
        run_datagram(SocketDomain::Ipv6, test);
    }
    #[test]
    fn pooled_stream_receiver() {
        run_stream_case(async |scheduler, sender, socket| {
            base_scheduler_conformance::socket_receiving::demand_driven(scheduler, sender, socket)
                .await;
            base_scheduler_conformance::socket_receiving::stream(scheduler, sender, socket).await;
        });
    }
    #[test]
    fn pooled_datagram_receiver() {
        run_datagram_case(async |scheduler, sender, socket| {
            base_scheduler_conformance::socket_poll::datagram_first_poll(scheduler, sender, socket)
                .await;
            base_scheduler_conformance::socket_receiving::datagram(scheduler, sender, socket).await;
        });
    }
    mod borrowed_scalar {
        use super::*;
        base_scheduler_conformance::socket_poll_tests!(run: run_stream_case);
    }
    mod borrowed_messages {
        use super::*;
        base_scheduler_conformance::socket_message_poll_tests!(run: run_stream_case);
    }
    mod borrowed_datagrams {
        use super::*;
        base_scheduler_conformance::socket_datagram_poll_tests!(run: run_datagram_case);
    }
    mod packet_handles {
        use super::*;
        base_scheduler_conformance::socket_packet_io_tests!(run: run_datagram_case);
    }
    mod scalar {
        use super::*;
        base_scheduler_conformance::socket_tests!(run: run_stream_case);
    }
    mod messages {
        use super::*;
        base_scheduler_conformance::socket_message_tests!(run: run_stream_case);
    }
    mod datagrams {
        use super::*;
        base_scheduler_conformance::socket_datagram_tests!(run: run_datagram_case);
    }
}

#[test]
fn sockets_move_between_threads_and_compatible_scheduler_instances() {
    watchdog(|| {
        block_on(async {
            let first = scheduler();
            let second = scheduler();
            let (client, server) = socket::stream_pair(&first, SocketDomain::Ipv4).await;
            std::thread::scope(|scope| {
                let reader = scope.spawn(|| {
                    block_on(async {
                        let mut input = second.socket_stream_reader(&server).unwrap();
                        let mut received = Vec::new();
                        while received.len() < 3 {
                            let (result, buffer) = input
                                .read_owned(vec![0; 3 - received.len()], &Cancellation::never())
                                .await;
                            let count = result.unwrap();
                            assert!(count > 0);
                            received.extend_from_slice(&buffer[..count]);
                        }
                        received
                    })
                });
                let mut output = first.socket_stream_writer(&client).unwrap();
                let mut sent = 0;
                let mut buffer = b"abc".to_vec();
                while sent < 3 {
                    let (result, returned) =
                        block_on(output.write_owned(buffer.slice(sent..), &Cancellation::never()));
                    let count = result.unwrap();
                    assert!(count > 0);
                    sent += count;
                    buffer = returned.into_inner();
                }
                assert_eq!(reader.join().unwrap(), b"abc");
            });
            second.socket_close(client).await.unwrap();
            first.socket_close(server).await.unwrap();
            first.shutdown().await;
            second.shutdown().await;
        })
    });
}

#[test]
fn failed_writes_return_the_original_buffer() {
    watchdog(|| {
        block_on(async {
            let scheduler = scheduler();
            let socket = scheduler
                .socket_open(
                    SocketDomain::Ipv4,
                    SocketType::Stream,
                    None,
                    &Cancellation::never(),
                )
                .await
                .unwrap();
            assert!(scheduler.socket_stream_reader(&socket).is_ok());
            socket::write_error(&scheduler, &socket).await;
            scheduler.socket_close(socket).await.unwrap();
            scheduler.shutdown().await;
        })
    });
}

// Existing callers can keep the aggregate helpers while migrating to generated suites.
#[test]
fn aggregate_socket_helpers_remain_compatible() {
    run_stream(SocketDomain::Ipv4, async |scheduler, sender, receiver| {
        socket::stream(scheduler, sender, receiver).await;
    });
    run_stream(SocketDomain::Ipv4, async |scheduler, sender, receiver| {
        base_scheduler_conformance::socket_messages::stream(scheduler, sender, receiver).await;
    });
    run_datagram(SocketDomain::Ipv4, async |scheduler, sender, receiver| {
        base_scheduler_conformance::socket_messages::datagrams(scheduler, sender, receiver).await;
    });
}

#[test]
fn pooled_messages_use_the_explicit_native_scheduler() {
    watchdog(|| {
        let scheduler = scheduler();
        block_on(base_scheduler_conformance::socket_receiving::messages(
            &scheduler,
        ));
        block_on(scheduler.shutdown());
    });
}

#[test]
fn pooled_stream_uses_the_explicit_native_scheduler() {
    watchdog(|| {
        let scheduler = scheduler();
        block_on(base_scheduler_conformance::socket_receiving::stream_eof(
            &scheduler,
        ));
        block_on(base_scheduler_conformance::socket_receiving::stream_try_read(&scheduler));
        block_on(
            base_scheduler_conformance::socket_receiving::stream_try_read_vectored_spans_ranges(
                &scheduler,
            ),
        );
        block_on(scheduler.shutdown());
    });
}

#[test]
fn bound_socket_handles_reuse_storage() {
    run_stream(SocketDomain::Ipv4, async |scheduler, sender, receiver| {
        base_scheduler_conformance::socket_resources::stream(scheduler, sender, receiver).await;
    });
}

#[test]
fn long_gathers_write_a_prefix_within_the_vector_limit() {
    run_stream(SocketDomain::Ipv4, async |scheduler, sender, receiver| {
        base_scheduler_conformance::socket_stream_writing::long_gathers(
            scheduler, sender, receiver,
        )
        .await;
    });
}

#[test]
fn long_scatters_read_a_prefix_and_keep_readiness_after_filling_their_window() {
    run_stream(SocketDomain::Ipv4, async |scheduler, sender, receiver| {
        base_scheduler_conformance::socket_stream_writing::long_scatters(
            scheduler, sender, receiver,
        )
        .await;
    });
}

mod exclusive {
    use super::*;
    fn run_stream_case(
        test: impl AsyncFnOnce(&NativeScheduler, &NativeSocket, &NativeSocket) + Send + 'static,
    ) {
        run_stream_on(
            exclusive_scheduler,
            SocketDomain::Ipv4,
            Poller::Foreign,
            test,
        );
    }
    fn run_datagram_case(
        test: impl AsyncFnOnce(&NativeScheduler, &NativeSocket, &NativeSocket) + Send + 'static,
    ) {
        run_datagram_on(
            exclusive_scheduler,
            SocketDomain::Ipv4,
            Poller::Foreign,
            test,
        );
    }
    mod borrowed_scalar {
        use super::*;
        base_scheduler_conformance::socket_poll_tests!(run: run_stream_case);
    }
    mod scalar {
        use super::*;
        base_scheduler_conformance::socket_tests!(run: run_stream_case);
    }
    mod messages {
        use super::*;
        base_scheduler_conformance::socket_message_tests!(run: run_stream_case);
    }
    mod datagrams {
        use super::*;
        base_scheduler_conformance::socket_datagram_tests!(run: run_datagram_case);
    }
}
