// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

/// Generate blocking-admission tests. The runner supplies a reference to a fresh `blocking::BlockingFixture`.
///
/// Invoke inside a dedicated module. Each generated test calls the runner once with an async closure; the runner must create a fresh isolated fixture, await the closure, perform cleanup, enforce a deadline, and propagate panics. Async closures require Rust 1.85 or later.
#[macro_export]
macro_rules! blocking_admission_tests {
    (run: $run:path $(,)?) => {
        $crate::__conformance_test_cases! { $run;
            waiting_admission_is_cancellable => |fixture| {
                $crate::blocking::waiting_admission_is_cancellable(fixture).await;
            },
            waiting_admission_starts_after_an_operation_finishes => |fixture| {
                $crate::blocking::waiting_admission_starts_after_an_operation_finishes(fixture).await;
            },
            waiting_admissions_start_in_order => |fixture| {
                $crate::blocking::waiting_admissions_start_in_order(fixture).await;
            },
            cancelled_and_dropped_waiters_leave_the_line => |fixture| {
                $crate::blocking::cancelled_and_dropped_waiters_leave_the_line(fixture).await;
            },
            cancelling_after_the_start_returns_the_handle => |fixture| {
                $crate::blocking::cancelling_after_the_start_returns_the_handle(fixture).await;
            },
            dropping_the_admission_after_the_start_never_interrupts => |fixture| {
                $crate::blocking::dropping_the_admission_after_the_start_never_interrupts(fixture).await;
            },
            a_waiting_operation_can_wait_for_its_caller => |fixture| {
                $crate::blocking::a_waiting_operation_can_wait_for_its_caller(fixture).await;
            },
        }
    };
}
