// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// Cancellation signals, graceful stops and deadlines, timeouts, clocks and notification.

mod cancellation;
// Miri runs only this suite's wake tests. This module measures allocations with `allocation-counter`, whose global allocator Miri would otherwise run every test under.
#[cfg(not(miri))]
mod cancellation_allocations;
mod cancellation_wakes;
mod clock;
mod graceful_cancellation;
mod notify;
mod support;
mod timeouts;
