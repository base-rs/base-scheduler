// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// The bounded queue between tasks: ordering, bounds, backpressure, closing,
// cancellation, wakes, the cooperative budget, and allocation.

mod queue;
// This module measures allocations with `allocation-counter`, whose global allocator Miri would otherwise run every test under.
#[cfg(not(miri))]
mod queue_allocations;
mod support;
