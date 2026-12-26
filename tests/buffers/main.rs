// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// Owned buffers, I/O vectors, buffer pools and their leases, and received messages.

mod buffer_lease;
mod buffer_pool;
mod buffers;
// Miri runs only this suite's lease and pool tests. These modules measure allocations with `allocation-counter`, whose global allocator Miri would otherwise run every test under.
#[cfg(not(miri))]
mod io_vectors;
#[cfg(not(miri))]
mod message_buffers;
mod pool_contention;
mod socket_receive_message;
mod support;
