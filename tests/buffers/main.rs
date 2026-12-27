// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// Owned buffers, I/O vectors, buffer pools and their pooled buffers, and received messages.

mod buffer_pool;
mod buffers;
// Miri runs only this suite's pooled-buffer and pool tests. These modules measure allocations with `allocation-counter`, whose global allocator Miri would otherwise run every test under.
#[cfg(not(miri))]
mod io_vectors;
#[cfg(not(miri))]
mod message_buffers;
mod pool_contention;
mod pooled_buffer;
mod socket_receive_message;
mod support;
