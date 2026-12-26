// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// The io_uring selector, alone and composed with Native: conformance, bound I/O, resource options, shared pools, pipes and packet ECN.
#![cfg(target_os = "linux")]

mod bound_io;
mod conformance;
mod packet_ecn;
mod pipe;
mod resource_options;
mod shared_pools;
// Helpers shared with the separate `process_wait` target, which `support` re-exports.
#[path = "../support/mod.rs"]
mod shared;
mod support;
