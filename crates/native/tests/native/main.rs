// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// The Native scheduler: conformance, sockets, pipes, packet batching, packet ECN, worker readiness, selector composition and its public capabilities.

mod conformance;
mod owned_socket_handles;
mod packet_batching;
mod packet_ecn;
mod pipe;
mod public_capabilities;
mod selector;
mod sockets;
#[path = "../support/mod.rs"]
mod support;
mod worker_readiness;
