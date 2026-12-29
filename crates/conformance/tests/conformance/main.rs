// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// The conformance assertions, run against controlled implementations that pass them and implementations with deliberate faults that they must reject.

mod address_resolution;
mod clock;
mod file_extensions;
mod packet_batching;
mod packet_ecn;
mod rejection;
mod reporting;
mod signals;
mod socket_extensions;
mod socket_io;
mod socket_model;
mod socket_poll;
mod spawn;
#[path = "../support/mod.rs"]
mod support;
