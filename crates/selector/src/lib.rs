// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

#![doc = include_str!("../readme.md")]
#![deny(unsafe_op_in_unsafe_fn)]

// The lifecycle contracts an executor uses to drive a selector. They depend only on the standard library, so that executors and selectors for other targets can share them without the readiness implementation.
mod monitor_host;
mod selector;
mod selector_driver;
mod selector_worker;
pub use monitor_host::{MonitorHost, MonitorWait};
pub use selector::Selector;
pub use selector_driver::SelectorDriver;
pub use selector_worker::SelectorWorker;

/// Compile each item only with the `readiness` feature.
macro_rules! readiness {
    ($($item:item)*) => {
        $(
            #[cfg(feature = "readiness")]
            $item
        )*
    };
}

#[cfg(all(feature = "readiness", not(any(unix, windows))))]
compile_error!(
    "the readiness selector supports Unix and Windows; disable the `readiness` feature to use only the selector lifecycle traits"
);

readiness! {
    mod blocking_pool;
    // Shared with the io_uring backend; not a stable interface.
    mod blocking_task;
    mod buffer_pooling;
    mod coalescing;
    #[doc(hidden)]
    pub mod ecn;
    #[cfg(target_os = "linux")]
    mod file_extensions;
    mod file_io;
    mod native_file;
    mod native_socket;
    #[cfg(unix)]
    mod native_subscription;
    mod panic;
    #[cfg(any(windows, test))]
    mod read_shutdown;
    #[cfg(unix)]
    mod pipe_io;
    #[cfg(unix)]
    mod readiness_pipe_reader;
    #[cfg(unix)]
    mod readiness_pipe_writer;
    mod resolver;
    #[cfg(unix)]
    mod signal_service;
    mod socket_batch_io;
    mod socket_io;
    mod socket_operations;
    mod socket_options;
    mod system_address_info;
    mod system_addresses;
    mod system_file_metadata;
    #[cfg(test)]
    mod test_support;
    #[cfg(unix)]
    mod thread;

    pub use blocking_task::BlockingTask;
    pub use native_file::NativeFile;
    pub use native_socket::{NativeSocket, RegisteredSocket};
    #[cfg(unix)]
    pub use native_subscription::NativeSubscription;
    pub use system_address_info::SystemAddressInfo;
    pub use system_addresses::SystemAddresses;
    pub use system_file_metadata::SystemFileMetadata;

    #[cfg_attr(not(unix), path = "readiness_driver/fallback.rs")]
    mod readiness_driver;
    pub use readiness_driver::{ReadinessDriver, ReadinessWorker};

    mod readiness_selector;
    mod selector_options;
    pub use readiness_selector::ReadinessSelector;
    pub use selector_options::SelectorOptions;

    mod socket_receiving;

    mod file_state;
    mod readiness_file_reader;
    mod readiness_file_writer;
    pub use readiness_file_reader::ReadinessFileReader;
    pub use readiness_file_writer::ReadinessFileWriter;

    mod readiness_socket_stream_reader;

    mod readiness_socket_packet_batch_reader;

    mod readiness_socket_packet_batch_writer;

    mod readiness_socket_packet_reader;

    mod readiness_socket_packet_writer;

    mod readiness_socket_stream_writer;

    mod operation_state;

    mod interest;
    mod socket_message;
    use interest::Interest;
    use socket_message::SocketMessage;

    #[cfg(test)]
    mod bound_io_tests;

    mod process_io;
    mod process_wait;

    #[cfg(test)]
    #[test]
    #[ignore = "child fixture, invoked by process-wait conformance assertions"]
    fn process_child_fixture() {
        base_scheduler_conformance::process_wait::child();
    }
}
