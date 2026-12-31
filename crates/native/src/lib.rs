// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

#![doc = include_str!("../readme.md")]
#![deny(unsafe_op_in_unsafe_fn)]

mod counter;
mod monitor;
mod native_executor_options;
#[cfg(feature = "readiness")]
mod native_options;
mod native_scheduler;
mod native_task;
mod panic;
#[cfg(feature = "diagnostics")]
mod rescue_statistics;
mod selector_operations;
mod spin_lock;
mod sync;
mod task_placement;
mod task_service;
// The unit tests run on the default selector, which a loom build leaves out; it runs only the models in `worker/loom.rs`.
#[cfg(all(test, not(loom)))]
mod test_support;
mod thread;
mod worker;
mod worker_timers;

#[cfg(all(feature = "readiness", unix))]
pub use base_scheduler_selector::NativeSubscription;
#[cfg(feature = "readiness")]
pub use base_scheduler_selector::{
    BlockingTask, NativeFile, NativeSocket, ReadinessSelector, SelectorOptions, SystemAddressInfo,
    SystemAddresses, SystemFileMetadata,
};
pub use base_scheduler_selector::{
    MonitorHost, MonitorWait, Selector, SelectorDriver, SelectorWorker,
};
pub use native_executor_options::NativeExecutorOptions;
#[cfg(feature = "readiness")]
pub use native_options::NativeOptions;
pub use native_scheduler::NativeScheduler;
pub use native_task::{NativeScopedTask, NativeTask};
#[cfg(feature = "diagnostics")]
pub use rescue_statistics::RescueStatistics;
pub use task_placement::TaskPlacement;

pub use worker_timers::NativeTimer;
