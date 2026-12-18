// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_scheduler::Blocking;

/// Backend fixture for deterministic admission tests. Exclusive fixture ownership is required while these assertions run.
pub trait BlockingFixture {
    /// Service being tested.
    type Scheduler: Blocking;
    /// Holding every worker keeps as many blocking operations running as the backend admits. Dropping the guard releases them even during unwinding.
    type Guard;
    fn scheduler(&self) -> &Self::Scheduler;
    /// Hold every worker at an execution boundary, with as many blocking operations running as the backend admits, so that a further submission waits in admission. The fixture's backend admits one blocking operation at a time, so the order in which waiting operations run is the order in which they were admitted.
    fn hold_workers(&self) -> impl std::future::Future<Output = Self::Guard>;
}
