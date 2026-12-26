// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// Helpers shared by the `iouring` suite and the separate `process_wait` target.

use base_scheduler_iouring::{IoUringOptions, IoUringSelector};
use std::{
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    sync::mpsc,
    time::Duration,
};

// Run `test` on its own thread, failing it if it hangs.
pub fn watchdog(test: impl FnOnce() + Send + 'static) {
    let (done, completion) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = done.send(catch_unwind(AssertUnwindSafe(test)));
    });
    if let Err(payload) = completion
        .recv_timeout(Duration::from_secs(20))
        .expect("test deadline exceeded")
    {
        resume_unwind(payload);
    }
}

// Run `test` on a fresh selector, with its driver on another thread, under the watchdog, shutting the selector down even if the test fails.
pub fn run(test: impl AsyncFnOnce(&IoUringSelector) + Send + 'static) {
    watchdog(move || {
        let (scheduler, driver) = IoUringSelector::new(IoUringOptions::default()).unwrap();
        let driver = std::thread::spawn(move || driver.run());
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            futures_lite::future::block_on(test(&scheduler))
        }));
        futures_lite::future::block_on(scheduler.shutdown());
        driver.join().unwrap().unwrap();
        if let Err(payload) = outcome {
            resume_unwind(payload);
        }
    });
}
