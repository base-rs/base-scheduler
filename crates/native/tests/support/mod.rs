// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// Helpers shared by the `native` suite and the separate `process_wait` target.

use base_scheduler_native::{NativeOptions, NativeScheduler};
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

// Run `test` on a fresh one-worker scheduler under the watchdog, shutting the scheduler down even if the test fails.
// The suite uses it only for pipes, which are Unix-only.
#[cfg_attr(not(unix), allow(dead_code))]
pub fn run(test: impl AsyncFnOnce(&NativeScheduler) + Send + 'static) {
    watchdog(move || {
        let scheduler = NativeScheduler::with_options(NativeOptions {
            worker_count: 1,
            ..Default::default()
        })
        .unwrap();
        let outcome = catch_unwind(AssertUnwindSafe(|| scheduler.block_on(test(&scheduler))));
        futures_lite::future::block_on(scheduler.shutdown());
        if let Err(payload) = outcome {
            resume_unwind(payload);
        }
    });
}
