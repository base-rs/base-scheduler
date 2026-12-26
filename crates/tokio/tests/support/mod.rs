// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// Helpers shared by the `tokio` suite and the separate `process_wait` target.

use base_scheduler_tokio::TokioScheduler;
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

// Run `test` on a fresh current-thread runtime's scheduler under the watchdog, shutting the scheduler down even if the test fails.
// The suite uses it only for pipes, which are Unix-only.
#[cfg_attr(not(unix), allow(dead_code))]
pub fn run(test: impl AsyncFnOnce(&TokioScheduler) + Send + 'static) {
    watchdog(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let scheduler = TokioScheduler::new(runtime.handle().clone());
        let outcome = catch_unwind(AssertUnwindSafe(|| runtime.block_on(test(&scheduler))));
        runtime.block_on(scheduler.shutdown());
        if let Err(payload) = outcome {
            resume_unwind(payload);
        }
    });
}
