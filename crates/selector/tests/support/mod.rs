// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// Helpers shared by the `selector` suite and the separate `process_wait` target.

use base_scheduler_selector::ReadinessSelector;
use std::{
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    sync::mpsc,
    time::Duration,
};

// Run `test` on a fresh selector on its own thread, shutting the selector down even if the test fails, and failing if it hangs.
// The suite uses it only for pipes, which are Unix-only.
#[cfg_attr(not(unix), allow(dead_code))]
pub fn run(test: impl AsyncFnOnce(&ReadinessSelector) + Send + 'static) {
    let (done, completion) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = done.send(catch_unwind(AssertUnwindSafe(|| {
            let scheduler = ReadinessSelector::new().unwrap();
            let outcome = catch_unwind(AssertUnwindSafe(|| {
                futures_lite::future::block_on(test(&scheduler))
            }));
            futures_lite::future::block_on(scheduler.shutdown());
            if let Err(payload) = outcome {
                resume_unwind(payload);
            }
        })));
    });
    if let Err(payload) = completion
        .recv_timeout(Duration::from_secs(20))
        .expect("test deadline exceeded")
    {
        resume_unwind(payload);
    }
}
