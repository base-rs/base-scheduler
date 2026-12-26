// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_scheduler_iouring::IoUringDriver;
use futures_lite::future::{block_on, poll_once};
use std::{
    future::Future,
    pin::pin,
    time::{Duration, Instant},
};

pub use crate::shared::{run, watchdog};

// Turn `driver` on this thread until `future` completes, failing if it hangs.
pub fn drive<F: Future>(driver: &mut IoUringDriver, future: F) -> F::Output {
    let mut future = pin!(future);
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(result) = block_on(poll_once(&mut future)) {
            return result;
        }
        assert!(Instant::now() < deadline, "operation did not progress");
        driver.turn(Some(Duration::from_millis(10))).unwrap();
    }
}
