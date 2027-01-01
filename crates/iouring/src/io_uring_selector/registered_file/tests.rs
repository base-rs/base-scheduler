// Released under the MIT License.
// Copyright, 2027, by Samuel Williams.

use super::super::tests::{BEFORE_SYSCALL, Failures, file};
use super::*;
use futures_lite::future::block_on;

#[test]
fn a_lease_retired_while_it_is_prepared_releases_its_slot_before_reporting_closure() {
    for failure in [
        None,
        Some("fixed-file-register"),
        Some("fixed-file-release"),
    ] {
        let (selector, driver) = IoUringSelector::new(Default::default()).unwrap();
        let (_directory, native) = file(&selector);
        let controller = &selector.controllers[0];
        let lease = RegisteredFile::new(controller, &retain_file(&native));
        let _failures =
            Failures::new(failure.map(|failure| (failure, io::ErrorKind::PermissionDenied.into())));
        // Retire from inside registration, once the worker has claimed the lease but before it records the slot.
        let retiring = Arc::clone(&lease);
        BEFORE_SYSCALL.with(|hook| {
            *hook.borrow_mut() = Some((
                "fixed-file-register",
                Box::new(move || {
                    assert_eq!(retiring.index.load(Ordering::Relaxed), PREPARING);
                    retiring.retire();
                    assert!(!retiring.retirement.ready.load(Ordering::Acquire));
                }),
            ))
        });
        lease.prepare(&driver.reactor.as_ref().unwrap().ring.submitter());
        assert!(BEFORE_SYSCALL.with(|hook| hook.borrow().is_none()));
        assert_eq!(lease.index.load(Ordering::Relaxed), RETIRED);
        assert!(lease.index().is_none());
        let files = controller.files.lock().unwrap();
        match failure {
            None => {
                assert_eq!(files.free, [0]);
                drop(files);
                block_on(lease.closed()).unwrap();
                assert!(lease.released());
            }
            Some("fixed-file-register") => {
                assert_eq!(files.free, [0]);
                drop(files);
                block_on(lease.closed()).unwrap();
            }
            Some(_) => {
                // The kernel still holds the slot, so it is neither recycled nor reported released.
                assert!(files.free.is_empty());
                drop(files);
                assert_eq!(
                    block_on(lease.closed()).unwrap_err().kind(),
                    io::ErrorKind::PermissionDenied
                );
                assert!(!lease.released());
            }
        }
    }
}
