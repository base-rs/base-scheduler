// Released under the MIT License.
// Copyright, 2027, by Samuel Williams.

use super::super::tests::{BEFORE_FILE_CLAIM, BEFORE_SYSCALL, Failures, file};
use super::*;
use futures_lite::future::block_on;
use std::panic::{AssertUnwindSafe, catch_unwind};

fn before_syscall(name: &'static str, hook: impl FnOnce() + 'static) {
    BEFORE_SYSCALL.with(|slot| *slot.borrow_mut() = Some((name, Box::new(hook))));
}

fn files(controller: &Controller) -> std::sync::MutexGuard<'_, Files> {
    // A test that unwinds out of registration poisons the table.
    controller
        .files
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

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
        before_syscall("fixed-file-register", move || {
            assert_eq!(retiring.index.load(Ordering::Relaxed), PREPARING);
            retiring.retire();
            assert!(!retiring.retirement.ready.load(Ordering::Acquire));
        });
        lease.prepare(&driver.reactor.as_ref().unwrap().ring.submitter());
        assert!(BEFORE_SYSCALL.with(|hook| hook.borrow().is_none()));
        assert_eq!(lease.index.load(Ordering::Relaxed), RETIRED);
        assert!(lease.index().is_none());
        let files = files(controller);
        if failure == Some("fixed-file-release") {
            // The kernel still holds the slot, so it is neither recycled nor reported released.
            assert!(files.free.is_empty());
            drop(files);
            assert_eq!(
                block_on(lease.closed()).unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
            assert!(!lease.released());
        } else {
            // A registered slot was removed, and a failed registration returned its slot, before closure was reported.
            assert_eq!(files.free, [0]);
            drop(files);
            block_on(lease.closed()).unwrap();
            assert!(lease.released());
        }
    }
}

#[test]
fn a_lease_retired_before_it_is_claimed_is_never_registered() {
    let (selector, driver) = IoUringSelector::new(Default::default()).unwrap();
    let (_directory, native) = file(&selector);
    let controller = &selector.controllers[0];
    let lease = RegisteredFile::new(controller, &retain_file(&native));
    // Retire after the worker has seen the lease unregistered, but before it claims it.
    let retiring = Arc::clone(&lease);
    BEFORE_FILE_CLAIM.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            assert_eq!(retiring.index.load(Ordering::Relaxed), UNREGISTERED);
            retiring.retire();
        }))
    });
    lease.prepare(&driver.reactor.as_ref().unwrap().ring.submitter());
    assert!(BEFORE_FILE_CLAIM.with(|hook| hook.borrow().is_none()));
    assert_eq!(lease.index.load(Ordering::Relaxed), RETIRED);
    assert!(lease.index().is_none());
    let files = files(controller);
    assert_eq!(files.next, 0);
    assert!(files.free.is_empty());
    drop(files);
    block_on(lease.closed()).unwrap();
    assert!(lease.released());
}

#[test]
fn unwinding_out_of_registration_retires_the_lease_as_broken() {
    for retired in [false, true] {
        let (selector, driver) = IoUringSelector::new(Default::default()).unwrap();
        let (_directory, native) = file(&selector);
        let controller = &selector.controllers[0];
        let lease = RegisteredFile::new(controller, &retain_file(&native));
        let _failures = Failures::new([]);
        if retired {
            // A retirement during registration leaves removal to the worker, which unwinds out of it.
            let retiring = Arc::clone(&lease);
            before_syscall("fixed-file-register", move || {
                retiring.retire();
                before_syscall("fixed-file-release", || panic!("removal unwinds"));
            });
        } else {
            before_syscall("fixed-file-register", || panic!("registration unwinds"));
        }
        let ring = driver.reactor.as_ref().unwrap().ring.submitter();
        assert!(catch_unwind(AssertUnwindSafe(|| lease.prepare(&ring))).is_err());
        assert!(BEFORE_SYSCALL.with(|hook| hook.borrow().is_none()));
        assert_eq!(lease.index.load(Ordering::Relaxed), RETIRED);
        assert!(lease.index().is_none());
        // Whether the kernel holds the slot taken for the lease is unknown, so it is not recycled.
        let files = files(controller);
        assert_eq!(files.next, 1);
        assert!(files.free.is_empty());
        drop(files);
        // A later retirement publishes nothing further.
        lease.retire();
        assert_eq!(
            block_on(lease.closed()).unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
        assert!(!lease.released());
    }
}
