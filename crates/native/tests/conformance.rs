// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_scheduler::{
    Blocking, Cancellation, FileClose, FileMetadata, FileOpen, FileOptions, FileStat,
};
use base_scheduler_conformance::{blocking, file};
use base_scheduler_native::{NativeOptions, NativeScheduler};
use futures_lite::future::block_on;
use std::{sync::mpsc, time::Duration};

fn run(test: impl FnOnce() + Send + 'static) {
    let (done, completion) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = done.send(std::panic::catch_unwind(std::panic::AssertUnwindSafe(test)));
    });
    if let Err(payload) = completion
        .recv_timeout(Duration::from_secs(20))
        .expect("conformance test deadline exceeded")
    {
        std::panic::resume_unwind(payload);
    }
}

struct FileFixture {
    scheduler: NativeScheduler,
    directory: tempfile::TempDir,
    path: std::path::PathBuf,
}
impl base_scheduler_conformance::FileTestFixture for FileFixture {
    type Scheduler = NativeScheduler;
    fn scheduler(&self) -> &NativeScheduler {
        &self.scheduler
    }
    fn path(&self) -> &std::path::Path {
        &self.path
    }
    fn assert_absent(&self) {
        assert!(!self.path.exists());
    }
    fn assert_contents(&self, expected: &[u8]) {
        assert_eq!(std::fs::read(&self.path).unwrap(), expected);
    }
}
fn run_file(test: impl AsyncFnOnce(&FileFixture) + Send + 'static) {
    run(move || {
        let directory = tempfile::tempdir().unwrap();
        let fixture = FileFixture {
            scheduler: NativeScheduler::with_options(NativeOptions {
                worker_count: 1,
                ..Default::default()
            })
            .unwrap(),
            path: directory.path().join("file"),
            directory,
        };
        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| block_on(test(&fixture))));
        block_on(fixture.scheduler.shutdown());
        // Keep the temporary directory until every accepted operation has retired, including after a failed assertion.
        drop(fixture.directory);
        if let Err(payload) = result {
            std::panic::resume_unwind(payload);
        }
    });
}
mod files {
    use super::*;
    use base_scheduler_conformance as conformance;
    // Public macros must resolve support paths even when a caller shadows `std`.
    mod std {}
    conformance::file_tests!(run: run_file);
    conformance::file_resource_tests!(run: run_file);
    conformance::file_submission_tests!(run: run_file);
}

#[test]
fn files_move_between_threads_and_compatible_scheduler_instances() {
    run(|| {
        block_on(async {
            let first = NativeScheduler::with_options(NativeOptions {
                worker_count: 1,
                ..Default::default()
            })
            .unwrap();
            let second = NativeScheduler::with_options(NativeOptions {
                worker_count: 1,
                blocking_operation_count_limit: 1,
                ..Default::default()
            })
            .unwrap();
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("file");
            std::fs::write(&path, b"abcdef").unwrap();
            let file = first
                .file_open(&path, FileOptions::READ, &Cancellation::never())
                .await
                .unwrap();
            std::thread::scope(|scope| {
                scope
                    .spawn(|| block_on(file::read(&second, &file, b"abcdef")))
                    .join()
                    .unwrap();
            });
            let metadata = second
                .file_stat(&file, &Cancellation::never())
                .await
                .unwrap();
            assert_eq!(metadata.size(), Some(6));
            second.file_close(file).await.unwrap();
            first.shutdown().await;
            second.shutdown().await;
        })
    });
}

#[cfg(unix)]
#[test]
fn unix_positioned_operations_preserve_the_shared_cursor() {
    use base_scheduler::FileSeek;
    use std::io::SeekFrom;

    block_on(async {
        let scheduler = NativeScheduler::with_options(NativeOptions {
            worker_count: 1,
            ..Default::default()
        })
        .unwrap();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("file");
        std::fs::write(&path, b"abcdef").unwrap();
        let file = scheduler
            .file_open(
                &path,
                FileOptions {
                    write: true,
                    ..FileOptions::READ
                },
                &Cancellation::never(),
            )
            .await
            .unwrap();
        scheduler
            .file_seek(&file, SeekFrom::Start(3), &Cancellation::never())
            .await
            .unwrap();
        file::read_at(&scheduler, &file, 0, b"abcdef").await;
        file::write_at(&scheduler, &file, 0, b"ABC").await;
        assert_eq!(std::fs::read(&path).unwrap(), b"ABCdef");
        assert_eq!(
            scheduler
                .file_seek(&file, SeekFrom::Current(0), &Cancellation::never())
                .await
                .unwrap(),
            3
        );
        scheduler.file_close(file).await.unwrap();
        scheduler.shutdown().await;
    });
}

struct AdmissionFixture(NativeScheduler);
/// Releases the held operation when dropped and waits for it to finish, so that the next hold finds a thread free: a call that waits in line may return only once its operation finishes, which would never happen for an operation that waits for its caller.
struct Hold {
    release: Option<mpsc::Sender<()>>,
    finished: mpsc::Receiver<()>,
    _handle: base_scheduler_native::BlockingTask<()>,
}
impl Drop for Hold {
    fn drop(&mut self) {
        let _ = self.release.take().unwrap().send(());
        let _ = self.finished.recv_timeout(Duration::from_secs(10));
    }
}
impl blocking::BlockingFixture for AdmissionFixture {
    type Scheduler = NativeScheduler;
    type Guard = Hold;
    fn scheduler(&self) -> &Self::Scheduler {
        &self.0
    }
    async fn hold_workers(&self) -> Hold {
        let (started, start) = futures_channel::oneshot::channel();
        let (release, released) = mpsc::channel();
        let (finish, finished) = mpsc::channel();
        let handle = self
            .0
            .spawn_blocking(
                move || {
                    started.send(()).unwrap();
                    released.recv_timeout(Duration::from_secs(10)).unwrap();
                    let _ = finish.send(());
                },
                &Cancellation::never(),
            )
            .await
            .unwrap();
        start.await.unwrap();
        Hold {
            release: Some(release),
            finished,
            _handle: handle,
        }
    }
}

fn run_blocking(test: impl AsyncFnOnce(&NativeScheduler) + Send + 'static) {
    run(move || {
        let scheduler = NativeScheduler::with_options(NativeOptions {
            worker_count: 1,
            ..Default::default()
        })
        .unwrap();
        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| block_on(test(&scheduler))));
        block_on(scheduler.shutdown());
        if let Err(payload) = result {
            std::panic::resume_unwind(payload);
        }
    });
}
fn run_admission(test: impl AsyncFnOnce(&AdmissionFixture) + Send + 'static) {
    run(move || {
        let fixture = AdmissionFixture(
            NativeScheduler::with_options(NativeOptions {
                worker_count: 1,
                blocking_operation_count_limit: 1,
                ..Default::default()
            })
            .unwrap(),
        );
        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| block_on(test(&fixture))));
        block_on(fixture.0.shutdown());
        if let Err(payload) = result {
            std::panic::resume_unwind(payload);
        }
    });
}
mod blocking_work {
    use super::*;
    base_scheduler_conformance::blocking_tests!(run: run_blocking);
}
mod blocking_admission {
    use super::*;
    base_scheduler_conformance::blocking_admission_tests!(run: run_admission);
}

#[derive(Clone, Copy)]
enum AdmissionFault {
    IgnoreBound,
    AdmitOnCancellation,
}
struct IncorrectAdmission {
    native: NativeScheduler,
    fault: AdmissionFault,
}
impl Blocking for IncorrectAdmission {
    type Handle<T>
        = std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<T, base_scheduler::TaskError>> + Send>,
    >
    where
        T: Send + 'static;
    async fn spawn_blocking<F, T>(
        &self,
        operation: F,
        cancellation: &Cancellation,
    ) -> Result<Self::Handle<T>, base_scheduler::BlockingError>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        // Run the operation on the calling thread, at once or once cancelled, rather than waiting in admission.
        if matches!(self.fault, AdmissionFault::AdmitOnCancellation) {
            cancellation.cancelled().await;
        }
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(operation))
            .map_err(base_scheduler::TaskError::Panicked);
        Ok(Box::pin(std::future::ready(result)))
    }
}
struct IncorrectFixture(IncorrectAdmission);
impl blocking::BlockingFixture for IncorrectFixture {
    type Scheduler = IncorrectAdmission;
    type Guard = Hold;
    fn scheduler(&self) -> &IncorrectAdmission {
        &self.0
    }
    async fn hold_workers(&self) -> Hold {
        let (started, start) = futures_channel::oneshot::channel();
        let (release, released) = mpsc::channel();
        let (finish, finished) = mpsc::channel();
        let handle = self
            .0
            .native
            .spawn_blocking(
                move || {
                    started.send(()).unwrap();
                    released.recv_timeout(Duration::from_secs(10)).unwrap();
                    let _ = finish.send(());
                },
                &Cancellation::never(),
            )
            .await
            .unwrap();
        start.await.unwrap();
        Hold {
            release: Some(release),
            finished,
            _handle: handle,
        }
    }
}
#[test]
fn admission_conformance_accepts_native_as_one_suite() {
    run_admission(async |fixture| blocking::admission(fixture).await);
}

#[test]
fn admission_conformance_rejects_ignored_bounds_and_cancellation() {
    for fault in [
        AdmissionFault::IgnoreBound,
        AdmissionFault::AdmitOnCancellation,
    ] {
        let fixture = IncorrectFixture(IncorrectAdmission {
            native: NativeScheduler::with_options(NativeOptions {
                worker_count: 1,
                blocking_operation_count_limit: 1,
                ..Default::default()
            })
            .unwrap(),
            fault,
        });
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            block_on(blocking::admission(&fixture))
        }));
        block_on(fixture.0.native.shutdown());
        assert!(result.is_err(), "conformance accepted an incorrect backend");
    }
}
