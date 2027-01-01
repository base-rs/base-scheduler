// Released under the MIT License.
// Copyright, 2026-2027, by Samuel Williams.

use super::*;
use std::sync::{Mutex, atomic::AtomicU32};

// A lease's index is a fixed-file slot below `PREPARING`, or one of these states.
const UNREGISTERED: u32 = u32::MAX;
const FALLBACK: u32 = u32::MAX - 1;
const RETIRED: u32 = u32::MAX - 2;
const PREPARING: u32 = u32::MAX - 3;

// Only the owning worker accesses this table, under its controller's cold-path lock. Slots are recycled after the kernel removes their registered file.
pub(super) struct Files {
    capacity: u32,
    initialized: bool,
    disabled: bool,
    next: u32,
    free: Vec<u32>,
}

impl Files {
    pub fn new(capacity: u32) -> Self {
        Self {
            capacity: capacity.min(PREPARING),
            initialized: false,
            disabled: capacity == 0,
            next: 0,
            free: Vec::new(),
        }
    }

    fn insert(&mut self, ring: &io_uring::Submitter<'_>, file: &StdFile) -> Option<u32> {
        if self.disabled {
            return None;
        }
        if !self.initialized {
            if syscall("fixed-file-table", || {
                ring.register_files_sparse(self.capacity)
            })
            .is_err()
            {
                self.disabled = true;
                return None;
            }
            self.initialized = true;
        }
        let index = self.free.pop().or_else(|| {
            if self.next == self.capacity {
                None
            } else {
                let index = self.next;
                self.next += 1;
                Some(index)
            }
        })?;
        if syscall("fixed-file-register", || {
            ring.register_files_update(index, &[file.as_raw_fd()])
        })
        .is_err()
        {
            self.free.push(index);
            return None;
        }
        Some(index)
    }

    pub fn remove(&mut self, ring: &io_uring::Submitter<'_>, index: u32) -> io::Result<()> {
        syscall("fixed-file-release", || {
            ring.register_files_update(index, &[-1])
        })?;
        self.free.push(index);
        Ok(())
    }
}

// The monitor and its current request share this lease. The file remains retained through queued release; no request can use a slot after release begins.
pub(super) struct RegisteredFile {
    pub file: Arc<StdFile>,
    controller: Arc<Controller>,
    index: AtomicU32,
    retirement: Arc<Retirement>,
}

impl RegisteredFile {
    pub fn new(controller: &Arc<Controller>, file: &Arc<StdFile>) -> Arc<Self> {
        Arc::new(Self {
            file: Arc::clone(file),
            controller: Arc::clone(controller),
            index: AtomicU32::new(UNREGISTERED),
            retirement: Arc::new(Retirement {
                result: Mutex::new(None),
                ready: AtomicBool::new(false),
                finished: CompletionEvent::new(),
            }),
        })
    }

    // Each submission calls this, so a prepared lease costs one relaxed load. Installation and `retire` settle the lease against each other through read-modify-writes of `index`, whose single modification order decides which of them releases it, whichever order they come in. A lease retired while `PREPARING` is left to this worker, which removes the slot it registered under the same table lock, so the slot is not leaked, and only then publishes retirement, so `closed` never reports success while the kernel still holds the file. Retiring a lease while an accepted request uses it is a different matter, which the monitor orders: it retires a lease only after the request using it has finished, since a turn can leave that request's entry staged and the next turn processes releases before submitting it, so the entry's fixed-file index could otherwise name a removed or reused slot.
    pub fn prepare(&self, ring: &io_uring::Submitter<'_>) {
        if self.index.load(Ordering::Relaxed) == UNREGISTERED {
            #[cfg(test)]
            super::tests::before_file_claim();
            let mut files = self.controller.files.lock().unwrap();
            if self
                .index
                .compare_exchange(
                    UNREGISTERED,
                    PREPARING,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                )
                .is_ok()
            {
                let registering = Registering(self);
                let index = files.insert(ring, &self.file).unwrap_or(FALLBACK);
                if self
                    .index
                    .compare_exchange(PREPARING, index, Ordering::Relaxed, Ordering::Relaxed)
                    .is_err()
                {
                    let result = if index == FALLBACK {
                        Ok(())
                    } else {
                        files.remove(ring, index)
                    };
                    drop(files);
                    std::mem::forget(registering);
                    self.retirement.publish(result);
                } else {
                    std::mem::forget(registering);
                }
            }
        }
    }

    pub fn index(&self) -> Option<types::Fixed> {
        let index = self.index.load(Ordering::Relaxed);
        (index < PREPARING).then_some(types::Fixed(index))
    }

    pub fn retire(&self) {
        match self.index.swap(RETIRED, Ordering::Relaxed) {
            // The preparing worker publishes retirement once it has removed any slot it registered.
            RETIRED | PREPARING => {}
            UNREGISTERED | FALLBACK => self.retirement.publish(Ok(())),
            index => {
                let _ = self.controller.send(Command::FileRelease(Release {
                    index,
                    file: Some(Arc::clone(&self.file)),
                    retirement: Some(Arc::clone(&self.retirement)),
                }));
            }
        }
    }

    pub fn released(&self) -> bool {
        self.retirement.ready.load(Ordering::Acquire)
            && self
                .retirement
                .result
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(Result::is_ok)
    }

    pub async fn closed(&self) -> io::Result<()> {
        loop {
            event_listener::listener!(self.retirement.finished => listener);
            if let Some(result) = self.retirement.result.lock().unwrap().as_ref() {
                return result.as_ref().copied().map_err(|error| {
                    error
                        .raw_os_error()
                        .map(io::Error::from_raw_os_error)
                        .unwrap_or_else(|| io::Error::new(error.kind(), error.to_string()))
                });
            }
            listener.await;
        }
    }
}

impl Drop for RegisteredFile {
    fn drop(&mut self) {
        self.retire();
    }
}

// Unwinding out of registration would otherwise leave the lease `PREPARING`, which no retirement publishes, so `closed` would never return. Retire it instead, with its slot's fate unknown, as a vanished driver's release is reported.
struct Registering<'a>(&'a RegisteredFile);
impl Drop for Registering<'_> {
    fn drop(&mut self) {
        self.0.index.store(RETIRED, Ordering::Relaxed);
        self.0
            .retirement
            .publish(Err(io::ErrorKind::BrokenPipe.into()));
    }
}

struct Retirement {
    result: Mutex<Option<io::Result<()>>>,
    ready: AtomicBool,
    finished: CompletionEvent,
}
impl Retirement {
    fn publish(&self, result: io::Result<()>) {
        *self.result.lock().unwrap() = Some(result);
        self.ready.store(true, Ordering::Release);
        self.finished.notify(usize::MAX);
    }
}

pub(crate) struct Release {
    index: u32,
    file: Option<Arc<StdFile>>,
    retirement: Option<Arc<Retirement>>,
}
impl Release {
    pub(super) fn finish(mut self, ring: &io_uring::Submitter<'_>, controller: &Controller) {
        let result = controller.files.lock().unwrap().remove(ring, self.index);
        drop(self.file.take());
        self.retirement.take().unwrap().publish(result);
    }
}
impl Drop for Release {
    fn drop(&mut self) {
        drop(self.file.take());
        if let Some(retirement) = self.retirement.take() {
            retirement.publish(Err(io::ErrorKind::BrokenPipe.into()));
        }
    }
}

#[cfg(test)]
mod tests;
