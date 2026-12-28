// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Worker-owned Linux epoll. One worker owns each wait loop and result buffer.

use polling::{Event, PollMode};
use std::{
    io,
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    ptr,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};
mod syscalls;

pub(super) const INTERRUPT: usize = usize::MAX;
const BATCH: usize = 1024;
const READ: u32 =
    (libc::EPOLLIN | libc::EPOLLPRI | libc::EPOLLRDHUP | libc::EPOLLERR | libc::EPOLLHUP) as u32;
const WRITE: u32 = (libc::EPOLLOUT | libc::EPOLLERR | libc::EPOLLHUP) as u32;

pub(super) struct Poller {
    backend: Backend,
}
enum Backend {
    Native(NativePoller),
    Compatible(polling::Poller),
}
impl Poller {
    pub(super) fn new() -> io::Result<Self> {
        let backend = match NativePoller::try_new()? {
            Some(native) => Backend::Native(native),
            // Choose compatibility before exposing any socket registrations. polling retains its optional timerfd and pipe-notifier fallbacks.
            None => Backend::Compatible(syscalls::compatible_new()?),
        };
        Ok(Self { backend })
    }
    pub(super) fn supports_edge(&self) -> bool {
        match &self.backend {
            Backend::Native(_) => true,
            Backend::Compatible(poller) => poller.supports_edge(),
        }
    }
    /// The socket must remain owned until synchronous deletion succeeds or this poller stops.
    pub(super) unsafe fn add_with_mode(
        &self,
        socket: &socket2::Socket,
        event: Event,
        mode: PollMode,
    ) -> io::Result<()> {
        match &self.backend {
            Backend::Native(poller) => {
                debug_assert_eq!(mode, PollMode::Edge);
                poller.change(
                    libc::EPOLL_CTL_ADD,
                    socket.as_raw_fd(),
                    event.key,
                    flags(event) | libc::EPOLLET as u32,
                )
            }
            // SAFETY: The caller retains the socket through deletion or poller shutdown.
            Backend::Compatible(poller) => unsafe { poller.add_with_mode(socket, event, mode) },
        }
    }
    pub(super) fn delete(&self, socket: &socket2::Socket) -> io::Result<()> {
        match &self.backend {
            Backend::Native(poller) => poller.change(libc::EPOLL_CTL_DEL, socket.as_raw_fd(), 0, 0),
            Backend::Compatible(poller) => poller.delete(socket),
        }
    }
    pub(super) fn notify(&self) -> io::Result<()> {
        match &self.backend {
            Backend::Native(poller) => poller.notify(),
            Backend::Compatible(poller) => poller.notify(),
        }
    }
    pub(super) fn clear_notification(&self) -> io::Result<()> {
        match &self.backend {
            Backend::Native(poller) => poller.clear_notification(),
            Backend::Compatible(_) => {
                unreachable!("polling filters its notification token before dispatch")
            }
        }
    }
    pub(super) fn wait(&self, events: &mut Events, timeout: Option<Duration>) -> io::Result<usize> {
        match &self.backend {
            Backend::Native(poller) => poller.wait(&mut events.raw, timeout),
            Backend::Compatible(poller) => {
                let compatible = events.compatible.get_or_insert_with(polling::Events::new);
                compatible.clear();
                let count = syscalls::compatible_wait(poller, compatible, timeout)?;
                // Normalize only the compatibility path; the native worker dispatches directly from its kernel result vector.
                events
                    .raw
                    .extend(compatible.iter().map(|event| libc::epoll_event {
                        events: (u32::from(event.readable) * libc::EPOLLIN as u32)
                            | (u32::from(event.writable) * libc::EPOLLOUT as u32)
                            | (u32::from(event.is_priority()) * libc::EPOLLPRI as u32),
                        u64: event.key as u64,
                    }));
                Ok(count)
            }
        }
    }
}
fn flags(event: Event) -> u32 {
    let mut flags = 0;
    if event.readable {
        flags |= READ;
    }
    if event.writable {
        flags |= WRITE;
    }
    flags
}

struct NativePoller {
    queue: OwnedFd,
    interrupt: OwnedFd,
    // Whether timed waits still try `epoll_pwait2`, which takes their timeout to the nanosecond. The first wait it refuses clears this for good, so each worker's poller makes at most one refused call.
    precise: AtomicBool,
}
impl NativePoller {
    fn try_new() -> io::Result<Option<Self>> {
        // SAFETY: The calls create new descriptors with no borrowed storage.
        let queue = owned(unsafe { syscalls::epoll_create1(libc::EPOLL_CLOEXEC) })?;
        let Ok(interrupt) =
            owned(unsafe { syscalls::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) })
        else {
            return Ok(None);
        };
        let poller = Self {
            queue,
            interrupt,
            precise: AtomicBool::new(true),
        };
        poller.change(
            libc::EPOLL_CTL_ADD,
            poller.interrupt.as_raw_fd(),
            INTERRUPT,
            libc::EPOLLIN as u32,
        )?;
        Ok(Some(poller))
    }
    fn change(&self, operation: i32, descriptor: i32, key: usize, flags: u32) -> io::Result<()> {
        let mut event = libc::epoll_event {
            events: flags,
            u64: key as u64,
        };
        loop {
            // SAFETY: Descriptor owners and event storage live through this synchronous call.
            let result = unsafe {
                syscalls::epoll_ctl(self.queue.as_raw_fd(), operation, descriptor, &mut event)
            };
            if result >= 0 {
                return Ok(());
            }
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(error);
            }
        }
    }
    fn notify(&self) -> io::Result<()> {
        let value = 1u64;
        loop {
            // SAFETY: eventfd synchronously borrows exactly eight initialized bytes.
            let result = unsafe {
                syscalls::write(self.interrupt.as_raw_fd(), (&value as *const u64).cast(), 8)
            };
            if result >= 0 {
                return Ok(());
            }
            let error = io::Error::last_os_error();
            match error.kind() {
                io::ErrorKind::Interrupted => continue,
                // A saturated eventfd is already readable and retains the wake.
                io::ErrorKind::WouldBlock => return Ok(()),
                _ => return Err(error),
            }
        }
    }
    fn clear_notification(&self) -> io::Result<()> {
        let mut value = 0u64;
        loop {
            // SAFETY: The result has room for eventfd's eight-byte counter.
            let result = unsafe {
                syscalls::read(
                    self.interrupt.as_raw_fd(),
                    (&mut value as *mut u64).cast(),
                    8,
                )
            };
            if result >= 0 {
                return Ok(());
            }
            let error = io::Error::last_os_error();
            match error.kind() {
                io::ErrorKind::Interrupted => continue,
                io::ErrorKind::WouldBlock => return Ok(()),
                _ => return Err(error),
            }
        }
    }
    fn wait(
        &self,
        events: &mut Vec<libc::epoll_event>,
        timeout: Option<Duration>,
    ) -> io::Result<usize> {
        events.reserve(BATCH);
        let length = events.len();
        // SAFETY: The reservation leaves BATCH entries of spare capacity after the retained prefix.
        let output = unsafe { events.as_mut_ptr().add(length) };
        let queue = self.queue.as_raw_fd();
        let precise = timeout.filter(|duration| {
            !duration.is_zero() && self.precise.load(Ordering::Relaxed)
        });
        if let Some(duration) = precise {
            let timeout = timespec(duration);
            // SAFETY: epoll writes only into the BATCH spare entries, and borrows the timeout only for this synchronous call.
            let count = unsafe { syscalls::epoll_pwait2(queue, output, BATCH as i32, &timeout) };
            // Linux before 5.11 has no `epoll_pwait2` (ENOSYS), and a seccomp filter older than it refuses it with the error it was given, such as EPERM in older container runtime profiles. Any failure but an interruption turns to `epoll_pwait`, which fails in its turn if the queue itself is at fault.
            let refused = count < 0 && io::Error::last_os_error().kind() != io::ErrorKind::Interrupted;
            if !refused {
                return finish(events, length, count);
            }
            self.precise.store(false, Ordering::Relaxed);
        }
        let timeout = timeout.map_or(-1, whole_milliseconds);
        // SAFETY: As above. The null signal mask preserves the worker's existing mask.
        let count =
            unsafe { syscalls::epoll_pwait(queue, output, BATCH as i32, timeout, ptr::null()) };
        finish(events, length, count)
    }
}
// Seconds past `i64::MAX` clamp to it, and the kernel saturates the deadline they give rather than refusing it.
fn timespec(duration: Duration) -> syscalls::KernelTimespec {
    syscalls::KernelTimespec {
        tv_sec: duration.as_secs().min(i64::MAX as u64) as i64,
        tv_nsec: duration.subsec_nanos().into(),
    }
}
// Round a timed wait up to whole milliseconds, so that it ends less than a millisecond, plus the timer's slack, after its deadline, but never before it. Rounding down would end waits early, and each wait for a remainder under a millisecond would be zero, spinning until the deadline. Only a deadline already reached waits zero. A wait longer than `i32::MAX` milliseconds, about 24.8 days, ends early, and the caller waits again.
fn whole_milliseconds(duration: Duration) -> i32 {
    let milliseconds = duration
        .as_secs()
        .saturating_mul(1_000)
        .saturating_add(duration.subsec_nanos().div_ceil(1_000_000).into());
    milliseconds.min(i32::MAX as u64) as i32
}
fn finish(events: &mut Vec<libc::epoll_event>, length: usize, count: i32) -> io::Result<usize> {
    if count < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: Only the returned prefix of the spare capacity was initialized by the synchronous wait; errors leave the existing prefix unchanged.
    unsafe { events.set_len(length + count as usize) };
    Ok(count as usize)
}
fn owned(descriptor: i32) -> io::Result<OwnedFd> {
    if descriptor < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: The caller transfers sole ownership of a newly created descriptor.
    Ok(unsafe { OwnedFd::from_raw_fd(descriptor) })
}

pub(super) struct Events {
    raw: Vec<libc::epoll_event>,
    compatible: Option<polling::Events>,
}
impl Events {
    pub(super) fn new() -> Self {
        Self {
            raw: Vec::with_capacity(BATCH),
            compatible: None,
        }
    }
    pub(super) fn clear(&mut self) {
        self.raw.clear();
    }
    pub(super) fn iter(&self) -> impl Iterator<Item = Event> + '_ {
        // Interrupts are drained during the same dispatch pass, before pointer decoding.
        self.raw.iter().map(|raw| {
            let mut event = Event::new(
                raw.u64 as usize,
                raw.events & READ != 0,
                raw.events & WRITE != 0,
            );
            event.set_priority(raw.events & libc::EPOLLPRI as u32 != 0);
            // The compatibility backend does not expose directional EOF;
            // inhibit short-read clearing there rather than lose closure.
            event.set_interrupt(
                self.compatible.is_some()
                    || raw.events & (libc::EPOLLHUP | libc::EPOLLRDHUP) as u32 != 0,
            );
            event
        })
    }
}

#[cfg(test)]
mod tests;
