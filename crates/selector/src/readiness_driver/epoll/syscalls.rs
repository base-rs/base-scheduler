// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Production calls libc directly. Tests inject only selected native operations on their own thread.

#[cfg(all(target_os = "android", not(test)))]
pub(super) use android::epoll_pwait;
#[cfg(all(target_os = "linux", not(test)))]
pub(super) use libc::epoll_pwait;
#[cfg(not(test))]
pub(super) use libc::{epoll_create1, epoll_ctl, eventfd, read, write};
#[cfg(not(test))]
pub(super) use precise::epoll_pwait2;

/// The kernel's `struct __kernel_timespec`, whose fields are 64 bits on every architecture, unlike a 32-bit target's `libc::timespec`.
#[repr(C)]
pub(super) struct KernelTimespec {
    pub(super) tv_sec: i64,
    pub(super) tv_nsec: i64,
}

mod precise {
    use super::KernelTimespec;

    /// Linux 5.11's `epoll_pwait2`, through the system call itself, since glibc wraps it only from 2.35. The null signal mask preserves the caller's, and makes the kernel ignore the mask's size.
    pub(crate) unsafe fn epoll_pwait2(
        queue: libc::c_int,
        events: *mut libc::epoll_event,
        capacity: libc::c_int,
        timeout: *const KernelTimespec,
    ) -> libc::c_int {
        #[cfg(target_os = "android")]
        if !super::android::precise() {
            // SAFETY: errno is thread-local.
            unsafe { *libc::__errno() = libc::ENOSYS };
            return -1;
        }
        // SAFETY: The caller provides `capacity` writable entries and a timeout for this synchronous call.
        unsafe {
            libc::syscall(
                libc::SYS_epoll_pwait2,
                libc::c_long::from(queue),
                events,
                libc::c_long::from(capacity),
                timeout,
                std::ptr::null::<libc::sigset_t>(),
                0 as libc::size_t,
            ) as libc::c_int
        }
    }
}

// The libc crate does not bind bionic's `epoll_pwait`, which Android has provided since API level 21.
#[cfg(target_os = "android")]
mod android {
    /// Whether this device's bionic provides `epoll_pwait2`, from API level 35. Android's seccomp filter admits only the system calls its bionic provides, and kills a process that makes another, so it is never tried without this.
    pub(super) fn precise() -> bool {
        static PRECISE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        // SAFETY: The name is a terminated string, and the symbol is only looked up, not called.
        *PRECISE.get_or_init(|| unsafe {
            !libc::dlsym(libc::RTLD_DEFAULT, c"epoll_pwait2".as_ptr()).is_null()
        })
    }

    unsafe extern "C" {
        pub(crate) fn epoll_pwait(
            queue: libc::c_int,
            events: *mut libc::epoll_event,
            capacity: libc::c_int,
            timeout: libc::c_int,
            mask: *const libc::sigset_t,
        ) -> libc::c_int;
    }
}

#[cfg(test)]
pub(super) use fault::{epoll_create1, epoll_ctl, epoll_pwait, epoll_pwait2, eventfd, read, write};

// Keep compatibility resource/wait failures deterministic without affecting native production calls.
pub(super) fn compatible_new() -> std::io::Result<polling::Poller> {
    #[cfg(test)]
    fault::check(fault::Call::CompatibleCreate)?;
    polling::Poller::new()
}
pub(super) fn compatible_wait(
    poller: &polling::Poller,
    events: &mut polling::Events,
    timeout: Option<std::time::Duration>,
) -> std::io::Result<usize> {
    #[cfg(test)]
    fault::check(fault::Call::CompatibleWait)?;
    poller.wait(events, timeout)
}

#[cfg(test)]
pub(super) mod fault {
    #[cfg(target_os = "android")]
    use super::android::epoll_pwait as epoll_pwait_native;
    #[cfg(target_os = "linux")]
    use libc::epoll_pwait as epoll_pwait_native;
    use std::{cell::RefCell, collections::VecDeque};

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(in super::super) enum Call {
        Queue,
        Interrupt,
        Control,
        Wait,
        PreciseWait,
        Read,
        Write,
        CompatibleCreate,
        CompatibleWait,
    }
    thread_local! {
        static PLAN: RefCell<VecDeque<(Call, i32)>> = const { RefCell::new(VecDeque::new()) };
    }
    pub(in super::super) fn plan(entries: &[(Call, i32)]) {
        PLAN.with(|plan| {
            let mut plan = plan.borrow_mut();
            assert!(plan.is_empty(), "previous native failure was not consumed");
            plan.extend(entries.iter().copied());
        });
    }
    pub(in super::super) fn drained() {
        PLAN.with(|plan| assert!(plan.borrow().is_empty()));
    }
    fn take_error(call: Call) -> Option<i32> {
        PLAN.with(|plan| {
            let mut plan = plan.borrow_mut();
            if plan.front().is_some_and(|(next, _)| *next == call) {
                plan.pop_front().map(|(_, error)| error)
            } else {
                None
            }
        })
    }
    pub(in super::super) fn check(call: Call) -> std::io::Result<()> {
        match take_error(call) {
            Some(error) if error != 0 => Err(std::io::Error::from_raw_os_error(error)),
            _ => Ok(()),
        }
    }
    fn invoke(call: Call, operation: impl FnOnce() -> libc::c_long) -> libc::c_long {
        match take_error(call) {
            // A zero entry delegates one occurrence, allowing tests to fail a later call of the same operation.
            None | Some(0) => operation(),
            Some(error) => {
                // SAFETY: errno is thread-local on Linux and Android.
                #[cfg(target_os = "linux")]
                unsafe {
                    *libc::__errno_location() = error;
                }
                #[cfg(target_os = "android")]
                unsafe {
                    *libc::__errno() = error;
                }
                -1
            }
        }
    }
    pub(in super::super) unsafe fn epoll_create1(flags: i32) -> i32 {
        invoke(Call::Queue, || unsafe {
            libc::epoll_create1(flags) as libc::c_long
        }) as i32
    }
    pub(in super::super) unsafe fn eventfd(value: u32, flags: i32) -> i32 {
        invoke(Call::Interrupt, || unsafe {
            libc::eventfd(value, flags) as libc::c_long
        }) as i32
    }
    pub(in super::super) unsafe fn epoll_ctl(
        queue: i32,
        operation: i32,
        descriptor: i32,
        event: *mut libc::epoll_event,
    ) -> i32 {
        invoke(Call::Control, || unsafe {
            libc::epoll_ctl(queue, operation, descriptor, event) as libc::c_long
        }) as i32
    }
    pub(in super::super) unsafe fn epoll_pwait(
        queue: i32,
        events: *mut libc::epoll_event,
        capacity: i32,
        timeout: i32,
        mask: *const libc::sigset_t,
    ) -> i32 {
        invoke(Call::Wait, || unsafe {
            epoll_pwait_native(queue, events, capacity, timeout, mask) as libc::c_long
        }) as i32
    }
    pub(in super::super) unsafe fn read(
        descriptor: i32,
        output: *mut libc::c_void,
        count: usize,
    ) -> libc::ssize_t {
        invoke(Call::Read, || unsafe {
            libc::read(descriptor, output, count) as libc::c_long
        }) as libc::ssize_t
    }
    pub(in super::super) unsafe fn write(
        descriptor: i32,
        input: *const libc::c_void,
        count: usize,
    ) -> libc::ssize_t {
        invoke(Call::Write, || unsafe {
            libc::write(descriptor, input, count) as libc::c_long
        }) as libc::ssize_t
    }
    pub(in super::super) unsafe fn epoll_pwait2(
        queue: i32,
        events: *mut libc::epoll_event,
        capacity: i32,
        timeout: *const super::KernelTimespec,
    ) -> i32 {
        invoke(Call::PreciseWait, || unsafe {
            super::precise::epoll_pwait2(queue, events, capacity, timeout) as libc::c_long
        }) as i32
    }
}
