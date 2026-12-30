// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Pinning threads to CPUs, so that a workload's threads run where its options say.

use crate::Cpus;
use std::io;

/// Whether `cpus` can be pinned to here: CPU numbers a CPU set holds.
#[cfg(target_os = "linux")]
pub fn check(cpus: &Cpus) -> io::Result<()> {
    match cpus
        .0
        .iter()
        .find(|&&cpu| cpu >= libc::CPU_SETSIZE as usize)
    {
        Some(cpu) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("--cpus {cpu} is beyond a CPU set's {}", libc::CPU_SETSIZE),
        )),
        None => Ok(()),
    }
}

/// Whether `cpus` can be pinned to here: only none, since only Linux pins threads.
#[cfg(not(target_os = "linux"))]
pub fn check(cpus: &Cpus) -> io::Result<()> {
    if cpus.0.is_empty() {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "--cpus pins threads only on Linux",
        ))
    }
}

/// Pin the calling thread, the workload's `thread`, to its CPU of `cpus`, if any.
///
/// # Panics
///
/// If the host has no such CPU, or it is outside the process's own set, as the record would otherwise misstate where the
/// threads ran.
#[cfg(target_os = "linux")]
pub fn place(cpus: &Cpus, thread: usize) {
    if let Some(cpu) = cpus.for_thread(thread) {
        pin(cpu).expect("each thread runs on a CPU given by --cpus");
    }
}

/// As on Linux, where only none are pinned to: `check` refuses others.
#[cfg(not(target_os = "linux"))]
pub fn place(_cpus: &Cpus, _thread: usize) {}

/// Pin the calling thread to `cpu`, which `check` has bounded.
#[cfg(target_os = "linux")]
pub fn pin(cpu: usize) -> io::Result<()> {
    // SAFETY: An all-zero `cpu_set_t` is the empty set, `cpu` is within it, and the call reads `size` bytes of it.
    let result = unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut set);
        libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &set)
    };
    if result != 0 {
        return Err(io::Error::other(format!(
            "pinning a thread to CPU {cpu}: {}",
            io::Error::last_os_error()
        )));
    }
    Ok(())
}
