// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Pinning a thread to a CPU, so that a workload's threads run where its options say.

use std::io;

/// Pin the calling thread to `cpu`.
#[cfg(target_os = "linux")]
pub fn pin(cpu: usize) -> io::Result<()> {
    if cpu >= libc::CPU_SETSIZE as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("CPU {cpu} is beyond a CPU set's {}", libc::CPU_SETSIZE),
        ));
    }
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

/// Pin the calling thread to `cpu`, which only Linux supports here.
#[cfg(not(target_os = "linux"))]
pub fn pin(_cpu: usize) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "--cpus pins threads only on Linux",
    ))
}
