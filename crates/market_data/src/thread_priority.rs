//! Lowering the priority of a recorder's compression threads.
//!
//! A recorder both publishes the live stream and compresses its archive. The
//! compression comes in bursts, worst when every recorder closes its
//! 15-minute segment at once, and a burst that competes with publishing
//! delays what strategies read. On Linux a thread's nice value only weighs it
//! against other threads in its own cgroup, so lowering the compression
//! threads keeps each recorder's websocket reading and publishing ahead of its
//! own compression, without changing how much CPU the recorder gets against
//! anything else (that is its unit's `CPUWeight`).
//!
//! Nice 10 weighs about a tenth of nice 0. It is not `SCHED_IDLE`: a writer
//! starved outright would fill its queue and then block the thread feeding
//! it, which is the publishing thread.

/// Nice value for a thread whose work can wait.
pub(crate) const BACKGROUND_NICE: i32 = 10;

/// Lower the calling thread, and only it, to [`BACKGROUND_NICE`]. Raising a
/// nice value needs no privilege, so a failure is reported, not fatal: the
/// thread still runs, at its old priority.
pub(crate) fn lower_current_thread_priority(label: &str) {
    if let Err(error) = set_current_thread_nice(BACKGROUND_NICE) {
        eprintln!("{label}: could not lower thread priority: {error}");
    }
}

#[cfg(target_os = "linux")]
fn set_current_thread_nice(nice: i32) -> std::io::Result<()> {
    // `PRIO_PROCESS` with a thread id sets that thread alone on Linux.
    let tid = unsafe { libc::gettid() };
    match unsafe { libc::setpriority(libc::PRIO_PROCESS, tid as libc::id_t, nice) } {
        0 => Ok(()),
        _ => Err(std::io::Error::last_os_error()),
    }
}

#[cfg(not(target_os = "linux"))]
fn set_current_thread_nice(_nice: i32) -> std::io::Result<()> {
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    fn current_thread_nice() -> i32 {
        let tid = unsafe { libc::gettid() };
        unsafe { libc::getpriority(libc::PRIO_PROCESS, tid as libc::id_t) }
    }

    /// The thread that asks is lowered; the thread that started it is not.
    #[test]
    fn lowers_only_the_calling_thread() {
        let before = current_thread_nice();
        let lowered = std::thread::spawn(|| {
            lower_current_thread_priority("test");
            current_thread_nice()
        })
        .join()
        .unwrap();
        assert_eq!(lowered, BACKGROUND_NICE.max(before));
        assert_eq!(current_thread_nice(), before);
    }
}
