//! Exclusive, non-blocking `flock` on a file, naming whoever holds it.
//!
//! The kernel releases the lock when its file closes, however the process
//! exits, so a crash never leaves one stranded. flock belongs to the open file
//! description, so a second lock on the same path from this process conflicts
//! with the first.
use anyhow::{Context, Result};
use std::{
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    os::unix::io::AsRawFd,
    path::Path,
    process,
    sync::Mutex,
};

/// Locks held for the life of the process.
static HELD: Mutex<Vec<File>> = Mutex::new(Vec::new());

pub enum LockError {
    /// Another open of the file holds it; `holder` is what it recorded.
    Held {
        holder: String,
    },
    Other(anyhow::Error),
}

/// Lock `path`, creating it if needed, and record this process as the holder.
/// The lock lasts as long as the returned file stays open.
///
/// A lock file another user created may not be writable here. flock works on
/// a read-only descriptor, so the lock still holds; only the holder record is
/// left as the previous holder wrote it.
pub fn try_exclusive(path: &Path) -> Result<File, LockError> {
    try_lock(path, libc::LOCK_EX)
}

/// Like [`try_exclusive`], but any number of shared holders coexist; only an
/// exclusive holder conflicts, either way round. A sharer does not record
/// itself: the sharers hold no lock against each other, so they would race to
/// truncate the record, and whichever wrote last would go on being named long
/// after it exited. Name them from whatever each one holds exclusively.
pub fn try_shared(path: &Path) -> Result<File, LockError> {
    try_lock(path, libc::LOCK_SH)
}

/// Who holds `path` exclusively, if anyone, without claiming it: for an error
/// that has to name a holder it is not competing for. A lock this process
/// holds on another descriptor counts as held, as it does for
/// [`try_exclusive`]. The probe takes the lock shared for an instant, so a
/// writer claiming `path` right then is refused; only a failing claim probes,
/// and such a writer is restarted.
pub fn exclusive_holder(path: &Path) -> Option<String> {
    let mut file = File::open(path).ok()?;
    // SAFETY: `file` owns the descriptor for the duration of the call.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) } == 0 {
        // Nobody holds it exclusively; closing `file` releases the probe's own
        // shared lock.
        return None;
    }
    let mut recorded = String::new();
    file.read_to_string(&mut recorded).ok()?;
    Some(match recorded.trim() {
        "" => "another process".to_string(),
        recorded => recorded.to_string(),
    })
}

fn try_lock(path: &Path, operation: libc::c_int) -> Result<File, LockError> {
    let (mut file, writable) = match OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
    {
        Ok(file) => (file, true),
        Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {
            let file = File::open(path)
                .with_context(|| format!("failed to open {}", path.display()))
                .map_err(LockError::Other)?;
            (file, false)
        }
        Err(error) => {
            return Err(LockError::Other(
                anyhow::Error::from(error).context(format!("failed to open {}", path.display())),
            ));
        }
    };

    // SAFETY: `file` owns the descriptor for the duration of the call.
    if unsafe { libc::flock(file.as_raw_fd(), operation | libc::LOCK_NB) } != 0 {
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::EWOULDBLOCK) {
            return Err(LockError::Other(
                anyhow::Error::from(error).context(format!("failed to lock {}", path.display())),
            ));
        }
        let mut holder = String::new();
        let _ = file.read_to_string(&mut holder);
        let holder = match holder.trim() {
            "" => "another process".to_string(),
            holder => holder.to_string(),
        };
        return Err(LockError::Held { holder });
    }

    // Only an exclusive holder records itself; see [`try_shared`].
    if writable && operation == libc::LOCK_EX {
        record_holder(&mut file)
            .with_context(|| format!("failed to write {}", path.display()))
            .map_err(LockError::Other)?;
    }
    Ok(file)
}

/// Keep `file`, and so its lock, open until the process exits.
pub fn hold_for_process(file: File) -> Result<()> {
    HELD.lock()
        .map_err(|_| anyhow::anyhow!("process lock registry is poisoned"))?
        .push(file);
    Ok(())
}

fn record_holder(file: &mut File) -> std::io::Result<()> {
    file.set_len(0)?;
    file.seek(SeekFrom::Start(0))?;
    writeln!(file, "pid {} ({})", process::id(), invocation())?;
    file.flush()
}

/// The systemd unit when there is one, else the executable name: enough for
/// the next operator to find the holder. systemd does not put the unit in the
/// environment, but the cgroup names it.
fn invocation() -> String {
    let unit = std::fs::read_to_string("/proc/self/cgroup")
        .ok()
        .and_then(|cgroup| {
            cgroup
                .split(['/', '\n'])
                .find(|part| part.ends_with(".service"))
                .map(str::to_string)
        });
    unit.or_else(|| {
        std::env::current_exe().ok().and_then(|path| {
            path.file_name()
                .map(|name| name.to_string_lossy().into_owned())
        })
    })
    .unwrap_or_else(|| "unknown".to_string())
}
