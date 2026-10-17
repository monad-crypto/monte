//! One writer per archive tree.
//!
//! Capture and a backfill that both point `MARKET_DATA_ROOT` at the same venue
//! race: they publish the same windows, and the loser reports "the existing
//! file has different rows" long after the real mistake, which reads like
//! corrupted data rather than a second process. The sanctioned backfill path
//! avoids this by writing to its own staging root and promoting afterwards,
//! but nothing enforced that -- a binary pointed at the live tree simply wrote
//! there.
//!
//! An exclusive `flock` on the venue directory makes the discipline binding.
//! It also covers what staging cannot: a duplicate capture of one venue, which
//! shares the live tree by definition.
use anyhow::{Context, Result, bail};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    os::unix::io::AsRawFd,
    path::Path,
    process,
    sync::Mutex,
};

/// Lock files stay open for the life of the process; the kernel releases them
/// on exit however that happens, so a crash never leaves one stranded.
static HELD: Mutex<Vec<File>> = Mutex::new(Vec::new());

const LOCK_FILE: &str = ".writer.lock";

/// Claim `dir` for this process, failing if another writer already holds it.
///
/// Call once at startup, after the archive root is resolved, and never from a
/// path that runs again (such as a config reload): a second claim from this
/// process conflicts with its own lock. Readers and replay never call this:
/// the lock is about who may publish.
pub fn claim(dir: &Path) -> Result<()> {
    let file = acquire(dir)?;
    HELD.lock()
        .map_err(|_| anyhow::anyhow!("archive lock registry is poisoned"))?
        .push(file);
    Ok(())
}

/// Take the lock and return the open file. The caller decides how long it
/// lives; [`claim`] keeps it for the process.
fn acquire(dir: &Path) -> Result<File> {
    fs::create_dir_all(dir).with_context(|| format!("failed to create {}", dir.display()))?;
    let path = dir.join(LOCK_FILE);
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .with_context(|| format!("failed to open {}", path.display()))?;

    // SAFETY: `file` owns the descriptor for the duration of the call.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::EWOULDBLOCK) {
            return Err(error).with_context(|| format!("failed to lock {}", path.display()));
        }
        let mut holder = String::new();
        let _ = file.read_to_string(&mut holder);
        let holder = holder.trim();
        bail!(
            "{} is already being written by {}. Two writers on one archive publish the same \
             windows and corrupt each other. Run a backfill against its own staging root and \
             promote it afterwards, or stop the other writer first.",
            dir.display(),
            match holder.is_empty() {
                true => "another process".to_string(),
                false => holder.to_string(),
            }
        );
    }

    // Who holds it, for whoever hits the error next.
    file.set_len(0)
        .with_context(|| format!("failed to truncate {}", path.display()))?;
    file.seek(SeekFrom::Start(0))?;
    writeln!(file, "pid {} ({})", process::id(), invocation())
        .with_context(|| format!("failed to write {}", path.display()))?;
    file.flush()?;
    Ok(file)
}

/// The systemd unit when there is one, else the executable name: enough for
/// the next operator to find the other writer. systemd does not put the unit
/// in the environment, but the cgroup names it.
fn invocation() -> String {
    let unit = fs::read_to_string("/proc/self/cgroup")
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

#[cfg(test)]
#[path = "archive_lock_tests.rs"]
mod tests;
