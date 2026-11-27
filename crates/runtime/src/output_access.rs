//! Lets the strategy process's group read a run's output files.
//!
//! Strategy units run with a private umask (`UMask=0077`), which would leave
//! post-trade records and the strategy log readable only by the user the bot
//! runs as. Operators read them as another member of that user's group, so
//! each run grants group read on its own files and group read and traverse on
//! their directory. Bits are only ever added: a looser mode stays as it is.

use std::io;
use std::path::Path;

/// Adds group read to a file, or group read and traverse to a directory.
pub fn grant_group_read(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let metadata = std::fs::metadata(path)?;
        let added = if metadata.is_dir() { 0o050 } else { 0o040 };
        let mode = metadata.permissions().mode();
        if mode & added != added {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode | added))?;
        }
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

/// [`grant_group_read`] on each path, reporting rather than failing: output
/// the group cannot read is not a reason to refuse to trade.
pub fn grant_group_read_or_report<'a>(paths: impl IntoIterator<Item = &'a Path>) {
    for path in paths {
        if let Err(error) = grant_group_read(path) {
            eprintln!(
                "failed to grant group read on {}: {error}; operators may not be able to read it",
                path.display()
            );
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn mode(path: &Path) -> u32 {
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    fn test_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::current_dir()
            .unwrap()
            .join("target")
            .join("test-output")
            .join(format!("output-access-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn adds_group_read_to_private_files_and_traverse_to_directories() {
        let dir = test_dir("private");
        let file = dir.join("run-post_trade.jsonl");
        std::fs::write(&file, b"").unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();

        grant_group_read(&dir).unwrap();
        grant_group_read(&file).unwrap();

        assert_eq!(mode(&dir), 0o750);
        assert_eq!(mode(&file), 0o640);
    }

    #[test]
    fn never_removes_bits() {
        let dir = test_dir("loose");
        let file = dir.join("run-actions.csv");
        std::fs::write(&file, b"").unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o664)).unwrap();

        grant_group_read(&dir).unwrap();
        grant_group_read(&file).unwrap();

        assert_eq!(mode(&dir), 0o755);
        assert_eq!(mode(&file), 0o664);
    }
}
