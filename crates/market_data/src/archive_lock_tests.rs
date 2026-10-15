use super::*;
use std::process::Command;

fn temp_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("archive_lock_{name}_{}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    dir
}

#[test]
fn claiming_an_archive_records_who_holds_it() {
    let dir = temp_dir("records");
    let _held = acquire(&dir).unwrap();
    let holder = fs::read_to_string(dir.join(LOCK_FILE)).unwrap();
    assert!(
        holder.contains(&format!("pid {}", process::id())),
        "lock names its holder: {holder:?}"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_second_writer_in_another_process_is_refused_by_name() {
    let dir = temp_dir("refused");
    let _held = acquire(&dir).unwrap();

    // flock is per open file description, so a second claim is only a real
    // test from another process.
    let script = format!(
        r#"
import fcntl, sys
f = open({path:?}, "r+")
try:
    fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    sys.exit(7)
sys.exit(0)
"#,
        path = dir.join(LOCK_FILE).to_string_lossy()
    );
    let status = Command::new("python3").arg("-c").arg(script).status().unwrap();
    assert_eq!(status.code(), Some(7), "the lock is held against other processes");

    let holder = fs::read_to_string(dir.join(LOCK_FILE)).unwrap();
    assert!(holder.contains("pid "), "holder is readable: {holder:?}");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_released_lock_can_be_claimed_again() {
    let dir = temp_dir("released");
    // Dropping the file releases the kernel lock, as process exit does.
    drop(acquire(&dir).unwrap());

    let script = format!(
        r#"
import fcntl, sys
f = open({path:?}, "r+")
fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
sys.exit(0)
"#,
        path = dir.join(LOCK_FILE).to_string_lossy()
    );
    let status = Command::new("python3").arg("-c").arg(script).status().unwrap();
    assert!(status.success(), "a writer that exited leaves nothing stranded");
    let _ = fs::remove_dir_all(&dir);
}
