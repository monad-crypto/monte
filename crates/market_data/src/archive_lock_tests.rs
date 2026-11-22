use super::*;
use std::process::{self, Command};

fn temp_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("archive_lock_{name}_{}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    dir
}

#[test]
fn claiming_an_archive_records_who_holds_it() {
    let _guard = crate::test_env::checking_locks();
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
    let _guard = crate::test_env::spawning();
    let dir = temp_dir("refused");
    let _held = acquire(&dir).unwrap();

    // The writer's real adversary is another process, so test across one.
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
    let status = Command::new("python3")
        .arg("-c")
        .arg(script)
        .status()
        .unwrap();
    assert_eq!(
        status.code(),
        Some(7),
        "the lock is held against other processes"
    );

    let holder = fs::read_to_string(dir.join(LOCK_FILE)).unwrap();
    assert!(holder.contains("pid "), "holder is readable: {holder:?}");
    let _ = fs::remove_dir_all(&dir);
}

/// flock belongs to the open file description, not the process, so a second
/// `acquire` from this process conflicts with its own lock. A writer that
/// re-runs its startup config on refresh must not claim again.
#[test]
fn a_second_claim_from_this_process_is_refused_too() {
    let _guard = crate::test_env::checking_locks();
    let dir = temp_dir("same_process");
    let _held = acquire(&dir).unwrap();

    let error = acquire(&dir).expect_err("our own lock conflicts with a second open");
    assert!(
        error
            .to_string()
            .contains(&format!("pid {}", process::id())),
        "the error names this process: {error:#}"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_released_lock_can_be_claimed_again() {
    let _guard = crate::test_env::spawning();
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
    let status = Command::new("python3")
        .arg("-c")
        .arg(script)
        .status()
        .unwrap();
    assert!(
        status.success(),
        "a writer that exited leaves nothing stranded"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn categories_of_one_venue_are_claimed_side_by_side() {
    let _guard = crate::test_env::checking_locks();
    let venue = temp_dir("categories");
    let spot = acquire_shared(&venue).unwrap();
    let _spot_category = acquire(&venue.join("spot")).unwrap();
    let _perp = acquire_shared(&venue).unwrap();
    let _perp_category = acquire(&venue.join("usdm")).unwrap();

    let error = acquire(&venue.join("spot")).expect_err("one writer per category");
    assert!(
        error.to_string().contains("already being written"),
        "{error:#}"
    );
    let error = acquire(&venue).expect_err("a whole-venue writer conflicts with categories");
    assert!(
        error.to_string().contains("already being written"),
        "{error:#}"
    );
    drop(spot);
    let _ = fs::remove_dir_all(&venue);
}

/// The venue lock's own record names whatever whole-venue writer last held
/// it, and a category's lock file outlives the writer that held it. Either
/// would name a process that is long gone, so a refusal names the categories
/// actually being written, and only those.
#[test]
fn a_refused_whole_venue_writer_names_the_categories_being_written() {
    let _guard = crate::test_env::checking_locks();
    let venue = temp_dir("names_categories");
    drop(acquire(&venue).unwrap());
    drop(acquire(&venue.join("usdm")).unwrap());
    let _spot_category = acquire(&venue.join("spot")).unwrap();
    let _spot = acquire_shared(&venue).unwrap();

    let error = acquire(&venue)
        .expect_err("spot holds the venue")
        .to_string();

    assert!(error.contains("recording spot"), "{error}");
    assert!(
        !error.contains("usdm"),
        "the usdm writer stopped, so it holds nothing: {error}"
    );
    let _ = fs::remove_dir_all(&venue);
}

#[test]
fn a_category_is_refused_while_the_whole_venue_is_written() {
    let _guard = crate::test_env::checking_locks();
    let venue = temp_dir("whole_venue");
    let _whole = acquire(&venue).unwrap();

    let error = acquire_shared(&venue).expect_err("the whole-venue writer holds every category");
    assert!(
        error.to_string().contains("written whole by pid"),
        "the error names the whole-venue writer: {error:#}"
    );
    let _ = fs::remove_dir_all(&venue);
}
