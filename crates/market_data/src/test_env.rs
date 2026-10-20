//! Process environment for tests that read configuration from it.
//!
//! The environment is process-wide and the test harness runs tests on
//! parallel threads. Every test that sets a variable must hold this one lock,
//! or one module's test can observe another module's values mid-run.

use std::env;
use std::sync::Mutex;

static LOCK: Mutex<()> = Mutex::new(());

/// Run `body` with `vars` set (`None` unsets), then restore what they were.
pub(crate) fn with_env(vars: &[(&str, Option<&str>)], body: impl FnOnce()) {
    let _guard = LOCK.lock().unwrap_or_else(|error| error.into_inner());
    let saved: Vec<_> = vars
        .iter()
        .map(|(key, _)| (*key, env::var(key).ok()))
        .collect();
    for (key, value) in vars {
        set(key, *value);
    }
    body();
    for (key, value) in saved {
        set(key, value.as_deref());
    }
}

fn set(key: &str, value: Option<&str>) {
    // SAFETY: every test that touches the environment holds `LOCK`.
    match value {
        Some(value) => unsafe { env::set_var(key, value) },
        None => unsafe { env::remove_var(key) },
    }
}

/// Startup claims the venue's archive, then the config watcher reloads through
/// `from_env`. That reload must not claim again: a second `flock` from this
/// process opens a second descriptor, conflicts with our own lock, and every
/// refresh fails, so added markets are never recorded.
pub(crate) fn assert_reload_keeps_the_archive(
    venue: &str,
    config_keys: &[&str],
    data_dir_from_env: impl Fn() -> anyhow::Result<std::path::PathBuf>,
) {
    let root = env::temp_dir().join(format!("{venue}_reload_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let root_text = root.to_string_lossy().into_owned();
    let mut vars = vec![
        ("MARKET_DATA_ROOT", Some(root_text.as_str())),
        ("DATA_DIR", None),
        ("MARKET_DATA_SEGMENT_SPOOL", Some("none")),
    ];
    vars.extend(config_keys.iter().map(|key| (*key, None)));
    with_env(&vars, || {
        let data_dir = data_dir_from_env().expect("startup config");
        crate::archive_lock::claim(&data_dir).expect("startup claims the archive");
        data_dir_from_env().expect("a config reload while this process holds the archive");
    });
    let _ = std::fs::remove_dir_all(&root);
}
