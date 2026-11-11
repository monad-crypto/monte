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

/// A local stand-in for a venue's websocket endpoint.
pub(crate) struct VenueSocket {
    pub(crate) url: String,
    /// Connections accepted so far.
    pub(crate) connections: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

/// Serve websocket connections the way a venue that drops one does: the
/// first `closes` connections get a Close frame after `messages_first`
/// client messages (a subscribe, say), and every later one is held open and
/// silent, as a healthy but quiet feed is.
pub(crate) async fn venue_socket(closes: usize, messages_first: usize) -> VenueSocket {
    use futures_util::{SinkExt, StreamExt};
    use std::sync::atomic::Ordering;
    use tokio_tungstenite::tungstenite::Message;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let connections = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let accepted = connections.clone();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let index = accepted.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                if index < closes {
                    for _ in 0..messages_first {
                        socket.next().await;
                    }
                    let _ = socket.send(Message::Close(None)).await;
                }
                while socket.next().await.is_some() {}
            });
        }
    });
    VenueSocket { url, connections }
}

/// Run a websocket recorder over a scratch archive, unregistered, with its
/// market config `config_json` under `config_key` and `vars` set, until it
/// returns. Returns the archive root and the result. A recorder still running
/// after 20 seconds fails the test: that is the hang this guards against.
pub(crate) fn run_recorder<F>(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    config_key: &str,
    config_json: &str,
    vars: &[(&str, Option<&str>)],
    run: impl FnOnce() -> F,
) -> (std::path::PathBuf, anyhow::Result<()>)
where
    F: std::future::Future<Output = anyhow::Result<()>>,
{
    let root = env::temp_dir().join(format!("{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let config_path = root.join("config.json");
    std::fs::write(&config_path, config_json).unwrap();
    let root_text = root.join("market_data").to_string_lossy().into_owned();
    let config_text = config_path.to_string_lossy().into_owned();
    let mut all_vars = vec![
        ("MARKET_DATA_ROOT", Some(root_text.as_str())),
        ("DATA_DIR", None),
        ("MARKET_DATA_SEGMENT_SPOOL", Some("none")),
        ("MARKET_DATA_CONFIG", None),
        (config_key, Some(config_text.as_str())),
        ("WS_URL", None),
        ("RUN_SECONDS", None),
        ("CAPTURE_SECONDS", None),
        ("SEGMENT_SECONDS", None),
        ("MARKET_DATA_NATS_URL", None),
        ("NATS_URL", None),
        ("NATS_ADDR", None),
    ];
    all_vars.extend_from_slice(vars);
    let mut result = None;
    with_env(&all_vars, || {
        result = Some(runtime.block_on(async {
            tokio::time::timeout(std::time::Duration::from_secs(20), run())
                .await
                .unwrap_or_else(|_| Err(anyhow::anyhow!("recorder still running after 20s")))
        }));
    });
    (root, result.unwrap())
}
