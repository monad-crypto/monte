use super::*;
use crate::crystal::store::{
    StoredEventType, incremental_partition_root, read_incremental_file, read_snapshot_file,
    snapshot_partition_root,
};
use std::{cell::Cell, collections::BTreeMap, path::PathBuf};

const WINDOW_NS: i64 = 900_000_000_000;
/// A UTC-aligned window start (seconds); block 1000 is its first block.
const W0_S: i64 = 1_789_999_200;
/// Blocks per 900s window at 0.4s per block.
const WINDOW_BLOCKS: u64 = 2_250;

fn market() -> CrystalMarket {
    CrystalMarket {
        symbol: "MONUSDC".into(),
        address: "0x39fAE95717cfD4bdA22317F1c124660A166b6BEc".into(),
        base_decimals: 18,
        quote_decimals: 6,
        scale_factor: "1000000000000000000000".into(),
        distance: 100,
        max_levels: 100,
    }
}

fn address() -> String {
    market().address.to_ascii_lowercase()
}

fn temp_root(name: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!("crystal_capture_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    root
}

/// Monad-like chain: 0.4s blocks with whole-second timestamps, and an order
/// placement every fifth block.
struct FakeChain;

fn timestamp_s(block: u64) -> i64 {
    W0_S + ((block as i64 - 1_000) * 2).div_euclid(5)
}

impl MarketChain for FakeChain {
    async fn block(&self, number: u64) -> Result<BlockRef> {
        Ok(BlockRef {
            hash: format!("0x{number:x}"),
            timestamp_ns: (timestamp_s(number) * 1_000_000_000) as u64,
        })
    }

    async fn events(&self, from: u64, to: u64) -> Result<Vec<StoredEvent>> {
        Ok((from..=to)
            .filter(|block| block % 5 == 0)
            .map(|block| StoredEvent {
                timestamp_ns: timestamp_s(block) * 1_000_000_000,
                block_number: block as i64,
                transaction_index: Some(0),
                log_index: 0,
                transaction_hash: None,
                event_type: StoredEventType::OrderPlaced,
                side: StoredSide::Buy,
                price_raw: "20000000".into(),
                order_id: block.to_string(),
                size_raw: Some("1000000".into()),
                fill_raw: None,
                remaining_raw: None,
                maker: String::new(),
            })
            .collect())
    }

    async fn snapshot(&self, number: u64, block: &BlockRef) -> Result<StoredSnapshot> {
        Ok(StoredSnapshot {
            snapshot_timestamp_ns: block.timestamp_ns as i64,
            block_number: number as i64,
            block_hash: block.hash.clone(),
            orders: vec![],
        })
    }
}

fn settings(root: &Path, mode: CaptureMode) -> CaptureSettings<'_> {
    CaptureSettings {
        root,
        batch: 100,
        window_ns: WINDOW_NS,
        spool: None,
        mode,
    }
}

/// Incremental files (name -> events) and snapshot files (name -> block).
fn archive(root: &Path) -> (BTreeMap<String, Vec<StoredEvent>>, BTreeMap<String, i64>) {
    let files = |dataset: PathBuf| {
        let mut paths: Vec<PathBuf> = glob_avro(&dataset);
        paths.sort();
        paths
    };
    let name = |path: &Path| path.file_name().unwrap().to_string_lossy().into_owned();
    let incrementals = files(incremental_partition_root(root, &address()))
        .into_iter()
        .map(|path| (name(&path), read_incremental_file(&path).unwrap()))
        .collect();
    let snapshots = files(snapshot_partition_root(root, &address()))
        .into_iter()
        .map(|path| {
            (
                name(&path),
                read_snapshot_file(&path).unwrap()[0].block_number,
            )
        })
        .collect();
    (incrementals, snapshots)
}

fn glob_avro(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return found;
    };
    for entry in entries {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(glob_avro(&path));
        } else if path.extension().is_some_and(|ext| ext == "avro") {
            found.push(path);
        }
    }
    found
}

fn window_file(window: i64) -> String {
    let start = (W0_S + window * 900) * 1_000_000_000;
    format!("{start}_{}.avro", start + 899_000_000_000)
}

#[tokio::test]
async fn bounded_runs_write_one_file_and_one_snapshot_per_window() {
    let root = temp_root("bounded");
    let last = 1_000 + 3 * WINDOW_BLOCKS - 1;
    MarketCapture::starting_at(&market(), 1_000)
        .capture_to(&FakeChain, &settings(&root, CaptureMode::Bounded), last)
        .await
        .unwrap();

    let (incrementals, snapshots) = archive(&root);
    assert_eq!(
        incrementals.keys().cloned().collect::<Vec<_>>(),
        (0..3).map(window_file).collect::<Vec<_>>()
    );
    let events: Vec<i64> = incrementals
        .values()
        .flatten()
        .map(|e| e.block_number)
        .collect();
    assert_eq!(events, (1_000..=last as i64).step_by(5).collect::<Vec<_>>());
    // A seed at the start, then one snapshot at each window's first block.
    let blocks: Vec<i64> = snapshots.values().copied().collect();
    assert_eq!(blocks, vec![1_000, 3_250, 5_500]);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn follow_polls_and_restarts_produce_the_bounded_files() {
    let bounded = temp_root("follow_expected");
    let last = 1_000 + 3 * WINDOW_BLOCKS - 1;
    MarketCapture::starting_at(&market(), 1_000)
        .capture_to(&FakeChain, &settings(&bounded, CaptureMode::Bounded), last)
        .await
        .unwrap();

    let root = temp_root("follow");
    let follow = settings(&root, CaptureMode::Follow);
    let mut capture = MarketCapture::resume(&root, &market(), 1_000).unwrap();
    let (mut rewound, mut restarted) = (false, false);
    // Poll seven blocks at a time until window 2 closes.
    while capture.next_block() <= last + 7 {
        let end = capture.next_block() + 6;
        capture.capture_to(&FakeChain, &follow, end).await.unwrap();
        if !rewound && end >= 3_260 {
            // Crash after publishing window 0 but before its checkpoint.
            checkpoint::save(&root, &address(), 999).unwrap();
            capture = MarketCapture::resume(&root, &market(), 1_000).unwrap();
            rewound = true;
        } else if !restarted && end >= 4_000 {
            // Crash mid-window: the buffered events are lost and re-fetched.
            capture = MarketCapture::resume(&root, &market(), 1_000).unwrap();
            restarted = true;
        }
    }
    assert!(rewound && restarted);
    assert_eq!(checkpoint::load(&root, &address()).unwrap(), Some(last));

    let (expected_files, expected_snapshots) = archive(&bounded);
    let (files, mut snapshots) = archive(&root);
    assert_eq!(files, expected_files);
    // Follow mode has also opened window 3 with its snapshot.
    assert_eq!(snapshots.pop_last().unwrap().1, 7_750);
    assert_eq!(snapshots, expected_snapshots);
    let _ = std::fs::remove_dir_all(&bounded);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn capture_starting_mid_window_names_its_first_file_from_the_start_block() {
    let root = temp_root("mid_window");
    let last = 1_000 + 2 * WINDOW_BLOCKS - 1;
    MarketCapture::starting_at(&market(), 2_000)
        .capture_to(&FakeChain, &settings(&root, CaptureMode::Bounded), last)
        .await
        .unwrap();
    let (incrementals, _) = archive(&root);
    let partial = timestamp_s(2_000) * 1_000_000_000;
    assert_eq!(
        incrementals.keys().cloned().collect::<Vec<_>>(),
        vec![
            format!("{partial}_{}.avro", (W0_S + 899) * 1_000_000_000),
            window_file(1)
        ]
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn windows_align_to_utc() {
    let midnight = 1_790_035_200_000_000_000;
    assert_eq!(window_start(midnight + 1, WINDOW_NS), midnight);
    assert_eq!(window_start(midnight - 1, WINDOW_NS), midnight - WINDOW_NS);
}

#[tokio::test]
async fn state_lag_errors_are_retried() {
    let calls = Cell::new(0);
    let lagging = || {
        calls.set(calls.get() + 1);
        let call = calls.get();
        async move {
            if call < 3 {
                anyhow::bail!("rpc eth_call returned error -32602: Block requested not found");
            }
            Ok(call)
        }
    };
    let delays = [Duration::ZERO; 5];
    assert_eq!(retry_state_lag(lagging, &delays).await.unwrap(), 3);

    calls.set(0);
    let failing = || {
        calls.set(calls.get() + 1);
        async { anyhow::bail!("execution reverted") as Result<()> }
    };
    assert!(retry_state_lag(failing, &delays).await.is_err());
    assert_eq!(calls.get(), 1, "other errors are not retried");
}

#[test]
fn resume_prefers_the_checkpoint_over_the_newest_snapshot() {
    let root = temp_root("checkpoint");
    let snapshot = StoredSnapshot {
        snapshot_timestamp_ns: W0_S * 1_000_000_000,
        block_number: 5_000,
        block_hash: "0x1388".into(),
        orders: vec![],
    };
    write_snapshot(&root, &address(), &snapshot, None).unwrap();
    checkpoint::save(&root, &address(), 6_200).unwrap();
    let capture = MarketCapture::resume(&root, &market(), 1_000).unwrap();
    assert_eq!((capture.next_block, capture.needs_seed), (6_201, false));

    checkpoint::save(&root, &address(), 4_000).unwrap();
    // START_BLOCK past the checkpoint skips blocks, so the book needs a new seed.
    let capture = MarketCapture::resume(&root, &market(), 9_000).unwrap();
    assert_eq!((capture.next_block, capture.needs_seed), (9_000, true));
    let _ = std::fs::remove_dir_all(&root);

    let capture = MarketCapture::resume(&root, &market(), 1_000).unwrap();
    assert_eq!((capture.next_block, capture.needs_seed), (1_000, true));
}
