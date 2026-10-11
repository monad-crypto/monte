use super::*;
use crate::crystal::store::StoredSnapshot;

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

fn temp_root(name: &str) -> std::path::PathBuf {
    let root = std::env::temp_dir().join(format!("crystal_capture_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    root
}

fn write_snapshot_at(root: &Path, block_number: u64) {
    let snapshot = StoredSnapshot {
        snapshot_timestamp_ns: 1_790_000_000_000_000_000 + block_number as i64 * 1_000_000_000,
        block_number: block_number as i64,
        block_hash: format!("0x{block_number:x}"),
        orders: vec![],
    };
    write_snapshot(
        root,
        &market().address.to_ascii_lowercase(),
        &snapshot,
        None,
    )
    .unwrap();
}

/// Snapshot blocks for follow-mode polls of `poll_blocks` each, mirroring
/// `capture_to`: batches of `batch` blocks, snapshot state carried across polls.
fn follow_snapshots(seed: u64, last: u64, poll_blocks: u64, batch: u64, interval: u64) -> Vec<u64> {
    let (mut last_snapshot, mut next, mut snapshots) = (Some(seed), seed + 1, vec![]);
    while next <= last {
        let end = last.min(next + poll_blocks - 1);
        let mut from = next;
        while from <= end {
            let to = end.min(from + batch - 1);
            if snapshot_due(last_snapshot, to, end, interval, CaptureMode::Follow) {
                snapshots.push(to);
                last_snapshot = Some(to);
            }
            from = to + 1;
        }
        next = end + 1;
    }
    snapshots
}

#[test]
fn follow_mode_snapshots_on_the_interval_not_every_poll() {
    // About 11 hours of 0.4s blocks, polled every 7 blocks.
    let snapshots = follow_snapshots(1_000, 101_000, 7, 100, 2_000);
    // Two snapshots per poll before; now one per ~2,000 blocks.
    assert_eq!(snapshots.len(), 49);
    for pair in [1_000]
        .iter()
        .chain(&snapshots)
        .collect::<Vec<_>>()
        .windows(2)
    {
        let gap = pair[1] - pair[0];
        assert!((2_000..2_007).contains(&gap), "snapshot gap {gap}");
    }
}

#[test]
fn catch_up_polls_snapshot_on_batch_boundaries() {
    // One long poll (a restart catching up) still honors the interval.
    let snapshots = follow_snapshots(1_000, 7_000, 6_000, 100, 2_000);
    assert_eq!(snapshots, vec![3_000, 5_000, 7_000]);
}

#[test]
fn bounded_runs_also_snapshot_the_end_block() {
    assert!(snapshot_due(
        Some(100),
        150,
        150,
        2_000,
        CaptureMode::Bounded
    ));
    assert!(!snapshot_due(
        Some(100),
        150,
        150,
        2_000,
        CaptureMode::Follow
    ));
    assert!(snapshot_due(None, 150, 900, 2_000, CaptureMode::Follow));
}

#[test]
fn resume_prefers_the_checkpoint_over_the_newest_snapshot() {
    let root = temp_root("checkpoint");
    write_snapshot_at(&root, 5_000);
    checkpoint::save(&root, &market().address.to_ascii_lowercase(), 6_200).unwrap();
    let capture = MarketCapture::resume(&root, &market(), 1_000).unwrap();
    assert_eq!(capture.next_block, 6_201);
    assert_eq!(capture.last_snapshot, Some(5_000));
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn resume_falls_back_to_the_newest_snapshot_without_a_checkpoint() {
    let root = temp_root("snapshot");
    write_snapshot_at(&root, 5_000);
    let capture = MarketCapture::resume(&root, &market(), 1_000).unwrap();
    assert_eq!(
        (capture.next_block, capture.last_snapshot),
        (5_001, Some(5_000))
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn resume_starts_fresh_with_a_seed_when_empty_or_skipping_ahead() {
    let root = temp_root("fresh");
    let capture = MarketCapture::resume(&root, &market(), 1_000).unwrap();
    assert_eq!((capture.next_block, capture.last_snapshot), (1_000, None));

    write_snapshot_at(&root, 5_000);
    checkpoint::save(&root, &market().address.to_ascii_lowercase(), 6_200).unwrap();
    // START_BLOCK past the checkpoint skips blocks, so the book needs a new seed.
    let capture = MarketCapture::resume(&root, &market(), 9_000).unwrap();
    assert_eq!((capture.next_block, capture.last_snapshot), (9_000, None));
    // START_BLOCK at the next unpublished block continues normally.
    let capture = MarketCapture::resume(&root, &market(), 6_201).unwrap();
    assert_eq!(
        (capture.next_block, capture.last_snapshot),
        (6_201, Some(5_000))
    );
    let _ = std::fs::remove_dir_all(&root);
}
