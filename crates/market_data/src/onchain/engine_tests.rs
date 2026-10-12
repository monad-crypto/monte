use super::*;
use crate::onchain::{BlockOutput, DatasetSpec, Datasets, MarketKey};
use algo_mm_core::Side;
use algo_mm_engine::MarketDataUpdate;
use algo_mm_feed::TradeUpdate;
use apache_avro::{Reader, Schema};
use serde_json::{Value as JsonValue, json};
use std::{cell::RefCell, collections::BTreeSet, rc::Rc, sync::LazyLock};

const SECOND: i64 = 1_000_000_000;
/// A UTC-aligned window start (seconds); block 1000 is its first block.
const W0_S: i64 = 1_789_999_200;
/// Blocks per 900s window at 0.4s per block.
const WINDOW_BLOCKS: u64 = 2_250;

static ROW: LazyLock<Schema> = LazyLock::new(|| {
    Schema::parse_str(r#"{"type":"record","name":"Row","fields":[{"name":"block","type":"long"}]}"#)
        .unwrap()
});
static SNAPSHOT: LazyLock<Schema> = LazyLock::new(|| {
    Schema::parse_str(
        r#"{"type":"record","name":"Snap","fields":[
            {"name":"timestampNs","type":"long"},
            {"name":"block","type":"long"},
            {"name":"events","type":"long"}]}"#,
    )
    .unwrap()
});

fn timestamp_s(block: u64) -> i64 {
    W0_S + ((block as i64 - 1_000) * 2).div_euclid(5)
}

/// Monad-like chain: 0.4s blocks with whole-second timestamps, an event every
/// fifth block, and none at all in `quiet` blocks.
struct FakeSource {
    quiet: std::ops::Range<u64>,
}

impl LogSource for FakeSource {
    async fn logs(&self, _filters: &[JsonValue], from: u64, to: u64) -> Result<Vec<RpcLog>> {
        Ok((from..=to)
            .filter(|block| block % 5 == 0 && !self.quiet.contains(block))
            .map(|block| RpcLog {
                address: None,
                topics: vec![],
                data: "0x".into(),
                block_number: format!("0x{block:x}"),
                transaction_index: "0x0".into(),
                log_index: "0x0".into(),
                transaction_hash: "0x00".into(),
                block_hash: Some(format!("0x{block:x}")),
                block_timestamp: Some(format!("0x{:x}", timestamp_s(block))),
                removed: Some(false),
                received_timestamp_ns: None,
            })
            .collect())
    }

    async fn block(&self, number: u64) -> Result<BlockRef> {
        Ok(BlockRef {
            number,
            hash: format!("0x{number:x}"),
            timestamp_ns: timestamp_s(number) * SECOND,
        })
    }
}

/// Counts events; one market.
struct FakeVenue {
    markets: Vec<MarketKey>,
    /// Count `verify` replaces the book with, standing in for a chain walk
    /// that found drift.
    repair: Option<i64>,
    /// Block number of each `reconcile` call, shared across restarts.
    reconciled: Rc<RefCell<Vec<u64>>>,
}

fn venue() -> FakeVenue {
    FakeVenue {
        markets: vec![MarketKey {
            dir: "m".into(),
            instrument: "FAKE.M".into(),
            symbol: "M".into(),
        }],
        repair: None,
        reconciled: Rc::new(RefCell::new(Vec::new())),
    }
}

impl OnchainVenue for FakeVenue {
    type State = i64;

    fn exchange(&self) -> &'static str {
        "FAKE"
    }
    fn market_type(&self) -> &'static str {
        "spot"
    }
    fn datasets(&self) -> Datasets {
        Datasets {
            root_dir: "fake",
            incremental: DatasetSpec {
                name: "incremental",
                schema: &ROW,
            },
            snapshot: DatasetSpec {
                name: "snapshot",
                schema: &SNAPSHOT,
            },
        }
    }
    fn markets(&self) -> &[MarketKey] {
        &self.markets
    }
    fn log_filters(&self) -> Vec<JsonValue> {
        vec![json!({})]
    }
    fn empty_state(&self) -> i64 {
        0
    }
    async fn seed(&self, _at: &BlockRef) -> Result<Option<i64>> {
        Ok(None)
    }
    fn apply_block(
        &mut self,
        state: &mut i64,
        block: &BlockRef,
        logs: &[RpcLog],
    ) -> Result<BlockOutput> {
        let mut output = BlockOutput::default();
        for _ in logs {
            *state += 1;
            let row =
                AvroValue::Record(vec![("block".into(), AvroValue::Long(block.number as i64))]);
            output.rows.push((0, row));
            let trade = TradeUpdate::new(block.timestamp_ns as u64, Side::Buy, 1.0, 1.0);
            output
                .live
                .push((0, MarketDataUpdate::trade_update("FAKE.M", trade)));
        }
        Ok(output)
    }
    fn snapshot(
        &self,
        state: &i64,
        _market: usize,
        at: &BlockRef,
        timestamp_ns: i64,
    ) -> Result<AvroValue> {
        Ok(AvroValue::Record(vec![
            ("timestampNs".into(), AvroValue::Long(timestamp_ns)),
            ("block".into(), AvroValue::Long(at.number as i64)),
            ("events".into(), AvroValue::Long(*state)),
        ]))
    }
    fn live_snapshot(
        &self,
        _state: &i64,
        _market: usize,
        timestamp_ns: i64,
    ) -> Option<MarketDataUpdate> {
        let trade = TradeUpdate::new(timestamp_ns as u64, Side::Sell, 0.0, 0.0);
        Some(MarketDataUpdate::trade_update("FAKE.M", trade))
    }
    async fn reconcile(&self, _state: &mut i64, at: &BlockRef) -> Result<()> {
        self.reconciled.borrow_mut().push(at.number);
        Ok(())
    }
    async fn verify(&self, state: &mut i64, _at: &BlockRef) -> Result<()> {
        if let Some(repair) = self.repair {
            *state = repair;
        }
        Ok(())
    }
}

/// Records published packets.
#[derive(Default)]
struct RecordingSink {
    packets: Vec<(i64, String)>,
}

impl LiveSink for RecordingSink {
    fn publish(
        &mut self,
        _: &str,
        _: &str,
        _: &MarketKey,
        timestamp_ns: i64,
        updates: Vec<MarketDataUpdate>,
    ) {
        self.packets.push((timestamp_ns, format!("{updates:?}")));
    }
}

fn settings(root: &Path, follow: bool) -> EngineSettings<'_> {
    EngineSettings {
        root,
        segment_ns: 900 * SECOND,
        snapshot_ns: 60 * SECOND,
        batch: 100,
        codec: Codec::Null,
        spool: None,
        follow,
    }
}

fn temp_root(name: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!("onchain_engine_{name}_{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    root
}

/// `dataset` files as (name, rows), in name order.
fn files(root: &Path, dataset: &str) -> Vec<(String, Vec<AvroValue>)> {
    let mut found = Vec::new();
    let mut dirs = vec![root.join("fake").join(dataset)];
    while let Some(dir) = dirs.pop() {
        let Ok(entries) = fs::read_dir(dir) else {
            continue;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                let rows = Reader::new(fs::File::open(&path).unwrap())
                    .unwrap()
                    .map(Result::unwrap)
                    .collect();
                found.push((
                    path.file_name().unwrap().to_string_lossy().into_owned(),
                    rows,
                ));
            }
        }
    }
    found.sort_by(|a, b| a.0.cmp(&b.0));
    found
}

fn window_name(window: i64) -> String {
    let start = (W0_S + window * 900) * SECOND;
    format!("{start}_{}.avro", start + 900 * SECOND)
}

async fn bounded(root: &Path, quiet: std::ops::Range<u64>, end: u64) {
    let source = FakeSource { quiet };
    let settings = settings(root, false);
    let mut engine = Engine::open(venue(), &source, &settings, 1_000)
        .await
        .unwrap();
    engine
        .capture_to(&source, &settings, &mut RecordingSink::default(), end)
        .await
        .unwrap();
    engine.finish(&source, &settings).await.unwrap();
}

#[tokio::test]
async fn bounded_runs_write_contiguous_window_files_with_a_snapshot_each_minute() {
    let root = temp_root("bounded");
    let last = 1_000 + 3 * WINDOW_BLOCKS - 1;
    bounded(&root, 0..0, last).await;

    let incremental = files(&root, "incremental");
    let names: Vec<_> = incremental.iter().map(|(name, _)| name.clone()).collect();
    assert_eq!(names, (0..3).map(window_name).collect::<Vec<_>>());
    let blocks: Vec<_> = incremental
        .iter()
        .flat_map(|(_, rows)| rows)
        .cloned()
        .collect();
    let expected: Vec<_> = (1_000..=last as i64)
        .step_by(5)
        .map(|block| AvroValue::Record(vec![("block".into(), AvroValue::Long(block))]))
        .collect();
    assert_eq!(blocks, expected, "every event exactly once, in order");

    let snapshots = files(&root, "snapshot");
    assert_eq!(snapshots.len(), 3);
    for (window, (name, rows)) in snapshots.iter().enumerate() {
        assert_eq!(*name, window_name(window as i64));
        let stamps: Vec<_> = rows
            .iter()
            .map(|row| match row {
                AvroValue::Record(fields) => fields[0].1.clone(),
                _ => panic!("not a record"),
            })
            .collect();
        let start = (W0_S + window as i64 * 900) * SECOND;
        let expected: Vec<_> = (0..15)
            .map(|k| AvroValue::Long(start + k * 60 * SECOND))
            .collect();
        assert_eq!(
            stamps, expected,
            "one snapshot per minute, stamped on the minute"
        );
    }
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn follow_polls_and_restarts_publish_the_bounded_files_exactly_once() {
    let expected_root = temp_root("follow_expected");
    let last = 1_000 + 3 * WINDOW_BLOCKS - 1;
    bounded(&expected_root, 0..0, last).await;

    let root = temp_root("follow");
    let source = FakeSource { quiet: 0..0 };
    let settings = settings(&root, true);
    let mut sink = RecordingSink::default();
    let mut engine = Engine::open(venue(), &source, &settings, 1_000)
        .await
        .unwrap();
    let (mut crashed_mid_window, mut crashed_after_publish) = (false, false);
    while engine.next_block() <= last + 7 {
        let end = engine.next_block() + 6;
        engine
            .capture_to(&source, &settings, &mut sink, end)
            .await
            .unwrap();
        let crash = (!crashed_mid_window && end >= 2_000)
            || (!crashed_after_publish && (3_251..3_258).contains(&end));
        if crash {
            crashed_after_publish |= end >= 3_251;
            crashed_mid_window = true;
            // The buffered window is lost and re-fetched from the checkpoint.
            engine = Engine::open(venue(), &source, &settings, 1_000)
                .await
                .unwrap();
        }
    }
    assert!(crashed_mid_window && crashed_after_publish);
    let expected = files(&expected_root, "incremental");
    assert_eq!(files(&root, "incremental"), expected);
    assert_eq!(files(&root, "snapshot"), files(&expected_root, "snapshot"));
    let _ = fs::remove_dir_all(&expected_root);
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn windows_without_events_still_get_a_file() {
    let root = temp_root("quiet");
    let last = 1_000 + 3 * WINDOW_BLOCKS - 1;
    bounded(&root, 3_250..5_500, last).await;
    let incremental = files(&root, "incremental");
    assert_eq!(incremental.len(), 3);
    assert_eq!(incremental[1], (window_name(1), vec![]));
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn live_updates_start_after_catch_up_and_never_repeat_across_restarts() {
    let root = temp_root("live");
    let source = FakeSource { quiet: 0..0 };
    let settings = settings(&root, true);
    let mut sink = RecordingSink::default();
    let mut engine = Engine::open(venue(), &source, &settings, 1_000)
        .await
        .unwrap();
    engine
        .capture_to(&source, &settings, &mut sink, 1_500)
        .await
        .unwrap();
    assert!(sink.packets.is_empty(), "catch-up is not published");
    engine.start_live(&mut sink);
    engine
        .capture_to(&source, &settings, &mut sink, 3_400)
        .await
        .unwrap();
    // Restart: the open window is re-fetched silently, then live resumes.
    let mut engine = Engine::open(venue(), &source, &settings, 1_000)
        .await
        .unwrap();
    engine
        .capture_to(&source, &settings, &mut sink, 3_500)
        .await
        .unwrap();
    engine.start_live(&mut sink);
    engine
        .capture_to(&source, &settings, &mut sink, 3_600)
        .await
        .unwrap();

    let distinct: BTreeSet<_> = sink.packets.iter().collect();
    assert!(sink.packets.len() > 100);
    assert_eq!(
        sink.packets.len(),
        distinct.len(),
        "no packet published twice"
    );
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn verify_repairs_reach_the_checkpoint_that_carries_them() {
    let root = temp_root("verify");
    let source = FakeSource { quiet: 0..0 };
    let settings = settings(&root, true);
    let mut sink = RecordingSink::default();
    let repaired = 9_999;
    let repairing = || FakeVenue {
        repair: Some(repaired),
        ..venue()
    };

    // Cross the first window boundary, where `verify` repairs the book and the
    // checkpoint is written.
    let mut engine = Engine::open(repairing(), &source, &settings, 1_000)
        .await
        .unwrap();
    engine
        .capture_to(&source, &settings, &mut sink, 1_000 + WINDOW_BLOCKS + 49)
        .await
        .unwrap();

    // Restart mid-window: the resumed book must be the repaired one, so the
    // window published next opens on it.
    let mut engine = Engine::open(repairing(), &source, &settings, 1_000)
        .await
        .unwrap();
    engine
        .capture_to(&source, &settings, &mut sink, 1_000 + 3 * WINDOW_BLOCKS - 1)
        .await
        .unwrap();

    let snapshots = files(&root, "snapshot");
    let (_, rows) = snapshots
        .iter()
        .find(|(name, _)| *name == window_name(1))
        .expect("window 1 was published");
    let events = match &rows[0] {
        AvroValue::Record(fields) => fields[2].1.clone(),
        _ => panic!("not a record"),
    };
    assert_eq!(events, AvroValue::Long(repaired));
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn reconcile_runs_once_per_resume_and_never_on_a_fresh_start() {
    let root = temp_root("reconcile");
    let source = FakeSource { quiet: 0..0 };
    let settings = settings(&root, true);
    let mut sink = RecordingSink::default();
    let reconciled = Rc::new(RefCell::new(Vec::new()));
    let venue = || FakeVenue {
        reconciled: reconciled.clone(),
        ..venue()
    };

    let mut engine = Engine::open(venue(), &source, &settings, 1_000)
        .await
        .unwrap();
    assert!(
        reconciled.borrow().is_empty(),
        "a fresh start seeds instead of reconciling"
    );
    // Cross a window boundary so a checkpoint exists to resume from.
    let end = 1_000 + WINDOW_BLOCKS + 49;
    engine
        .capture_to(&source, &settings, &mut sink, end)
        .await
        .unwrap();

    let engine = Engine::open(venue(), &source, &settings, 1_000)
        .await
        .unwrap();
    assert_eq!(
        *reconciled.borrow(),
        [1_000 + WINDOW_BLOCKS - 1],
        "reconciled once, at the last published block"
    );
    assert_eq!(engine.next_block(), 1_000 + WINDOW_BLOCKS);
    let _ = fs::remove_dir_all(&root);
}
