//! Throughput of the per-row buffer path. Run with
//! `cargo test -p algo-mm-market-data --release engine_row_throughput -- --ignored --nocapture`.
use super::*;
use crate::onchain::{BlockOutput, DatasetSpec, Datasets, MarketKey, Seed};
use algo_mm_engine::MarketDataUpdate;
use apache_avro::Schema;
use serde_json::{Value as JsonValue, json};
use std::{fs, sync::LazyLock};

const SECOND: i64 = 1_000_000_000;
const W0_S: i64 = 1_789_999_200;
/// Logs per block, so a run is dominated by the per-row path rather than by
/// block lookups or file writes.
const LOGS_PER_BLOCK: usize = 64;
const MARKETS: usize = 4;
const BLOCKS: u64 = 4_500;

static ROW: LazyLock<Schema> = LazyLock::new(|| {
    Schema::parse_str(r#"{"type":"record","name":"Row","fields":[{"name":"block","type":"long"}]}"#)
        .unwrap()
});

fn timestamp_s(block: u64) -> i64 {
    W0_S + ((block as i64 - 1_000) * 2).div_euclid(5)
}

struct BenchSource;

impl LogSource for BenchSource {
    async fn logs(&self, _filters: &[JsonValue], from: u64, to: u64) -> Result<Vec<RpcLog>> {
        let mut logs = Vec::with_capacity((to - from + 1) as usize * LOGS_PER_BLOCK);
        for block in from..=to {
            for index in 0..LOGS_PER_BLOCK {
                logs.push(RpcLog {
                    address: None,
                    topics: vec![],
                    data: "0x".into(),
                    block_number: format!("0x{block:x}"),
                    transaction_index: "0x0".into(),
                    log_index: format!("0x{index:x}"),
                    transaction_hash: "0x00".into(),
                    block_hash: Some(format!("0x{block:x}")),
                    block_timestamp: Some(format!("0x{:x}", timestamp_s(block))),
                    removed: Some(false),
                    received_timestamp_ns: None,
                });
            }
        }
        Ok(logs)
    }

    async fn block(&self, number: u64) -> Result<BlockRef> {
        Ok(BlockRef {
            number,
            hash: format!("0x{number:064x}"),
            timestamp_ns: timestamp_s(number) * SECOND,
        })
    }
}

/// Market dirs are contract addresses, so the key is a 42-character string:
/// what a clone-per-row would actually cost.
struct BenchVenue {
    markets: Vec<MarketKey>,
}

impl OnchainVenue for BenchVenue {
    type State = i64;

    fn exchange(&self) -> &'static str {
        "BENCH"
    }
    fn market_type(&self) -> &'static str {
        "spot"
    }
    fn datasets(&self) -> Datasets {
        Datasets {
            root_dir: "bench",
            incremental: DatasetSpec {
                name: "incremental",
                schema: &ROW,
            },
            snapshot: DatasetSpec {
                name: "snapshot",
                schema: &ROW,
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
    async fn seed(
        &self,
        _root: &std::path::Path,
        _at: Option<&BlockRef>,
    ) -> Result<Option<Seed<i64>>> {
        Ok(None)
    }
    fn apply_block(
        &mut self,
        state: &mut i64,
        block: &BlockRef,
        logs: &[RpcLog],
    ) -> Result<BlockOutput> {
        let mut output = BlockOutput::default();
        for (index, _) in logs.iter().enumerate() {
            *state += 1;
            let row =
                AvroValue::Record(vec![("block".into(), AvroValue::Long(block.number as i64))]);
            output.rows.push((index % MARKETS, row));
        }
        Ok(output)
    }
    fn snapshot(
        &self,
        _state: &i64,
        _market: usize,
        at: &BlockRef,
        _timestamp_ns: i64,
    ) -> Result<Option<AvroValue>> {
        Ok(Some(AvroValue::Record(vec![(
            "block".into(),
            AvroValue::Long(at.number as i64),
        )])))
    }
    fn live_snapshot(&self, _: &i64, _: usize, _: i64) -> Option<MarketDataUpdate> {
        None
    }
}

struct NoLive;

impl LiveSink for NoLive {
    fn publish(&mut self, _: &str, _: &str, _: &MarketKey, _: i64, _: Vec<MarketDataUpdate>) {}
}

#[tokio::test]
#[ignore]
async fn engine_row_throughput() {
    let root = std::env::temp_dir().join(format!("onchain_bench_{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let markets = (0..MARKETS)
        .map(|n| {
            let dir = format!("0x{:040x}", 0x1111_1111u64 + n as u64);
            MarketKey {
                instrument: format!("BENCH.M{n}"),
                symbol: format!("M{n}"),
                dir,
            }
        })
        .collect();
    let settings = EngineSettings {
        root: &root,
        segment_ns: 900 * SECOND,
        snapshot_ns: 60 * SECOND,
        batch: 100,
        codec: Codec::Null,
        spool: None,
        follow: false,
    };
    let source = BenchSource;
    let mut engine = Engine::open(BenchVenue { markets }, &source, &settings, 1_000)
        .await
        .unwrap();

    let started = std::time::Instant::now();
    engine
        .capture_to(&source, &settings, &mut NoLive, 1_000 + BLOCKS - 1)
        .await
        .unwrap();
    engine.finish(&source, &settings).await.unwrap();
    let elapsed = started.elapsed();

    let rows = BLOCKS as usize * LOGS_PER_BLOCK;
    println!(
        "BENCH rows={rows} elapsed_ms={:.1} ns_per_row={:.1}",
        elapsed.as_secs_f64() * 1e3,
        elapsed.as_nanos() as f64 / rows as f64
    );
    let _ = fs::remove_dir_all(&root);
}
