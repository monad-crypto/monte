//! The archive Perpl recording produces, pinned row by row.
//!
//! The replay baseline in `tests/fixtures/perpl_book` pins what a consumer
//! makes of the archive; this pins the archive itself. A change that leaves
//! replayed signals untouched but alters the stored rows, their order, or the
//! windows they land in shows up here and nowhere else.
//!
//! Regenerate with `REGENERATE_PERPL_ARCHIVE=1` and read the diff: every
//! changed row should be explained by the change in hand.
use super::*;
use crate::onchain::engine::{Engine, EngineSettings};
use crate::onchain::live::LiveSink;
use crate::onchain::source::LogSource;
use crate::onchain::{BlockRef, MarketKey};
use apache_avro::{Codec, Reader, types::Value as AvroValue};
use serde_json::{Value as JsonValue, json};
use std::path::{Path, PathBuf};

const FIXTURE: &str = "../../tests/fixtures/perpl_archive";
const SECOND_NS: i64 = 1_000_000_000;

#[derive(serde::Deserialize)]
struct Fixture {
    first_block: u64,
    last_offset: u64,
    start_timestamp_s: i64,
    logs: Vec<RpcLog>,
}

/// Serves the recorded logs, and block headers derived the same way the fake
/// chain they came from derives them: one block per second.
struct RecordedChain {
    first_block: u64,
    start_timestamp_s: i64,
    logs: Vec<RpcLog>,
}

impl LogSource for RecordedChain {
    async fn logs(&self, _filters: &[JsonValue], from: u64, to: u64) -> Result<Vec<RpcLog>> {
        Ok(self
            .logs
            .iter()
            .filter(|log| {
                parse_hex_u64(&log.block_number).is_ok_and(|block| (from..=to).contains(&block))
            })
            .cloned()
            .collect())
    }

    async fn block(&self, number: u64) -> Result<BlockRef> {
        let offset = number as i64 - self.first_block as i64;
        Ok(BlockRef {
            number,
            hash: format!("0x{number:064x}"),
            timestamp_ns: (self.start_timestamp_s + offset) * SECOND_NS,
        })
    }
}

struct NoLive;

impl LiveSink for NoLive {
    fn publish(
        &mut self,
        _: &str,
        _: &str,
        _: &MarketKey,
        _: i64,
        _: i64,
        _: Vec<MarketDataUpdate>,
    ) {
    }
}

fn fixture_path(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(FIXTURE)
        .join(name)
}

/// Every row of every dataset, keyed by market and file, as sorted JSON so a
/// diff points at the row that changed.
fn archive(root: &Path) -> JsonValue {
    let mut datasets = serde_json::Map::new();
    for dataset in ["order_events", "orderbook_snapshots"] {
        let mut markets = serde_json::Map::new();
        let base = root.join(PERPL_DATA_DIR_NAME).join(dataset);
        let Ok(entries) = fs::read_dir(&base) else {
            continue;
        };
        let mut dirs: Vec<PathBuf> = entries.map(|e| e.unwrap().path()).collect();
        dirs.sort();
        for market in dirs {
            let mut files = Vec::new();
            collect(&market, &mut files);
            files.sort();
            let mut rows = Vec::new();
            for path in files {
                let name = path.file_name().unwrap().to_string_lossy().into_owned();
                for value in Reader::new(fs::File::open(&path).unwrap()).unwrap() {
                    rows.push(json!({ "file": name, "row": readable(&value.unwrap()) }));
                }
            }
            markets.insert(
                market.file_name().unwrap().to_string_lossy().into_owned(),
                JsonValue::Array(rows),
            );
        }
        datasets.insert(dataset.to_string(), JsonValue::Object(markets));
    }
    JsonValue::Object(datasets)
}

fn collect(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries {
        let path = entry.unwrap().path();
        match path.is_dir() {
            true => collect(&path, out),
            false => out.push(path),
        }
    }
}

/// Avro values as plain JSON, so the fixture reads as data rather than as a
/// Rust debug dump.
fn readable(value: &AvroValue) -> JsonValue {
    match value {
        AvroValue::Record(fields) => JsonValue::Object(
            fields
                .iter()
                .map(|(name, value)| (name.clone(), readable(value)))
                .collect(),
        ),
        AvroValue::Array(values) => JsonValue::Array(values.iter().map(readable).collect()),
        AvroValue::Union(_, value) => readable(value),
        AvroValue::Enum(_, name) => json!(name),
        AvroValue::Long(value) => json!(value),
        AvroValue::Int(value) => json!(value),
        AvroValue::String(value) => json!(value),
        AvroValue::Boolean(value) => json!(value),
        AvroValue::Null => JsonValue::Null,
        AvroValue::Fixed(_, bytes) | AvroValue::Bytes(bytes) => json!(hex(bytes)),
        AvroValue::Decimal(value) => {
            let bytes: Vec<u8> = value.try_into().expect("decimal bytes");
            json!(BigUint::from_bytes_be(&bytes).to_str_radix(10))
        }
        other => json!(format!("{other:?}")),
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[tokio::test]
async fn recording_writes_the_expected_archive() {
    let raw = fs::read(fixture_path("logs.json")).expect("recorded logs");
    let fixture: Fixture = serde_json::from_slice(&raw).expect("valid recorded logs");
    let root = std::env::temp_dir().join(format!("perpl-archive-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);

    let raw = fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/config/perpl-market-data.json"
    ))
    .expect("the checked-in Perpl config");
    let config: PerplMarketDataConfigFile =
        serde_json::from_slice(&raw).expect("valid Perpl config");
    let venue = PerplVenue::new(
        [
            0x34, 0xb6, 0x55, 0x2d, 0x57, 0xa3, 0x5a, 0x1d, 0x04, 0x2c, 0xca, 0xe1, 0x95, 0x1b,
            0xd1, 0xc3, 0x70, 0x11, 0x2a, 0x6f,
        ],
        parse_markets(config).expect("markets"),
        None,
        None,
        Duration::from_secs(60),
    );
    let settings = EngineSettings {
        root: &root,
        segment_ns: 900 * SECOND_NS,
        snapshot_ns: 60 * SECOND_NS,
        batch: 50,
        codec: Codec::Null,
        spool: None,
        follow: false,
    };
    let source = RecordedChain {
        first_block: fixture.first_block,
        start_timestamp_s: fixture.start_timestamp_s,
        logs: fixture.logs,
    };
    let last = fixture.first_block + fixture.last_offset;
    let mut engine = Engine::open(venue, &source, &settings, fixture.first_block)
        .await
        .expect("open");
    engine
        .record_to(&source, &settings, &mut NoLive, last)
        .await
        .expect("recording");
    // The recorded chain ends partway through its only window, which a
    // bounded run leaves unwritten; publish it anyway to pin the rows.
    engine.publish_open_window(&settings).expect("publish");

    let produced = serde_json::to_string_pretty(&archive(&root)).unwrap();
    let expected_path = fixture_path("archive.json");
    if std::env::var("REGENERATE_PERPL_ARCHIVE").as_deref() == Ok("1") {
        fs::write(&expected_path, format!("{produced}\n")).expect("write baseline");
    }
    let expected = fs::read_to_string(&expected_path).expect("archive baseline");
    assert_eq!(
        produced.lines().collect::<Vec<_>>(),
        expected.trim_end().lines().collect::<Vec<_>>(),
        "the archive changed; regenerate with REGENERATE_PERPL_ARCHIVE=1 and review the diff"
    );
    let _ = fs::remove_dir_all(&root);
}

/// Reproduce the archive the pinned test writes, into a fresh root.
async fn recorded_archive(root: &Path) -> PerplVenue {
    let raw = fs::read(fixture_path("logs.json")).expect("recorded logs");
    let fixture: Fixture = serde_json::from_slice(&raw).expect("valid recorded logs");
    let raw = fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/config/perpl-market-data.json"
    ))
    .expect("the checked-in Perpl config");
    let config: PerplMarketDataConfigFile =
        serde_json::from_slice(&raw).expect("valid Perpl config");
    let markets = parse_markets(config).expect("markets");
    let venue = PerplVenue::new(
        [
            0x34, 0xb6, 0x55, 0x2d, 0x57, 0xa3, 0x5a, 0x1d, 0x04, 0x2c, 0xca, 0xe1, 0x95, 0x1b,
            0xd1, 0xc3, 0x70, 0x11, 0x2a, 0x6f,
        ],
        markets.clone(),
        None,
        None,
        Duration::from_secs(60),
    );
    let settings = EngineSettings {
        root,
        segment_ns: 900 * SECOND_NS,
        snapshot_ns: 60 * SECOND_NS,
        batch: 50,
        codec: Codec::Null,
        spool: None,
        follow: false,
    };
    let source = RecordedChain {
        first_block: fixture.first_block,
        start_timestamp_s: fixture.start_timestamp_s,
        logs: fixture.logs,
    };
    let last = fixture.first_block + fixture.last_offset;
    let mut engine = Engine::open(venue, &source, &settings, fixture.first_block)
        .await
        .expect("open");
    engine
        .record_to(&source, &settings, &mut NoLive, last)
        .await
        .expect("recording");
    engine.publish_open_window(&settings).expect("publish");
    PerplVenue::new(
        [
            0x34, 0xb6, 0x55, 0x2d, 0x57, 0xa3, 0x5a, 0x1d, 0x04, 0x2c, 0xca, 0xe1, 0x95, 0x1b,
            0xd1, 0xc3, 0x70, 0x11, 0x2a, 0x6f,
        ],
        markets,
        None,
        None,
        Duration::from_secs(60),
    )
}

/// A recorder with no RPC cannot walk, so a resume still reads the archived
/// book. Without this the walk would be load-bearing for restarts, and a
/// recorder that has always run without an RPC would stop resuming.
#[tokio::test]
async fn a_resume_without_an_rpc_reads_the_archived_book() {
    let root = std::env::temp_dir().join(format!("perpl-resume-norpc-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let venue = recorded_archive(&root).await;

    let seed = venue
        .seed(&root, None)
        .await
        .expect("seed")
        .expect("the archive holds a book");
    // The frontier the archive names is the block the walk would have used.
    assert!(matches!(seed.at, SeedBlock::At(_)), "{:?}", seed.at);
    let resting: usize = seed.state.markets.iter().map(|m| m.orders.len()).sum();
    assert!(
        resting > 0,
        "the recorded archive should hold resting orders"
    );
    let _ = fs::remove_dir_all(&root);
}

/// Holding a run to the archive has to work for a resume too, not only for a
/// backfill, or the switch would not be a way back out of a bad walk.
#[tokio::test]
async fn perpl_seed_from_chain_false_holds_a_resume_to_the_archive() {
    let root = std::env::temp_dir().join(format!("perpl-resume-off-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let venue = recorded_archive(&root).await;

    // SAFETY: the suite is single-threaded over this variable.
    unsafe { std::env::set_var("PERPL_SEED_FROM_CHAIN", "false") };
    let seed = venue.seed(&root, None).await.expect("seed").expect("book");
    unsafe { std::env::remove_var("PERPL_SEED_FROM_CHAIN") };

    assert!(matches!(seed.at, SeedBlock::At(_)), "{:?}", seed.at);
    let _ = fs::remove_dir_all(&root);
}

/// A writer stopped partway through publishing a window left the second
/// market a window behind the first. Each market is read at its own newest
/// snapshot; recording resumes after the second's block, and the first is
/// reported ahead so the engine holds it back through its own.
#[test]
fn recovery_reads_each_market_at_its_own_newest_snapshot() {
    use crate::onchain::files::write_test_window;
    const WINDOW_NS: i64 = 900 * SECOND_NS;
    let window = |index: i64| {
        let start = 1_699_999_200_000_000_000 + index * WINDOW_NS;
        (start, start + WINDOW_NS)
    };
    let root =
        std::env::temp_dir().join(format!("perpl-recover-per-market-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let raw = fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/config/perpl-market-data.json"
    ))
    .expect("the checked-in Perpl config");
    let config: PerplMarketDataConfigFile =
        serde_json::from_slice(&raw).expect("valid Perpl config");
    let configs: Vec<_> = parse_markets(config)
        .expect("markets")
        .into_iter()
        .take(2)
        .collect();
    assert_eq!(configs.len(), 2);
    let write = |config: &MarketConfig, index: i64, block: u64| {
        let book = PerplMarketState {
            market_id: config.id,
            last_position: Some(PersistedPosition {
                block_number: block,
                log_index: 0,
                transaction_hash_hex: String::new(),
            }),
            ..Default::default()
        };
        let (start, end) = window(index);
        let row = build_snapshot_avro(start, block, &book, config).unwrap();
        write_test_window(
            market_data_partition_root(&root, "orderbook_snapshots", config.id),
            snapshot_schema(),
            (start, end),
            &[row],
        );
    };
    write(&configs[0], 0, 10);
    write(&configs[0], 1, 20);
    write(&configs[1], 0, 10);

    let seed = recover(&root, &configs, i64::MAX).unwrap().unwrap();
    assert_eq!(seed.at, SeedBlock::At(10));
    assert_eq!(seed.ahead, [(0, 20)]);
    let positions: Vec<_> = seed
        .state
        .markets
        .iter()
        .map(|market| market.last_position.as_ref().map(|at| at.block_number))
        .collect();
    assert_eq!(positions, [Some(20), Some(10)]);
    let _ = fs::remove_dir_all(&root);
}
