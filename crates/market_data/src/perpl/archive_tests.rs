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
    fn publish(&mut self, _: &str, _: &str, _: &MarketKey, _: i64, _: Vec<MarketDataUpdate>) {}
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
