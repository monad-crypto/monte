//! The archive Drake recording produces, pinned row by row.
//!
//! A change that alters the stored rows, their order, or the windows they
//! land in shows up here and nowhere else. Both paths into a book are pinned:
//! one run built purely from events, one seeded from the chain walk first.
//!
//! Regenerate with `REGENERATE_DRAKE_ARCHIVE=1` and read the diff: every
//! changed row should be explained by the change in hand.
use super::*;
use crate::onchain::engine::{Engine, EngineSettings};
use crate::onchain::live::LiveSink;
use crate::onchain::source::LogSource;
use crate::onchain::{BlockRef, MarketKey};
use apache_avro::{Codec, Reader, types::Value as AvroValue};
use serde_json::{Value as JsonValue, json};
use std::path::{Path, PathBuf};

const FIXTURE: &str = "../../tests/fixtures/drake_archive";
const SECOND_NS: i64 = 1_000_000_000;

#[derive(serde::Deserialize)]
struct Fixture {
    first_block: u64,
    last_offset: u64,
    start_timestamp_s: i64,
    logs: Vec<RpcLog>,
    /// Depth resting from before the recorded range, by market id, as the
    /// chain walk would read it: price levels of `(order id, size)`.
    resting: HashMap<String, RestingBook>,
}

#[derive(serde::Deserialize)]
struct RestingBook {
    bids: Vec<(u64, Vec<(u64, u64)>)>,
    asks: Vec<(u64, Vec<(u64, u64)>)>,
}

/// Serves the recorded chain: logs, headers derived one block per second, and
/// the resting depth the walk reads.
struct RecordedChain {
    first_block: u64,
    start_timestamp_s: i64,
    logs: Vec<RpcLog>,
    resting: HashMap<String, RestingBook>,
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

impl BookReader for &RecordedChain {
    async fn top_n_orders(
        &self,
        order_book: Address20,
        side: KnownSide,
        depth: u64,
        _block_number: u64,
    ) -> Result<Vec<HistoricalBookOrder>> {
        // The fake chain derives a market's book address from its id.
        let market_id = order_book[12..20]
            .iter()
            .fold(0u64, |acc, byte| (acc << 8) | *byte as u64)
            - 0x0b0000;
        let Some(book) = self.resting.get(&market_id.to_string()) else {
            return Ok(Vec::new());
        };
        let levels = match side {
            KnownSide::Buy => &book.bids,
            KnownSide::Sell => &book.asks,
        };
        Ok(levels
            .iter()
            .take(depth as usize)
            .flat_map(|(price, orders)| {
                orders.iter().map(|(order_id, size)| HistoricalBookOrder {
                    order_id: *order_id,
                    portfolio: [0x11; 20],
                    side,
                    price_raw: BigUint::from(*price),
                    size_raw: BigUint::from(*size),
                })
            })
            .collect())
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

/// The checked-in market list, with the book address the fake chain derives
/// and the scales `prepare_markets` would resolve.
fn markets() -> Vec<MarketConfig> {
    let raw = fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/config/drake-market-data.json"
    ))
    .expect("the checked-in Drake config");
    let config: DrakeMarketDataConfigFile =
        serde_json::from_slice(&raw).expect("valid Drake config");
    parse_market_specs(config.markets)
        .expect("markets")
        .into_iter()
        .map(|spec| {
            let scales = default_market_scales(spec.id)
                .expect("scales")
                .expect("every configured market has default scales");
            let mut order_book_address = [0u8; 20];
            order_book_address[12..20].copy_from_slice(&(0x0b0000u64 + spec.id).to_be_bytes());
            MarketConfig {
                id: spec.id,
                symbol: spec.symbol,
                order_book_address: spec.order_book_address.unwrap_or(order_book_address),
                price_scale: spec.price_scale.unwrap_or(scales.0),
                size_scale: spec.size_scale.unwrap_or(scales.1),
            }
        })
        .collect()
}

/// Every row of every dataset, keyed by market and file, as sorted JSON so a
/// diff points at the row that changed.
fn archive(root: &Path) -> JsonValue {
    let mut datasets = serde_json::Map::new();
    for dataset in ["order_events", "orderbook_snapshots"] {
        let mut markets = serde_json::Map::new();
        let base = root.join(DRAKE_DATA_DIR_NAME).join(dataset);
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

/// Record the recorded chain with the given walk depth and compare the
/// archive against `baseline`.
async fn recording_and_compare(snapshot_depth: u64, baseline: &str, regenerate_key: &str) {
    let raw = fs::read(fixture_path("logs.json")).expect("recorded chain");
    let fixture: Fixture = serde_json::from_slice(&raw).expect("valid recorded chain");
    let root = std::env::temp_dir().join(format!(
        "drake-archive-{snapshot_depth}-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&root);

    let source = RecordedChain {
        first_block: fixture.first_block,
        start_timestamp_s: fixture.start_timestamp_s,
        logs: fixture.logs,
        resting: fixture.resting,
    };
    let venue = DrakeVenue::new(
        &source,
        parse_address(DEFAULT_TRADING_ADDRESS).expect("trading address"),
        markets(),
        snapshot_depth,
        None,
        None,
        None,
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
    let expected_path = fixture_path(baseline);
    if std::env::var(regenerate_key).as_deref() == Ok("1") {
        fs::write(&expected_path, format!("{produced}\n")).expect("write baseline");
    }
    let expected = fs::read_to_string(&expected_path).expect("archive baseline");
    assert_eq!(
        produced.lines().collect::<Vec<_>>(),
        expected.trim_end().lines().collect::<Vec<_>>(),
        "the archive changed; regenerate with {regenerate_key}=1 and review the diff"
    );
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn recording_writes_the_expected_archive() {
    recording_and_compare(0, "archive.json", "REGENERATE_DRAKE_ARCHIVE").await;
}

#[tokio::test]
async fn recording_seeded_from_the_chain_writes_the_expected_archive() {
    recording_and_compare(5, "archive_seeded.json", "REGENERATE_DRAKE_ARCHIVE").await;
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
        std::env::temp_dir().join(format!("drake-recover-per-market-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let configs: Vec<_> = markets().into_iter().take(2).collect();
    assert_eq!(configs.len(), 2);
    let write = |config: &MarketConfig, index: i64, block: u64| {
        let mut book = DrakeMarketState::new(config.id);
        book.last_position = Some(PersistedPosition {
            block_number: block,
            log_index: 0,
            transaction_hash_hex: format!("0x{}", "00".repeat(32)),
        });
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
