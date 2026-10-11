//! On-disk format for the order-by-order Crystal feed.
//!
//! Two typed Avro datasets under `{root}/crystal/`:
//! - `incremental/{market_address}/{YYYY}/{MM}/{DD}/{first}_{last}.avro` — one
//!   row per order event (OrdersUpdated entry or Fill), in chain order.
//! - `snapshot/{market_address}/{YYYY}/{MM}/{DD}/{ts}_{ts}.avro` — a full
//!   per-order resting book at a pinned block, used to seed replay.
//!
//! Sizes are stored as raw venue units (decimal strings), so decoding is exact;
//! the replay layer converts to base units using the market's decimals.
use anyhow::{Context, Result, bail};
use apache_avro::{Codec, Reader, Schema, Writer};
use chrono::{Datelike, TimeZone, Utc};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, OpenOptions},
    io::BufWriter,
    path::{Path, PathBuf},
    sync::LazyLock,
};

pub(crate) const INCREMENTAL_SCHEMA: &str =
    include_str!("../../schemas/crystal_market_event.avsc");
pub(crate) const SNAPSHOT_SCHEMA: &str =
    include_str!("../../schemas/crystal_orderbook_snapshot.avsc");

static INCREMENTAL: LazyLock<Schema> =
    LazyLock::new(|| Schema::parse_str(INCREMENTAL_SCHEMA).expect("valid incremental schema"));
static SNAPSHOT: LazyLock<Schema> =
    LazyLock::new(|| Schema::parse_str(SNAPSHOT_SCHEMA).expect("valid snapshot schema"));

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum StoredSide {
    Buy,
    Sell,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum StoredEventType {
    OrderPlaced,
    OrderCanceled,
    OrderDecreased,
    Fill,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredEvent {
    pub timestamp_ns: i64,
    pub block_number: i64,
    pub transaction_index: Option<i64>,
    pub log_index: i64,
    pub transaction_hash: Option<String>,
    pub event_type: StoredEventType,
    pub side: StoredSide,
    pub price_raw: String,
    pub order_id: String,
    pub size_raw: Option<String>,
    pub fill_raw: Option<String>,
    pub remaining_raw: Option<String>,
    #[serde(default)]
    pub maker: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredSnapshotOrder {
    pub side: StoredSide,
    pub price_raw: String,
    pub order_id: String,
    pub size_raw: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredSnapshot {
    pub snapshot_timestamp_ns: i64,
    pub block_number: i64,
    pub block_hash: String,
    pub orders: Vec<StoredSnapshotOrder>,
}

use super::normalize::CrystalBlockContext;
use super::order_events::CrystalOrderEvent;
use algo_mm_core::Side;

fn to_stored_side(side: Side) -> StoredSide {
    match side {
        Side::Buy => StoredSide::Buy,
        Side::Sell => StoredSide::Sell,
    }
}

fn from_stored_side(side: StoredSide) -> Side {
    match side {
        StoredSide::Buy => Side::Buy,
        StoredSide::Sell => Side::Sell,
    }
}

/// Encode a decoded order event plus its block context for storage. Order ids
/// are the raw on-chain pointer; the replay normalizer rebuilds the feed key
/// `"{price_raw}:{order_id}"` from the event.
pub(crate) fn to_stored_event(
    event: &CrystalOrderEvent,
    ctx: &CrystalBlockContext,
    maker: &str,
) -> StoredEvent {
    let base = |event_type, side, price_raw: u128, order_id: u128| StoredEvent {
        timestamp_ns: ctx.timestamp_ns as i64,
        block_number: ctx.block_number as i64,
        transaction_index: ctx.transaction_index.map(|index| index as i64),
        log_index: ctx.log_index as i64,
        transaction_hash: ctx.transaction_hash.clone(),
        event_type,
        side: to_stored_side(side),
        price_raw: price_raw.to_string(),
        order_id: order_id.to_string(),
        size_raw: None,
        fill_raw: None,
        remaining_raw: None,
        maker: String::new(),
    };
    match *event {
        CrystalOrderEvent::Place {
            side,
            price_raw,
            order_id,
            size_raw,
        } => StoredEvent {
            size_raw: Some(size_raw.to_string()),
            ..base(StoredEventType::OrderPlaced, side, price_raw, order_id)
        },
        CrystalOrderEvent::Cancel {
            side,
            price_raw,
            order_id,
            size_raw,
        } => StoredEvent {
            size_raw: Some(size_raw.to_string()),
            ..base(StoredEventType::OrderCanceled, side, price_raw, order_id)
        },
        CrystalOrderEvent::Decrease {
            side,
            price_raw,
            order_id,
            removed_raw,
        } => StoredEvent {
            size_raw: Some(removed_raw.to_string()),
            ..base(StoredEventType::OrderDecreased, side, price_raw, order_id)
        },
        CrystalOrderEvent::Fill {
            maker_side,
            price_raw,
            order_id,
            fill_raw,
            remaining_raw,
        } => StoredEvent {
            fill_raw: Some(fill_raw.to_string()),
            remaining_raw: Some(remaining_raw.to_string()),
            maker: maker.to_owned(),
            ..base(StoredEventType::Fill, maker_side, price_raw, order_id)
        },
    }
}

/// Reconstruct a decoded event, its block context, and the maker address from a
/// stored row.
pub(crate) fn from_stored_event(
    row: &StoredEvent,
) -> Result<(CrystalOrderEvent, CrystalBlockContext, String)> {
    let price_raw: u128 = row.price_raw.parse().context("invalid stored price")?;
    let order_id: u128 = row.order_id.parse().context("invalid stored order id")?;
    let side = from_stored_side(row.side);
    let size = |value: &Option<String>, field: &str| -> Result<u128> {
        value
            .as_ref()
            .with_context(|| format!("missing stored {field}"))?
            .parse()
            .with_context(|| format!("invalid stored {field}"))
    };
    let event = match row.event_type {
        StoredEventType::OrderPlaced => CrystalOrderEvent::Place {
            side,
            price_raw,
            order_id,
            size_raw: size(&row.size_raw, "size")?,
        },
        StoredEventType::OrderCanceled => CrystalOrderEvent::Cancel {
            side,
            price_raw,
            order_id,
            size_raw: size(&row.size_raw, "size")?,
        },
        StoredEventType::OrderDecreased => CrystalOrderEvent::Decrease {
            side,
            price_raw,
            order_id,
            removed_raw: size(&row.size_raw, "size")?,
        },
        StoredEventType::Fill => CrystalOrderEvent::Fill {
            maker_side: side,
            price_raw,
            order_id,
            fill_raw: size(&row.fill_raw, "fill")?,
            remaining_raw: size(&row.remaining_raw, "remaining")?,
        },
    };
    let ctx = CrystalBlockContext {
        timestamp_ns: row.timestamp_ns as u64,
        block_number: row.block_number as u64,
        transaction_index: row.transaction_index.map(|index| index as u64),
        log_index: row.log_index as u64,
        transaction_hash: row.transaction_hash.clone(),
    };
    Ok((event, ctx, row.maker.clone()))
}

fn partition_root(root: &Path, dataset: &str, market_address: &str) -> PathBuf {
    root.join("crystal").join(dataset).join(market_address)
}

fn dated_dir(root: &Path, timestamp_ns: i64) -> Result<PathBuf> {
    let date = Utc.timestamp_nanos(timestamp_ns);
    Ok(root.join(format!(
        "{:04}/{:02}/{:02}",
        date.year(),
        date.month(),
        date.day()
    )))
}

/// Publish a batch of incremental events, split on UTC day boundaries so the
/// shared day-partitioned discovery can find them. Files are named
/// `{first_ns}_{last_ns}.avro`; publication never overwrites an existing file.
/// Each file is announced to `spool` (the segment spool) when set.
pub(crate) fn write_incrementals(
    root: &Path,
    market_address: &str,
    events: &[StoredEvent],
    spool: Option<&Path>,
) -> Result<()> {
    if events.is_empty() {
        return Ok(());
    }
    let base = partition_root(root, "incremental", market_address);
    let mut start = 0;
    while start < events.len() {
        let day = events[start].timestamp_ns.div_euclid(crate::avro_files::DAY_NS);
        let count = events[start..]
            .iter()
            .take_while(|e| e.timestamp_ns.div_euclid(crate::avro_files::DAY_NS) == day)
            .count();
        let group = &events[start..start + count];
        let dir = dated_dir(&base, group[0].timestamp_ns)?;
        let (first_ns, last_ns) = (group[0].timestamp_ns, group[count - 1].timestamp_ns);
        let name = format!("{first_ns}_{last_ns}.avro");
        write_records(&dir, &name, &INCREMENTAL, group, spool, first_ns, last_ns)?;
        start += count;
    }
    Ok(())
}

/// Publish one full-book snapshot to its own single-record file.
pub(crate) fn write_snapshot(
    root: &Path,
    market_address: &str,
    snapshot: &StoredSnapshot,
    spool: Option<&Path>,
) -> Result<()> {
    let base = partition_root(root, "snapshot", market_address);
    let timestamp_ns = snapshot.snapshot_timestamp_ns;
    let dir = dated_dir(&base, timestamp_ns)?;
    let name = format!("{timestamp_ns}_{timestamp_ns}.avro");
    let rows = std::slice::from_ref(snapshot);
    let (start_ns, stop_ns) = (timestamp_ns, timestamp_ns);
    write_records(&dir, &name, &SNAPSHOT, rows, spool, start_ns, stop_ns)
}

/// Avro OCF codec from `AVRO_CODEC`, matching the other market-data writers
/// (default `zstandard`).
fn configured_codec() -> Result<Codec> {
    match std::env::var("AVRO_CODEC") {
        Ok(value) => match value.trim().to_ascii_lowercase().as_str() {
            "null" => Ok(Codec::Null),
            "deflate" => Ok(Codec::Deflate),
            "zstandard" | "zstd" => Ok(Codec::Zstandard(Default::default())),
            other => bail!("unsupported AVRO_CODEC {other}"),
        },
        Err(_) => Ok(Codec::Zstandard(Default::default())),
    }
}

fn write_records<T: Serialize>(
    dir: &Path,
    name: &str,
    schema: &Schema,
    rows: &[T],
    spool: Option<&Path>,
    start_ns: i64,
    stop_ns: i64,
) -> Result<()> {
    fs::create_dir_all(dir)?;
    let path = dir.join(name);
    if !path.exists() {
        publish_records(dir, name, &path, schema, rows)?;
    }
    // Announce even an existing file: a restarted follow-mode service may
    // re-process the last batches before its resume point (same events, same
    // file name), and re-announcing repairs a file whose event was lost to a
    // crash. Ingestion upserts by object key, so duplicates are harmless.
    if let Some(spool) = spool {
        crate::avro_files::write_segment_spool_event(spool, &path, start_ns, stop_ns)?;
    }
    Ok(())
}

fn publish_records<T: Serialize>(
    dir: &Path,
    name: &str,
    path: &Path,
    schema: &Schema,
    rows: &[T],
) -> Result<()> {
    let temporary = dir.join(format!(".{name}.partial"));
    let file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&temporary)?;
    let mut writer = Writer::builder()
        .schema(schema)
        .writer(BufWriter::new(file))
        .codec(configured_codec()?)
        .build();
    for row in rows {
        writer.append_ser(row)?;
    }
    let mut output = writer.into_inner()?;
    std::io::Write::flush(&mut output)?;
    output.get_ref().sync_all()?;
    fs::hard_link(&temporary, path)?;
    fs::remove_file(temporary)?;
    Ok(())
}

pub(crate) fn incremental_partition_root(root: &Path, market_address: &str) -> PathBuf {
    partition_root(root, "incremental", market_address)
}

pub(crate) fn snapshot_partition_root(root: &Path, market_address: &str) -> PathBuf {
    partition_root(root, "snapshot", market_address)
}

/// Block number of the most recent snapshot already captured for a market, used
/// to resume follow-mode capture after a restart. `None` if no snapshot exists.
pub(crate) fn latest_snapshot_block(root: &Path, market_address: &str) -> Result<Option<u64>> {
    let files = crate::avro_files::discover_avro_files_at_or_before(
        &snapshot_partition_root(root, market_address),
        i64::MAX,
    )?;
    // discover_avro_files_at_or_before returns most-recent first.
    for path in files {
        if let Some(snapshot) = read_snapshot_file(&path)?.into_iter().next_back() {
            return Ok(Some(u64::try_from(snapshot.block_number)?));
        }
    }
    Ok(None)
}

pub(crate) fn read_incremental_file(path: &Path) -> Result<Vec<StoredEvent>> {
    let file = fs::File::open(path)
        .with_context(|| format!("failed to open {}", path.display()))?;
    let reader = Reader::new(file).with_context(|| format!("failed to read {}", path.display()))?;
    let mut events = Vec::new();
    for value in reader {
        let value = value.with_context(|| format!("failed to decode {}", path.display()))?;
        events.push(apache_avro::from_value(&value).context("invalid CrystalMarketEvent")?);
    }
    Ok(events)
}

pub(crate) fn read_snapshot_file(path: &Path) -> Result<Vec<StoredSnapshot>> {
    let file = fs::File::open(path)
        .with_context(|| format!("failed to open {}", path.display()))?;
    let reader = Reader::new(file).with_context(|| format!("failed to read {}", path.display()))?;
    let mut snapshots = Vec::new();
    for value in reader {
        let value = value.with_context(|| format!("failed to decode {}", path.display()))?;
        snapshots
            .push(apache_avro::from_value(&value).context("invalid CrystalOrderBookSnapshot")?);
    }
    Ok(snapshots)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn incremental_and_snapshot_roundtrip() {
        let dir = std::env::temp_dir().join(format!("crystal_store_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let addr = "0xabc";
        let events = vec![
            StoredEvent {
                timestamp_ns: 1_700_000_000_000_000_000,
                block_number: 10,
                transaction_index: Some(0),
                log_index: 3,
                transaction_hash: Some("0xhash".into()),
                event_type: StoredEventType::OrderPlaced,
                side: StoredSide::Buy,
                price_raw: "26819000".into(),
                order_id: "26819000:2199023255554".into(),
                size_raw: Some("2000000".into()),
                fill_raw: None,
                remaining_raw: None,
                maker: String::new(),
            },
            StoredEvent {
                timestamp_ns: 1_700_000_000_000_000_000,
                block_number: 10,
                transaction_index: Some(1),
                log_index: 5,
                transaction_hash: None,
                event_type: StoredEventType::Fill,
                side: StoredSide::Buy,
                price_raw: "26819000".into(),
                order_id: "26819000:2199023255554".into(),
                size_raw: None,
                fill_raw: Some("600000".into()),
                remaining_raw: Some("1400000".into()),
                maker: "0xowner".into(),
            },
        ];
        write_incrementals(&dir, addr, &events, None).unwrap();
        let files = crate::avro_files::discover_avro_files(
            &incremental_partition_root(&dir, addr),
            1_699_000_000_000_000_000,
            1_701_000_000_000_000_000,
        )
        .unwrap();
        assert_eq!(files.len(), 1);
        let read = read_incremental_file(&files[0]).unwrap();
        assert_eq!(read, events);

        let snapshot = StoredSnapshot {
            snapshot_timestamp_ns: 1_700_000_000_000_000_000,
            block_number: 10,
            block_hash: "0xblock".into(),
            orders: vec![StoredSnapshotOrder {
                side: StoredSide::Sell,
                price_raw: "26839000".into(),
                order_id: "26839000:7".into(),
                size_raw: "14364374437372559884288".into(),
            }],
        };
        write_snapshot(&dir, addr, &snapshot, None).unwrap();
        let snap_files = crate::avro_files::discover_avro_files_at_or_before(
            &snapshot_partition_root(&dir, addr),
            i64::MAX,
        )
        .unwrap();
        assert_eq!(snap_files.len(), 1);
        let read_snap = read_snapshot_file(&snap_files[0]).unwrap();
        assert_eq!(read_snap, vec![snapshot]);

        // Idempotent re-write: no error, no duplicate files.
        write_incrementals(&dir, addr, &events, None).unwrap();
        write_snapshot(&dir, addr, &read_snap[0], None).unwrap();
        let inc_again = crate::avro_files::discover_avro_files(
            &incremental_partition_root(&dir, addr),
            1_699_000_000_000_000_000,
            1_701_000_000_000_000_000,
        )
        .unwrap();
        assert_eq!(inc_again.len(), 1);

        // Resume helper reads the latest snapshot's block.
        assert_eq!(latest_snapshot_block(&dir, addr).unwrap(), Some(10));

        let _ = fs::remove_dir_all(&dir);
    }

    fn spool_events(spool: &Path) -> Vec<serde_json::Value> {
        let mut events: Vec<serde_json::Value> = fs::read_dir(spool)
            .unwrap()
            .map(|entry| serde_json::from_slice(&fs::read(entry.unwrap().path()).unwrap()).unwrap())
            .collect();
        events.sort_by_key(|event| event["local_path"].as_str().unwrap().to_owned());
        events
    }

    #[test]
    fn published_files_are_announced_to_the_segment_spool() {
        let dir = std::env::temp_dir().join(format!("crystal_spool_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let (root, spool) = (dir.join("market_data"), dir.join("spool"));
        let addr = "0xabc";
        let day = 1_700_000_000_000_000_000;
        let event = |timestamp_ns: i64, block_number: i64| StoredEvent {
            timestamp_ns,
            block_number,
            transaction_index: Some(0),
            log_index: 0,
            transaction_hash: None,
            event_type: StoredEventType::OrderPlaced,
            side: StoredSide::Buy,
            price_raw: "26819000".into(),
            order_id: "26819000:1".into(),
            size_raw: Some("2000000".into()),
            fill_raw: None,
            remaining_raw: None,
            maker: String::new(),
        };
        // Straddles a UTC midnight, so the batch publishes two files.
        let midnight = crate::avro_files::next_utc_day_start(day);
        let events = vec![event(midnight - 5, 10), event(midnight + 5, 11)];
        let snapshot = StoredSnapshot {
            snapshot_timestamp_ns: day,
            block_number: 9,
            block_hash: "0xblock".into(),
            orders: vec![],
        };
        write_incrementals(&root, addr, &events, Some(&spool)).unwrap();
        write_snapshot(&root, addr, &snapshot, Some(&spool)).unwrap();

        let announced = spool_events(&spool);
        let file = |dataset: PathBuf, date: &str, ns: i64| {
            (dataset.join(date).join(format!("{ns}_{ns}.avro")), ns)
        };
        let incremental = incremental_partition_root(&root, addr);
        let expected = [
            file(incremental.clone(), "2023/11/14", midnight - 5),
            file(incremental, "2023/11/15", midnight + 5),
            file(snapshot_partition_root(&root, addr), "2023/11/14", day),
        ];
        assert_eq!(announced.len(), expected.len());
        for (event, (path, timestamp_ns)) in announced.iter().zip(&expected) {
            assert!(path.exists(), "{} was not published", path.display());
            assert_eq!(event["local_path"], path.to_string_lossy().as_ref());
            assert_eq!(event["segment_start_ns"], *timestamp_ns);
            assert_eq!(event["segment_end_ns"], *timestamp_ns);
        }

        // Re-publishing an existing file re-announces it without rewriting it.
        write_snapshot(&root, addr, &snapshot, Some(&spool)).unwrap();
        assert_eq!(spool_events(&spool).len(), expected.len() + 1);

        let _ = fs::remove_dir_all(&dir);
    }
}
