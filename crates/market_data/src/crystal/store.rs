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
use crate::avro_files::{DAY_NS, floor_to_utc_day_start};
use anyhow::{Context, Result, bail, ensure};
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

/// Publish the events found while checking one block range, split on UTC day
/// boundaries so the shared day-partitioned discovery can find them.
///
/// `range_ns` holds the timestamps of the first and last blocks checked. Files
/// are named `{start_ns}_{stop_ns}.avro` after that range, clamped to the file's
/// UTC day, rather than after the first and last events: consecutive batches
/// whose events share a (one-second) timestamp would otherwise get the same
/// name. Each file is announced to `spool` (the segment spool) when set.
pub(crate) fn write_incrementals(
    root: &Path,
    market_address: &str,
    events: &[StoredEvent],
    range_ns: (i64, i64),
    spool: Option<&Path>,
) -> Result<()> {
    if events.is_empty() {
        return Ok(());
    }
    let base = partition_root(root, "incremental", market_address);
    let mut start = 0;
    while start < events.len() {
        let day_start_ns = floor_to_utc_day_start(events[start].timestamp_ns);
        let count = events[start..]
            .iter()
            .take_while(|e| floor_to_utc_day_start(e.timestamp_ns) == day_start_ns)
            .count();
        let group = &events[start..start + count];
        let dir = dated_dir(&base, day_start_ns)?;
        // Clamp to the day, and never exclude an event even if block timestamps
        // and event timestamps disagree.
        let start_ns = range_ns.0.max(day_start_ns).min(group[0].timestamp_ns);
        let stop_ns = range_ns
            .1
            .min(day_start_ns + DAY_NS - 1)
            .max(group[count - 1].timestamp_ns);
        let name = format!("{start_ns}_{stop_ns}.avro");
        let matches = |path: &Path| Ok(read_incremental_file(path)? == group);
        let window = (start_ns, stop_ns);
        write_records(&dir, &name, &INCREMENTAL, group, window, matches, spool)?;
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
    let matches = |path: &Path| Ok(read_snapshot_file(path)? == rows);
    let window = (timestamp_ns, timestamp_ns);
    write_records(&dir, &name, &SNAPSHOT, rows, window, matches, spool)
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
    window: (i64, i64),
    matches_existing: impl FnOnce(&Path) -> Result<bool>,
    spool: Option<&Path>,
) -> Result<()> {
    fs::create_dir_all(dir)?;
    let path = dir.join(name);
    if !path.exists() {
        publish_records(dir, name, &path, schema, rows)?;
    } else {
        // A restarted service may republish a batch it already wrote; that is
        // only harmless if the contents match. Skipping different rows would
        // silently lose them, so fail instead: after a restart the batch is
        // re-cut from the checkpoint and normally gets a different name.
        ensure!(
            matches_existing(&path)?,
            "refusing to skip {}: the existing file has different contents",
            path.display()
        );
    }
    // Announce even an existing file: re-announcing repairs a file whose event
    // was lost to a crash. Ingestion upserts by object key, so duplicates are
    // harmless.
    if let Some(spool) = spool {
        crate::avro_files::write_segment_spool_event(spool, &path, window.0, window.1)?;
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
#[path = "store_tests.rs"]
mod tests;
