//! Replay for venues that archive absolute level changes: Binance, Bybit,
//! OKX, Coinbase and Lighter.
//!
//! Their event streams share one payload union (snapshot, level changes,
//! trade), so one reader serves them all. Each event replays as the live
//! stream carries it: a venue snapshot of aggregate levels in the order the
//! venue sent them, and level changes with the quantity after and nothing
//! else. The feed builds the book from them, as it does live.

use super::avro_cursor::read_records;
use super::continuation::ReplayContinuation;
use crate::avro_files::{discover_avro_files, ensure_avro_files_cover_end};
use crate::level_events::{ArchivedTradeSide, Level, LevelChange};
use algo_mm_core::{InstrumentId, Side, Timestamp};
use algo_mm_engine::{BookSnapshot, MarketDataPacket, MarketDataUpdate};
use algo_mm_feed::{BookUpdate, FeedBookLevel, MultiLevelBookUpdate, TradeUpdate};
use anyhow::{Context, Result, bail};
use apache_avro::types::Value as AvroValue;
use std::path::Path;

#[cfg(feature = "profiling")]
use super::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};
use super::{
    array_field_at, collect_packets, double_field_at, long_field_at, record_fields, side_field_at,
    union_record_field_at,
};

/// Where a venue's event stream differs: its record layout and the side its
/// trades carry.
pub(super) struct LevelArchive {
    /// The venue as error messages name it.
    pub venue: &'static str,
    pub received_timestamp_field: usize,
    pub payload_field: usize,
    pub trade_side: ArchivedTradeSide,
}

/// The continuation is unused: each event replays on its own, so a chunk
/// needs nothing from the one before it.
#[allow(clippy::too_many_arguments)]
pub(super) fn load_level_packets(
    archive: &LevelArchive,
    partition_root: &Path,
    instrument: &InstrumentId,
    start_ns: Timestamp,
    end_ns: Timestamp,
    require_end_coverage: bool,
    _continuation: Option<&mut ReplayContinuation>,
    #[cfg(feature = "profiling")] mut profile: Option<&mut HistoricalReplayProfile>,
) -> Result<Vec<MarketDataPacket>> {
    let start_ns = i64::try_from(start_ns).context("start_ts exceeds i64")?;
    let end_ns = i64::try_from(end_ns).context("end_ts exceeds i64")?;
    #[cfg(feature = "profiling")]
    let avro_start = replay_profile_start(profile.as_deref());
    let paths = discover_avro_files(partition_root, start_ns, end_ns)?;
    if require_end_coverage {
        ensure_avro_files_cover_end(&paths, end_ns, instrument.as_str())?;
    }
    let mut events = Vec::new();
    for path in paths {
        read_event_file(archive, &path, start_ns, end_ns, &mut events)?;
    }
    #[cfg(feature = "profiling")]
    record_replay_avro_read(profile.as_deref_mut(), avro_start, events.len());

    collect_packets(
        events,
        |event| event.timestamp_ns,
        end_ns,
        |event| event.into_updates(instrument.clone()),
        #[cfg(feature = "profiling")]
        profile.as_deref_mut(),
    )
}

#[derive(Clone, Debug)]
pub(super) struct LevelEvent {
    pub timestamp_ns: i64,
    pub kind: LevelEventKind,
}

#[derive(Clone, Debug)]
pub(super) enum LevelEventKind {
    Snapshot {
        bids: Vec<Level>,
        asks: Vec<Level>,
    },
    L2Update {
        changes: Vec<LevelChange>,
    },
    Trade {
        /// The aggressor side.
        side: Side,
        price: f64,
        size: f64,
    },
}

impl LevelEvent {
    /// The updates a live consumer builds from the same event's live stream
    /// envelope (`LevelPayload::live_updates`).
    pub(super) fn into_updates(self, instrument: InstrumentId) -> Result<Vec<MarketDataUpdate>> {
        let timestamp =
            Timestamp::try_from(self.timestamp_ns).context("market-data timestamp is negative")?;
        match self.kind {
            LevelEventKind::Snapshot { bids, asks } => Ok(vec![MarketDataUpdate::book_snapshot(
                BookSnapshot::new(timestamp, instrument, feed_levels(bids), feed_levels(asks)),
            )]),
            LevelEventKind::L2Update { changes } => {
                if changes.is_empty() {
                    return Ok(Vec::new());
                }
                let updates = changes
                    .into_iter()
                    .map(|change| {
                        BookUpdate::new(timestamp, change.side, change.price, 0.0, change.size)
                    })
                    .collect::<Vec<_>>();
                Ok(vec![MarketDataUpdate::multi_level_book_update(
                    instrument,
                    MultiLevelBookUpdate::new(timestamp, updates),
                )])
            }
            LevelEventKind::Trade { side, price, size } => {
                Ok(vec![MarketDataUpdate::trade_update(
                    instrument,
                    TradeUpdate::new(timestamp, side, price, size),
                )])
            }
        }
    }
}

fn feed_levels(levels: Vec<Level>) -> Vec<FeedBookLevel> {
    levels
        .into_iter()
        .map(|level| FeedBookLevel::aggregate(level.price, level.size))
        .collect()
}

fn read_event_file(
    archive: &LevelArchive,
    path: &Path,
    start_ns: i64,
    end_ns: i64,
    events: &mut Vec<LevelEvent>,
) -> Result<()> {
    read_records(path, |value| {
        let fields = record_fields(&value)?;
        // Replay runs on receive time: the clock a live strategy saw,
        // rather than an exchange clock that can lag or jump.
        let timestamp_ns = long_field_at(
            fields,
            archive.received_timestamp_field,
            "receivedTimestampNs",
        )?;
        if timestamp_ns < start_ns || timestamp_ns >= end_ns {
            return Ok(());
        }
        events.push(LevelEvent {
            timestamp_ns,
            kind: event_kind(archive, fields)?,
        });
        Ok(())
    })
}

fn event_kind(archive: &LevelArchive, fields: &[(String, AvroValue)]) -> Result<LevelEventKind> {
    let (payload_index, payload_fields) =
        union_record_field_at(fields, archive.payload_field, "payload")?;
    match payload_index {
        0 => Ok(LevelEventKind::Snapshot {
            bids: levels(array_field_at(payload_fields, 0, "bids")?)?,
            asks: levels(array_field_at(payload_fields, 1, "asks")?)?,
        }),
        1 => Ok(LevelEventKind::L2Update {
            changes: level_changes(array_field_at(payload_fields, 0, "changes")?)?,
        }),
        2 => {
            let side = side_field_at(payload_fields, 0, "side")?;
            Ok(LevelEventKind::Trade {
                side: archive.trade_side.aggressor_side(side),
                price: double_field_at(payload_fields, 1, "price")?,
                size: double_field_at(payload_fields, 2, "size")?,
            })
        }
        other => bail!("unsupported {} payload union index {other}", archive.venue),
    }
}

fn levels(values: &[AvroValue]) -> Result<Vec<Level>> {
    values
        .iter()
        .map(|value| {
            let fields = record_fields(value)?;
            Ok(Level {
                price: double_field_at(fields, 0, "price")?,
                size: double_field_at(fields, 1, "size")?,
            })
        })
        .collect()
}

fn level_changes(values: &[AvroValue]) -> Result<Vec<LevelChange>> {
    values
        .iter()
        .map(|value| {
            let fields = record_fields(value)?;
            Ok(LevelChange {
                side: side_field_at(fields, 0, "side")?,
                price: double_field_at(fields, 1, "price")?,
                size: double_field_at(fields, 2, "size")?,
            })
        })
        .collect()
}

#[cfg(test)]
#[path = "level_archive_tests.rs"]
mod tests;
