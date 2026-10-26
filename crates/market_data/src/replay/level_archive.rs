//! Replay for venues that archive absolute level changes: Binance, Bybit,
//! OKX, Coinbase and Lighter.
//!
//! Their event streams share one payload union (snapshot, level changes,
//! trade), so one reader serves them all. Each event replays as the live
//! stream carries it: a venue snapshot of aggregate levels in the order the
//! venue sent them, and level changes with the quantity after and nothing
//! else. The feed builds the book from them, as it does live.

use super::continuation::ReplayContinuation;
use super::segments::Segments;
use crate::avro_files::{discover_avro_files, ensure_partition_covers_end};
use crate::level_events::{ArchivedTradeSide, Level, LevelChange, is_print};
use algo_mm_core::{InstrumentId, Side, Timestamp};
use algo_mm_engine::{BookSnapshot, MarketDataPacket, MarketDataUpdate};
use algo_mm_feed::{BookUpdate, FeedBookLevel, MultiLevelBookUpdate, TradeUpdate};
use anyhow::{Context, Result};
use serde::Deserialize;
use std::path::Path;

use super::{ArchivedSide, collect_packets};
#[cfg(feature = "profiling")]
use super::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};

/// Where a venue's event stream differs: the side its trades carry. Records
/// are read by field name, so each venue's own fields need no layout here.
pub(super) struct LevelArchive {
    pub trade_side: ArchivedTradeSide,
}

/// Each event replays on its own, so a chunk needs nothing parsed from the
/// one before it; the continuation only keeps the segments chunks share.
#[allow(clippy::too_many_arguments)]
pub(super) fn load_level_packets(
    archive: &LevelArchive,
    partition_root: &Path,
    instrument: &InstrumentId,
    start_ns: Timestamp,
    end_ns: Timestamp,
    require_end_coverage: bool,
    continuation: Option<&mut ReplayContinuation>,
    #[cfg(feature = "profiling")] mut profile: Option<&mut HistoricalReplayProfile>,
) -> Result<Vec<MarketDataPacket>> {
    let start_ns = i64::try_from(start_ns).context("start_ts exceeds i64")?;
    let end_ns = i64::try_from(end_ns).context("end_ts exceeds i64")?;
    #[cfg(feature = "profiling")]
    let avro_start = replay_profile_start(profile.as_deref());
    let paths = discover_avro_files(partition_root, start_ns, end_ns)?;
    if require_end_coverage {
        ensure_partition_covers_end(partition_root, &paths, end_ns, instrument.as_str())?;
    }
    let mut transient = Segments::transient();
    let segments = match continuation {
        Some(state) => state.segments(),
        None => &mut transient,
    };
    segments.retain(&paths);
    let mut events = Vec::new();
    for path in &paths {
        read_events(archive, segments.rows(path)?, start_ns, end_ns, &mut events);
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
            LevelEventKind::Trade { price, size, .. } if !is_print(price, size) => Ok(Vec::new()),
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

/// An archived record, as far as replay reads it.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedRecord {
    received_timestamp_ns: i64,
    payload: ArchivedPayload,
}

/// The payload union, read by branch index: snapshot, level changes, trade.
#[derive(Deserialize)]
enum ArchivedPayload {
    Snapshot {
        bids: Vec<ArchivedLevel>,
        asks: Vec<ArchivedLevel>,
    },
    L2Update {
        changes: Vec<ArchivedLevelChange>,
    },
    Trade {
        side: ArchivedSide,
        price: f64,
        size: f64,
    },
}

#[derive(Deserialize)]
struct ArchivedLevel {
    price: f64,
    size: f64,
}

#[derive(Deserialize)]
struct ArchivedLevelChange {
    side: ArchivedSide,
    price: f64,
    size: f64,
}

fn read_events(
    archive: &LevelArchive,
    records: &[ArchivedRecord],
    start_ns: i64,
    end_ns: i64,
    events: &mut Vec<LevelEvent>,
) {
    for record in records {
        // Replay runs on receive time: the clock a live strategy saw,
        // rather than an exchange clock that can lag or jump.
        let timestamp_ns = record.received_timestamp_ns;
        if timestamp_ns < start_ns || timestamp_ns >= end_ns {
            continue;
        }
        events.push(LevelEvent {
            timestamp_ns,
            kind: event_kind(archive, &record.payload),
        });
    }
}

fn event_kind(archive: &LevelArchive, payload: &ArchivedPayload) -> LevelEventKind {
    match payload {
        ArchivedPayload::Snapshot { bids, asks } => LevelEventKind::Snapshot {
            bids: levels(bids),
            asks: levels(asks),
        },
        ArchivedPayload::L2Update { changes } => LevelEventKind::L2Update {
            changes: changes
                .iter()
                .map(|change| LevelChange {
                    side: change.side.into(),
                    price: change.price,
                    size: change.size,
                })
                .collect(),
        },
        ArchivedPayload::Trade { side, price, size } => LevelEventKind::Trade {
            side: archive.trade_side.aggressor_side((*side).into()),
            price: *price,
            size: *size,
        },
    }
}

fn levels(levels: &[ArchivedLevel]) -> Vec<Level> {
    levels
        .iter()
        .map(|level| Level {
            price: level.price,
            size: level.size,
        })
        .collect()
}

#[cfg(test)]
#[path = "level_archive_tests.rs"]
mod tests;
