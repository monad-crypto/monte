//! Replay for venues that archive absolute level changes: Binance, Bybit,
//! OKX, Coinbase and Lighter.
//!
//! Their event streams share one payload union (snapshot, level changes,
//! trade), so one reader and one book serve them all. The book synthesizes
//! what these venues do not send: each change's before quantity and level
//! index, and one order per level, `<prefix>:<price>`, which the simulator
//! queues against.

use super::avro_cursor::read_records;
use super::continuation::ReplayContinuation;
use crate::avro_files::{discover_avro_files, ensure_avro_files_cover_end};
use crate::coinbase::aggressor_side_from_maker_side;
use algo_mm_core::{InstrumentId, Side, Timestamp};
use algo_mm_engine::{BookSnapshot, MarketDataPacket, MarketDataUpdate};
use algo_mm_feed::{BookOrder, BookUpdate, FeedBookLevel, MultiLevelBookUpdate, TradeUpdate};
use anyhow::{Context, Result, bail};
use apache_avro::types::Value as AvroValue;
use std::path::Path;

#[cfg(feature = "profiling")]
use super::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};
use super::{
    array_field_at, collect_packets, double_field_at, long_field_at, record_fields, side_field_at,
    union_record_field_at,
};

/// Where a venue's event stream differs: its record layout, the side its
/// trades carry, and the prefix of its synthetic level order ids.
pub(super) struct LevelArchive {
    /// The venue as error messages name it.
    pub venue: &'static str,
    pub order_id_prefix: &'static str,
    pub received_timestamp_field: usize,
    pub payload_field: usize,
    pub trade_side: ArchivedTradeSide,
}

#[derive(Clone, Copy)]
pub(super) enum ArchivedTradeSide {
    Aggressor,
    /// Coinbase `market_trades.side`: replay inverts it.
    Maker,
}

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
        ensure_avro_files_cover_end(&paths, end_ns, instrument.as_str())?;
    }
    let mut events = Vec::new();
    for path in paths {
        read_event_file(archive, &path, start_ns, end_ns, &mut events)?;
    }
    #[cfg(feature = "profiling")]
    record_replay_avro_read(profile.as_deref_mut(), avro_start, events.len());

    let mut local_state = LevelBookState::default();
    let book = match continuation {
        Some(state) => state.book::<LevelBookState>(),
        None => &mut local_state,
    };
    collect_packets(
        events,
        |event| event.timestamp_ns,
        end_ns,
        |event| book.apply_to_updates(event, instrument.clone(), archive.order_id_prefix),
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

#[derive(Clone, Debug, PartialEq)]
pub(super) struct Level {
    pub price: f64,
    pub size: f64,
}

#[derive(Clone, Debug)]
pub(super) struct LevelChange {
    pub side: Side,
    pub price: f64,
    pub size: f64,
}

#[derive(Default)]
pub(super) struct LevelBookState {
    bids: Vec<Level>,
    asks: Vec<Level>,
}

impl LevelBookState {
    pub(super) fn apply_to_updates(
        &mut self,
        event: LevelEvent,
        instrument: InstrumentId,
        order_id_prefix: &str,
    ) -> Result<Vec<MarketDataUpdate>> {
        let timestamp =
            Timestamp::try_from(event.timestamp_ns).context("market-data timestamp is negative")?;
        match event.kind {
            LevelEventKind::Snapshot { bids, asks } => {
                self.bids = bids;
                self.asks = asks;
                self.sort();
                Ok(vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
                    timestamp,
                    instrument,
                    self.feed_levels(Side::Buy, order_id_prefix),
                    self.feed_levels(Side::Sell, order_id_prefix),
                ))])
            }
            LevelEventKind::L2Update { changes } => {
                let mut updates = Vec::with_capacity(changes.len());
                for change in changes {
                    let qty_before = self.size_at(change.side, change.price);
                    let level_before = self.level_index_at(change.side, change.price);
                    self.set_level(
                        change.side,
                        Level {
                            price: change.price,
                            size: change.size,
                        },
                    );
                    let qty_after = self.size_at(change.side, change.price);
                    let level = if qty_after > 0.0 {
                        self.level_index_at(change.side, change.price)
                    } else {
                        level_before
                    };
                    let mut book_update = BookUpdate::new(
                        timestamp,
                        change.side,
                        change.price,
                        qty_before,
                        qty_after,
                    );
                    if let Some(level) = level {
                        book_update = book_update.with_level(level);
                    }
                    updates.push(book_update);
                }
                if updates.is_empty() {
                    return Ok(Vec::new());
                }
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

    fn levels(&self, side: Side) -> &Vec<Level> {
        match side {
            Side::Buy => &self.bids,
            Side::Sell => &self.asks,
        }
    }

    fn size_at(&self, side: Side, price: f64) -> f64 {
        self.levels(side)
            .iter()
            .find(|existing| existing.price == price)
            .map(|level| level.size)
            .unwrap_or(0.0)
    }

    fn level_index_at(&self, side: Side, price: f64) -> Option<usize> {
        self.levels(side)
            .iter()
            .position(|level| level.price == price)
    }

    fn set_level(&mut self, side: Side, level: Level) {
        let levels = match side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        };
        if level.size <= 0.0 {
            levels.retain(|existing| existing.price != level.price);
        } else if let Some(existing) = levels
            .iter_mut()
            .find(|existing| existing.price == level.price)
        {
            existing.size = level.size;
        } else {
            levels.push(level);
        }
        self.sort();
    }

    fn feed_levels(&self, side: Side, order_id_prefix: &str) -> Vec<FeedBookLevel> {
        self.levels(side)
            .iter()
            .map(|level| {
                FeedBookLevel::new(
                    level.price,
                    vec![BookOrder::new(
                        format!("{order_id_prefix}:{:.12}", level.price),
                        level.size,
                    )],
                )
            })
            .collect()
    }

    fn sort(&mut self) {
        self.bids.sort_by(|left, right| {
            right
                .price
                .partial_cmp(&left.price)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        self.asks.sort_by(|left, right| {
            left.price
                .partial_cmp(&right.price)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
    }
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
                side: match archive.trade_side {
                    ArchivedTradeSide::Aggressor => side,
                    ArchivedTradeSide::Maker => aggressor_side_from_maker_side(side),
                },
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
#[path = "level_book_tests.rs"]
mod tests;
