use super::avro_cursor::read_records;
use super::continuation::ReplayContinuation;
use crate::avro_files::{discover_avro_files, ensure_avro_files_cover_end};
use algo_mm_core::{InstrumentId, Side, Timestamp};
use algo_mm_engine::{BookSnapshot, MarketDataPacket, MarketDataUpdate};
use algo_mm_feed::{BookOrder, BookUpdate, FeedBookLevel, MultiLevelBookUpdate, TradeUpdate};
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::types::Value as AvroValue;
use serde::Deserialize;
use std::{
    fs,
    path::{Path, PathBuf},
};

#[cfg(feature = "profiling")]
use super::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};
use super::{
    array_field_at, canonical_market_data_config_path, collect_packets, double_field_at,
    long_field_at, record_fields, side_field_at, union_record_field_at,
};

pub(crate) struct BinanceHistoricalSource {
    markets: Vec<BinanceMarketConfig>,
}

impl BinanceHistoricalSource {
    pub(crate) fn new(market_data_config: Option<PathBuf>) -> Result<Self> {
        let config = BinanceMarketDataConfigFile::load(market_data_config)?;
        Ok(Self {
            markets: config
                .markets
                .into_iter()
                .map(|market| {
                    let category = market
                        .category
                        .as_deref()
                        .map(BinanceCategory::parse)
                        .transpose()?
                        .unwrap_or(BinanceCategory::Usdm);
                    let symbol = market.symbol.unwrap_or_else(|| "MONUSDT".to_owned());
                    Ok(BinanceMarketConfig {
                        category,
                        symbol: normalize_binance_symbol(&symbol),
                    })
                })
                .collect::<Result<Vec<_>>>()?,
        })
    }

    pub(crate) fn load_packets(
        &self,
        market_data_root: &Path,
        instrument: &InstrumentId,
        start_ns: Timestamp,
        end_ns: Timestamp,
        require_end_coverage: bool,
        continuation: Option<&mut ReplayContinuation>,
        #[cfg(feature = "profiling")] mut profile: Option<&mut HistoricalReplayProfile>,
    ) -> Result<Vec<MarketDataPacket>> {
        let market = self.market_for_instrument(instrument)?;
        let start_ns_i64 = i64::try_from(start_ns).context("start_ts exceeds i64")?;
        let end_ns_i64 = i64::try_from(end_ns).context("end_ts exceeds i64")?;
        let mut raw_events = Vec::new();
        #[cfg(feature = "profiling")]
        let raw_events_before = raw_events.len();
        #[cfg(feature = "profiling")]
        let avro_start = replay_profile_start(profile.as_deref());
        self.read_events(
            market_data_root,
            market.category,
            &market.symbol,
            start_ns_i64,
            end_ns_i64,
            instrument.as_str(),
            require_end_coverage,
            &mut raw_events,
        )?;
        #[cfg(feature = "profiling")]
        record_replay_avro_read(
            profile.as_deref_mut(),
            avro_start,
            raw_events.len().saturating_sub(raw_events_before),
        );

        let mut local_state = BinanceBookState::default();
        let book = match continuation {
            Some(state) => state.book::<BinanceBookState>(),
            None => &mut local_state,
        };
        collect_packets(
            raw_events,
            |event| event.timestamp_ns,
            end_ns_i64,
            |event| book.apply_to_updates(event, instrument.clone()),
            #[cfg(feature = "profiling")]
            profile.as_deref_mut(),
        )
    }

    fn read_events(
        &self,
        market_data_root: &Path,
        category: BinanceCategory,
        symbol: &str,
        start_ns: i64,
        end_ns: i64,
        dataset_name: &str,
        require_end_coverage: bool,
        events: &mut Vec<BinanceRawEvent>,
    ) -> Result<()> {
        let partition_root = market_data_partition_root(market_data_root, category, symbol);
        let paths = discover_avro_files(&partition_root, start_ns, end_ns)?;
        if require_end_coverage {
            ensure_avro_files_cover_end(&paths, end_ns, dataset_name)?;
        }
        for path in paths {
            read_event_file(&path, start_ns, end_ns, events)?;
        }
        Ok(())
    }

    fn market_for_instrument(&self, instrument: &InstrumentId) -> Result<BinanceMarketConfig> {
        self.markets
            .iter()
            .find(|market| market.matches_instrument(instrument.as_str()))
            .cloned()
            .ok_or_else(|| anyhow!("no Binance market configured for instrument {instrument}"))
    }
}

#[derive(Default, Deserialize)]
struct BinanceMarketDataConfigFile {
    #[serde(default)]
    markets: Vec<BinanceMarketDataConfigMarket>,
}

impl BinanceMarketDataConfigFile {
    fn load(path: Option<PathBuf>) -> Result<Self> {
        let path =
            path.unwrap_or_else(|| canonical_market_data_config_path("binance-market-data.json"));
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        serde_json::from_str(&raw)
            .with_context(|| format!("failed to parse config {}", path.display()))
    }
}

#[derive(Deserialize)]
struct BinanceMarketDataConfigMarket {
    #[serde(default)]
    category: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BinanceCategory {
    Spot,
    Usdm,
}

impl BinanceCategory {
    fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "spot" => Ok(Self::Spot),
            "usdm" | "usd-m" | "linear" | "perp" | "perps" | "perpetual" | "perpetuals" => {
                Ok(Self::Usdm)
            }
            other => bail!("unsupported Binance category {other}"),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::Usdm => "usdm",
        }
    }

    fn instrument_symbol(self, symbol: &str) -> String {
        match self {
            Self::Spot => symbol.to_string(),
            Self::Usdm => format!("{symbol}P"),
        }
    }
}

#[derive(Clone, Debug)]
struct BinanceMarketConfig {
    category: BinanceCategory,
    symbol: String,
}

impl BinanceMarketConfig {
    fn instrument(&self) -> String {
        format!("BINANCE.{}", self.category.instrument_symbol(&self.symbol))
    }

    fn matches_instrument(&self, instrument: &str) -> bool {
        self.instrument() == instrument
    }
}

#[derive(Clone, Debug)]
struct BinanceRawEvent {
    timestamp_ns: i64,
    kind: BinanceRawEventKind,
}

#[derive(Default)]
struct BinanceBookState {
    bids: Vec<BinanceLevel>,
    asks: Vec<BinanceLevel>,
}

impl BinanceBookState {
    fn apply_to_updates(
        &mut self,
        event: BinanceRawEvent,
        instrument: InstrumentId,
    ) -> Result<Vec<MarketDataUpdate>> {
        let timestamp =
            Timestamp::try_from(event.timestamp_ns).context("market-data timestamp is negative")?;
        match event.kind {
            BinanceRawEventKind::Snapshot { bids, asks } => {
                self.bids = bids;
                self.asks = asks;
                self.sort();
                Ok(vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
                    timestamp,
                    instrument,
                    self.feed_levels(Side::Buy),
                    self.feed_levels(Side::Sell),
                ))])
            }
            BinanceRawEventKind::L2Update { changes } => {
                let mut updates = Vec::with_capacity(changes.len());
                for change in changes {
                    let qty_before = self.size_at(change.side, change.price);
                    let level_before = self.level_index_at(change.side, change.price);
                    self.set_level(
                        change.side,
                        BinanceLevel {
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
            BinanceRawEventKind::Trade { side, price, size } => {
                Ok(vec![MarketDataUpdate::trade_update(
                    instrument,
                    TradeUpdate::new(timestamp, side, price, size),
                )])
            }
        }
    }

    fn size_at(&self, side: Side, price: f64) -> f64 {
        let levels = match side {
            Side::Buy => &self.bids,
            Side::Sell => &self.asks,
        };
        levels
            .iter()
            .find(|existing| existing.price == price)
            .map(|level| level.size)
            .unwrap_or(0.0)
    }

    fn level_index_at(&self, side: Side, price: f64) -> Option<usize> {
        let levels = match side {
            Side::Buy => &self.bids,
            Side::Sell => &self.asks,
        };
        levels.iter().position(|level| level.price == price)
    }

    fn set_level(&mut self, side: Side, level: BinanceLevel) {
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

    fn feed_levels(&self, side: Side) -> Vec<FeedBookLevel> {
        let levels = match side {
            Side::Buy => &self.bids,
            Side::Sell => &self.asks,
        };
        levels
            .iter()
            .map(|level| {
                FeedBookLevel::new(
                    level.price,
                    vec![BookOrder::new(
                        format!("binance-level:{:.12}", level.price),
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

#[derive(Clone, Debug)]
enum BinanceRawEventKind {
    Snapshot {
        bids: Vec<BinanceLevel>,
        asks: Vec<BinanceLevel>,
    },
    L2Update {
        changes: Vec<BinanceLevelChange>,
    },
    Trade {
        side: Side,
        price: f64,
        size: f64,
    },
}

#[derive(Clone, Debug, PartialEq)]
struct BinanceLevel {
    price: f64,
    size: f64,
}

#[derive(Clone, Debug)]
struct BinanceLevelChange {
    side: Side,
    price: f64,
    size: f64,
}

fn read_event_file(
    path: &Path,
    start_ns: i64,
    end_ns: i64,
    events: &mut Vec<BinanceRawEvent>,
) -> Result<()> {
    read_records(path, |value| {
        let fields = record_fields(&value)?;
        // Replay runs on receive time: the clock a live strategy saw,
        // rather than an exchange clock that can lag or jump.
        let timestamp_ns = long_field_at(fields, 4, "receivedTimestampNs")?;
        if timestamp_ns < start_ns || timestamp_ns >= end_ns {
            return Ok(());
        }
        events.push(BinanceRawEvent {
            timestamp_ns,
            kind: event_kind(fields)?,
        });
        Ok(())
    })
}

fn event_kind(fields: &[(String, AvroValue)]) -> Result<BinanceRawEventKind> {
    let (payload_index, payload_fields) = union_record_field_at(fields, 7, "payload")?;
    match payload_index {
        0 => Ok(BinanceRawEventKind::Snapshot {
            bids: levels(array_field_at(payload_fields, 0, "bids")?)?,
            asks: levels(array_field_at(payload_fields, 1, "asks")?)?,
        }),
        1 => Ok(BinanceRawEventKind::L2Update {
            changes: level_changes(array_field_at(payload_fields, 0, "changes")?)?,
        }),
        2 => Ok(BinanceRawEventKind::Trade {
            side: side_field_at(payload_fields, 0, "side")?,
            price: double_field_at(payload_fields, 1, "price")?,
            size: double_field_at(payload_fields, 2, "size")?,
        }),
        other => bail!("unsupported Binance payload union index {other}"),
    }
}

fn levels(values: &[AvroValue]) -> Result<Vec<BinanceLevel>> {
    values
        .iter()
        .map(|value| level(record_fields(value)?))
        .collect()
}

fn level(fields: &[(String, AvroValue)]) -> Result<BinanceLevel> {
    Ok(BinanceLevel {
        price: double_field_at(fields, 0, "price")?,
        size: double_field_at(fields, 1, "size")?,
    })
}

fn level_changes(values: &[AvroValue]) -> Result<Vec<BinanceLevelChange>> {
    values
        .iter()
        .map(|value| level_change(record_fields(value)?))
        .collect()
}

fn level_change(fields: &[(String, AvroValue)]) -> Result<BinanceLevelChange> {
    Ok(BinanceLevelChange {
        side: side_field_at(fields, 0, "side")?,
        price: double_field_at(fields, 1, "price")?,
        size: double_field_at(fields, 2, "size")?,
    })
}

fn market_data_partition_root(
    market_data_root: &Path,
    category: BinanceCategory,
    symbol: &str,
) -> PathBuf {
    market_data_root
        .join("binance")
        .join(category.as_str())
        .join("events")
        .join(symbol)
}

fn normalize_binance_symbol(value: &str) -> String {
    value.replace(['/', '-', '_'], "").to_ascii_uppercase()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_config_includes_requested_spot_and_perp_markets() {
        let source = BinanceHistoricalSource::new(None).unwrap();
        for instrument in [
            "BINANCE.BTCUSDT",
            "BINANCE.ETHUSDT",
            "BINANCE.SOLUSDT",
            "BINANCE.BTCUSDTP",
            "BINANCE.ETHUSDTP",
            "BINANCE.MONUSDTP",
            "BINANCE.SOLUSDTP",
            "BINANCE.HYPEUSDTP",
        ] {
            assert!(
                source
                    .market_for_instrument(&InstrumentId::from(instrument))
                    .is_ok(),
                "{instrument} should be configured"
            );
        }
    }

    #[test]
    fn binance_uses_canonical_perp_symbol_suffix() {
        let source = BinanceHistoricalSource {
            markets: vec![BinanceMarketConfig {
                category: BinanceCategory::Usdm,
                symbol: "MONUSDT".to_string(),
            }],
        };
        let market = source
            .market_for_instrument(&InstrumentId::from("BINANCE.MONUSDTP"))
            .unwrap();
        assert_eq!(market.category, BinanceCategory::Usdm);
        assert_eq!(market.symbol, "MONUSDT");
        for alias in [
            "BINANCE_SPOT.MONUSDT",
            "BINANCE_PERP.MONUSDT",
            "BINANCE_USDM.MONUSDT",
        ] {
            assert!(
                source
                    .market_for_instrument(&InstrumentId::from(alias))
                    .is_err(),
                "{alias} should not be accepted"
            );
        }
    }

    #[test]
    fn snapshot_replays_as_book_snapshot() {
        let event = BinanceRawEvent {
            timestamp_ns: 1,
            kind: BinanceRawEventKind::Snapshot {
                bids: vec![BinanceLevel {
                    price: 100.0,
                    size: 2.0,
                }],
                asks: vec![BinanceLevel {
                    price: 101.0,
                    size: 3.0,
                }],
            },
        };
        let updates = BinanceBookState::default()
            .apply_to_updates(event, InstrumentId::from("BINANCE.MONUSDTP"))
            .unwrap();
        assert_eq!(updates.len(), 1);
        let snapshot = updates[0]
            .as_book_snapshot()
            .unwrap_or_else(|| panic!("expected snapshot, got {:?}", updates[0]));
        assert_eq!(snapshot.bids[0].price, 100.0);
        assert_eq!(snapshot.asks[0].price, 101.0);
    }

    #[test]
    fn l2_update_emits_book_updates_against_current_book() {
        let mut book = BinanceBookState::default();
        book.apply_to_updates(
            BinanceRawEvent {
                timestamp_ns: 1,
                kind: BinanceRawEventKind::Snapshot {
                    bids: vec![BinanceLevel {
                        price: 100.0,
                        size: 2.0,
                    }],
                    asks: vec![BinanceLevel {
                        price: 101.0,
                        size: 3.0,
                    }],
                },
            },
            InstrumentId::from("BINANCE.MONUSDTP"),
        )
        .unwrap();

        let updates = book
            .apply_to_updates(
                BinanceRawEvent {
                    timestamp_ns: 2,
                    kind: BinanceRawEventKind::L2Update {
                        changes: vec![
                            BinanceLevelChange {
                                side: Side::Buy,
                                price: 100.0,
                                size: 5.0,
                            },
                            BinanceLevelChange {
                                side: Side::Sell,
                                price: 101.0,
                                size: 0.0,
                            },
                        ],
                    },
                },
                InstrumentId::from("BINANCE.MONUSDTP"),
            )
            .unwrap();

        assert_eq!(updates.len(), 1);
        let level_updates = &updates[0]
            .as_multi_level_book_update()
            .unwrap_or_else(|| panic!("expected multi-level book update, got {:?}", updates[0]))
            .updates;
        assert_eq!(level_updates.len(), 2);
        let update = &level_updates[0];
        assert_eq!(update.side, Side::Buy);
        assert_eq!(update.price, 100.0);
        assert_eq!(update.qty_before, 2.0);
        assert_eq!(update.qty_after, 5.0);
        assert_eq!(update.level, Some(0));
        let update = &level_updates[1];
        assert_eq!(update.side, Side::Sell);
        assert_eq!(update.price, 101.0);
        assert_eq!(update.qty_before, 3.0);
        assert_eq!(update.qty_after, 0.0);
        assert_eq!(update.level, Some(0));
    }
}
