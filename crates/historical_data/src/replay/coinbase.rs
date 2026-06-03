use algo_mm_core::{InstrumentId, Side, Timestamp};
use algo_mm_feed::{BookOrder, BookUpdate, FeedBookLevel, TradeUpdate};
use algo_mm_strategy::{BookSnapshot, MarketDataPacket, MarketDataUpdate};
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Reader, types::Value as AvroValue};
use chrono::{Datelike, TimeZone, Utc};
use serde::Deserialize;
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
};

use super::{
    THREE_HOURS_NS, array_field, collect_packets, double_field, env_var_any, floor_to_window_start,
    long_field, record_fields, side_field, union_record_field,
};

pub(crate) struct CoinbaseHistoricalSource {
    markets: Vec<CoinbaseMarketConfig>,
}

impl CoinbaseHistoricalSource {
    pub(crate) fn new(market_data_config: Option<PathBuf>) -> Result<Self> {
        let config = CoinbaseMarketDataConfigFile::load(market_data_config)?;
        Ok(Self {
            markets: config
                .markets
                .into_iter()
                .filter_map(|market| {
                    let product_id = market.product_id.clone().or_else(|| {
                        market
                            .symbol
                            .as_deref()
                            .map(coinbase_product_id_from_symbol)
                    })?;
                    let symbol = market
                        .symbol
                        .unwrap_or_else(|| normalize_coinbase_symbol(&product_id));
                    Some(CoinbaseMarketConfig {
                        product_id: normalize_coinbase_product_id(&product_id),
                        symbol: normalize_coinbase_symbol(&symbol),
                    })
                })
                .collect(),
        })
    }

    pub(crate) fn load_packets(
        &self,
        market_data_root: &Path,
        instrument: &InstrumentId,
        start_ns: Timestamp,
        end_ns: Timestamp,
    ) -> Result<Vec<MarketDataPacket>> {
        let market = self.market_for_instrument(instrument)?;
        let start_ns_i64 = i64::try_from(start_ns).context("start_ts exceeds i64")?;
        let end_ns_i64 = i64::try_from(end_ns).context("end_ts exceeds i64")?;
        let replay_start_ns = start_ns_i64.saturating_sub(THREE_HOURS_NS);
        let mut raw_events = Vec::new();
        self.read_events(
            market_data_root,
            &market.product_id,
            replay_start_ns,
            end_ns_i64,
            &mut raw_events,
        )?;

        let mut book = CoinbaseBookState::default();
        collect_packets(
            raw_events,
            |event| event.timestamp_ns,
            end_ns_i64,
            |event| book.apply_to_updates(event, instrument.clone()),
        )
    }

    fn read_events(
        &self,
        market_data_root: &Path,
        product_id: &str,
        start_ns: i64,
        end_ns: i64,
        events: &mut Vec<CoinbaseRawEvent>,
    ) -> Result<()> {
        let mut window_start_ns = floor_to_window_start(start_ns);
        while window_start_ns < end_ns {
            let path = market_data_file_path(market_data_root, product_id, window_start_ns);
            if path.exists() {
                read_event_file(&path, start_ns, end_ns, events)?;
            }
            window_start_ns += THREE_HOURS_NS;
        }
        Ok(())
    }

    fn market_for_instrument(&self, instrument: &InstrumentId) -> Result<CoinbaseMarketConfig> {
        if let Some(market) = self
            .markets
            .iter()
            .find(|market| market.instrument() == instrument.as_str())
        {
            return Ok(market.clone());
        }

        let (_, symbol) = instrument
            .as_str()
            .split_once('.')
            .ok_or_else(|| anyhow!("instrument must have exchange prefix: {instrument}"))?;
        Ok(CoinbaseMarketConfig {
            product_id: coinbase_product_id_from_symbol(symbol),
            symbol: normalize_coinbase_symbol(symbol),
        })
    }
}

#[derive(Default, Deserialize)]
struct CoinbaseMarketDataConfigFile {
    #[serde(default)]
    markets: Vec<CoinbaseMarketDataConfigMarket>,
}

impl CoinbaseMarketDataConfigFile {
    fn load(path: Option<PathBuf>) -> Result<Self> {
        let path = path.or_else(|| {
            env_var_any(&["COINBASE_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"]).map(PathBuf::from)
        });
        let Some(path) = path else {
            return Ok(Self {
                markets: vec![CoinbaseMarketDataConfigMarket {
                    product_id: Some("MON-USD".to_owned()),
                    symbol: Some("MONUSD".to_owned()),
                }],
            });
        };
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        serde_json::from_str(&raw)
            .with_context(|| format!("failed to parse config {}", path.display()))
    }
}

#[derive(Deserialize)]
struct CoinbaseMarketDataConfigMarket {
    #[serde(default, alias = "productId")]
    product_id: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
}

#[derive(Clone, Debug)]
struct CoinbaseMarketConfig {
    product_id: String,
    symbol: String,
}

impl CoinbaseMarketConfig {
    fn instrument(&self) -> String {
        format!("COINBASE.{}", self.symbol)
    }
}

#[derive(Clone, Debug)]
struct CoinbaseRawEvent {
    timestamp_ns: i64,
    kind: CoinbaseRawEventKind,
}

#[derive(Clone, Debug)]
enum CoinbaseRawEventKind {
    Snapshot {
        bids: Vec<CoinbaseLevel>,
        asks: Vec<CoinbaseLevel>,
    },
    L2Update {
        changes: Vec<CoinbaseLevelChange>,
    },
    Trade {
        side: Side,
        price: f64,
        size: f64,
    },
}

#[derive(Clone, Debug, PartialEq)]
struct CoinbaseLevel {
    price: f64,
    size: f64,
}

#[derive(Clone, Debug)]
struct CoinbaseLevelChange {
    side: Side,
    price: f64,
    size: f64,
}

#[derive(Default)]
struct CoinbaseBookState {
    bids: Vec<CoinbaseLevel>,
    asks: Vec<CoinbaseLevel>,
}

impl CoinbaseBookState {
    fn apply_to_updates(
        &mut self,
        event: CoinbaseRawEvent,
        instrument: InstrumentId,
    ) -> Result<Vec<MarketDataUpdate>> {
        let timestamp =
            Timestamp::try_from(event.timestamp_ns).context("market-data timestamp is negative")?;
        match event.kind {
            CoinbaseRawEventKind::Snapshot { bids, asks } => {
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
            CoinbaseRawEventKind::L2Update { changes } => {
                let mut updates = Vec::with_capacity(changes.len());
                for change in changes {
                    let qty_before = self.size_at(change.side, change.price);
                    let level_before = self.level_index_at(change.side, change.price);
                    self.set_level(
                        change.side,
                        CoinbaseLevel {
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
                    updates.push(MarketDataUpdate::book_update(
                        instrument.clone(),
                        book_update,
                    ));
                }
                Ok(updates)
            }
            CoinbaseRawEventKind::Trade { side, price, size } => {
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
        levels.iter().position(|existing| existing.price == price)
    }

    fn set_level(&mut self, side: Side, level: CoinbaseLevel) {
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
                        format!("coinbase-level:{:.12}", level.price),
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
    path: &Path,
    start_ns: i64,
    end_ns: i64,
    events: &mut Vec<CoinbaseRawEvent>,
) -> Result<()> {
    let file = File::open(path).with_context(|| format!("failed to open {}", path.display()))?;
    let reader = Reader::new(file).with_context(|| format!("failed to read {}", path.display()))?;
    for value in reader {
        let value = value.with_context(|| format!("failed to decode {}", path.display()))?;
        let fields = record_fields(&value)?;
        let timestamp_ns = long_field(fields, "timestampNs")?;
        if timestamp_ns < start_ns || timestamp_ns >= end_ns {
            continue;
        }
        events.push(CoinbaseRawEvent {
            timestamp_ns,
            kind: event_kind(fields)?,
        });
    }
    Ok(())
}

fn event_kind(fields: &[(String, AvroValue)]) -> Result<CoinbaseRawEventKind> {
    let (payload_index, payload_fields) = union_record_field(fields, "payload")?;
    match payload_index {
        0 => Ok(CoinbaseRawEventKind::Snapshot {
            bids: levels(array_field(payload_fields, "bids")?)?,
            asks: levels(array_field(payload_fields, "asks")?)?,
        }),
        1 => Ok(CoinbaseRawEventKind::L2Update {
            changes: level_changes(array_field(payload_fields, "changes")?)?,
        }),
        2 => Ok(CoinbaseRawEventKind::Trade {
            side: side_field(payload_fields, "side")?,
            price: double_field(payload_fields, "price")?,
            size: double_field(payload_fields, "size")?,
        }),
        other => bail!("unsupported Coinbase payload union index {other}"),
    }
}

fn levels(values: &[AvroValue]) -> Result<Vec<CoinbaseLevel>> {
    values
        .iter()
        .map(|value| level(record_fields(value)?))
        .collect()
}

fn level(fields: &[(String, AvroValue)]) -> Result<CoinbaseLevel> {
    Ok(CoinbaseLevel {
        price: double_field(fields, "price")?,
        size: double_field(fields, "size")?,
    })
}

fn level_changes(values: &[AvroValue]) -> Result<Vec<CoinbaseLevelChange>> {
    values
        .iter()
        .map(|value| level_change(record_fields(value)?))
        .collect()
}

fn level_change(fields: &[(String, AvroValue)]) -> Result<CoinbaseLevelChange> {
    Ok(CoinbaseLevelChange {
        side: side_field(fields, "side")?,
        price: double_field(fields, "price")?,
        size: double_field(fields, "size")?,
    })
}

fn market_data_file_path(
    market_data_root: &Path,
    product_id: &str,
    window_start_ns: i64,
) -> PathBuf {
    let dt = Utc.timestamp_nanos(window_start_ns);
    market_data_root
        .join("coinbase")
        .join("events")
        .join(product_id)
        .join(format!("{:04}", dt.year()))
        .join(format!("{:02}", dt.month()))
        .join(format!("{:02}", dt.day()))
        .join(format!("{window_start_ns}.avro"))
}

fn normalize_coinbase_product_id(value: &str) -> String {
    value.trim().replace('/', "-").to_ascii_uppercase()
}

fn normalize_coinbase_symbol(value: &str) -> String {
    value.replace(['/', '-', '_'], "").to_ascii_uppercase()
}

fn coinbase_product_id_from_symbol(value: &str) -> String {
    let normalized = value.trim().replace('/', "-").to_ascii_uppercase();
    if normalized.contains('-') {
        return normalized;
    }

    for quote in ["USDC", "USDT", "USD", "BTC", "ETH", "EUR", "GBP"] {
        if let Some(base) = normalized.strip_suffix(quote) {
            if !base.is_empty() {
                return format!("{base}-{quote}");
            }
        }
    }
    normalized
}

#[cfg(test)]
mod tests {
    use super::*;

    fn change(side: Side, price: f64, size: f64) -> CoinbaseLevelChange {
        CoinbaseLevelChange { side, price, size }
    }

    fn book_update_updates(updates: Vec<MarketDataUpdate>) -> Vec<BookUpdate> {
        updates
            .into_iter()
            .map(|update| match update {
                MarketDataUpdate::BookUpdate { update, .. } => update,
                other => panic!("expected BookUpdate, got {other:?}"),
            })
            .collect()
    }

    #[test]
    fn l2_update_emits_one_book_update_per_level_with_level_indexes() {
        let mut book = CoinbaseBookState::default();
        let instrument = InstrumentId::from("COINBASE.MONUSD");

        // Seed with a snapshot so we have known levels (best bid 100, next 99;
        // best ask 101, next 102).
        let seed = CoinbaseRawEvent {
            timestamp_ns: 1,
            kind: CoinbaseRawEventKind::Snapshot {
                bids: vec![
                    CoinbaseLevel {
                        price: 100.0,
                        size: 1.0,
                    },
                    CoinbaseLevel {
                        price: 99.0,
                        size: 2.0,
                    },
                ],
                asks: vec![
                    CoinbaseLevel {
                        price: 101.0,
                        size: 3.0,
                    },
                    CoinbaseLevel {
                        price: 102.0,
                        size: 4.0,
                    },
                ],
            },
        };
        book.apply_to_updates(seed, instrument.clone()).unwrap();

        // Update three levels in one packet: resize an existing bid level,
        // insert a new bid level at the top, and remove the second ask level.
        let l2 = CoinbaseRawEvent {
            timestamp_ns: 2,
            kind: CoinbaseRawEventKind::L2Update {
                changes: vec![
                    change(Side::Buy, 99.0, 5.0),
                    change(Side::Buy, 100.5, 7.0),
                    change(Side::Sell, 102.0, 0.0),
                ],
            },
        };
        let updates = book_update_updates(book.apply_to_updates(l2, instrument).unwrap());

        assert_eq!(updates.len(), 3);

        let resize = &updates[0];
        assert_eq!(resize.side, Side::Buy);
        assert_eq!(resize.price, 99.0);
        assert_eq!(resize.qty_before, 2.0);
        assert_eq!(resize.qty_after, 5.0);
        assert_eq!(resize.level, Some(1));

        // After the new top bid lands, 99.0 becomes level 2 and the new
        // 100.5 level is level 0 — verified by the subsequent updates.
        let new_top = &updates[1];
        assert_eq!(new_top.side, Side::Buy);
        assert_eq!(new_top.price, 100.5);
        assert_eq!(new_top.qty_before, 0.0);
        assert_eq!(new_top.qty_after, 7.0);
        assert_eq!(new_top.level, Some(0));

        let remove = &updates[2];
        assert_eq!(remove.side, Side::Sell);
        assert_eq!(remove.price, 102.0);
        assert_eq!(remove.qty_before, 4.0);
        assert_eq!(remove.qty_after, 0.0);
        // Level reported is the position the price occupied before removal.
        assert_eq!(remove.level, Some(1));
    }

    #[test]
    fn l2_update_with_no_changes_emits_no_updates() {
        let mut book = CoinbaseBookState::default();
        let event = CoinbaseRawEvent {
            timestamp_ns: 1,
            kind: CoinbaseRawEventKind::L2Update {
                changes: Vec::new(),
            },
        };
        let updates = book
            .apply_to_updates(event, InstrumentId::from("COINBASE.MONUSD"))
            .unwrap();
        assert!(updates.is_empty());
    }
}
