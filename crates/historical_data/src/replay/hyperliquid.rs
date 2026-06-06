use algo_mm_core::{InstrumentId, Side, Timestamp};
use algo_mm_feed::{FeedBookLevel, TradeUpdate};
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
    THREE_HOURS_NS, array_field, canonical_market_data_config_path, collect_packets, double_field,
    floor_to_window_start, long_field, record_fields, side_field, union_record_field,
};

pub(crate) struct HyperliquidHistoricalSource {
    markets: Vec<HyperliquidMarketConfig>,
}

impl HyperliquidHistoricalSource {
    pub(crate) fn new(market_data_config: Option<PathBuf>) -> Result<Self> {
        let config = HyperliquidMarketDataConfigFile::load(market_data_config)?;
        Ok(Self {
            markets: config
                .markets
                .into_iter()
                .filter_map(|market| {
                    let coin = market.coin?;
                    let symbol = market.symbol.unwrap_or_else(|| coin.clone());
                    Some(HyperliquidMarketConfig {
                        coin: normalize_hyperliquid_coin(&coin),
                        symbol: normalize_hyperliquid_symbol(&symbol),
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
            &market.coin,
            replay_start_ns,
            end_ns_i64,
            &mut raw_events,
        )?;

        let mut book = HyperliquidBookState::default();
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
        coin: &str,
        start_ns: i64,
        end_ns: i64,
        events: &mut Vec<HyperliquidRawEvent>,
    ) -> Result<()> {
        let mut window_start_ns = floor_to_window_start(start_ns);
        while window_start_ns < end_ns {
            let path = market_data_file_path(market_data_root, coin, window_start_ns);
            if path.exists() {
                read_event_file(&path, start_ns, end_ns, events)?;
            }
            window_start_ns += THREE_HOURS_NS;
        }
        Ok(())
    }

    fn market_for_instrument(&self, instrument: &InstrumentId) -> Result<HyperliquidMarketConfig> {
        self
            .markets
            .iter()
            .find(|market| market.instrument() == instrument.as_str())
            .cloned()
            .ok_or_else(|| anyhow!("no Hyperliquid market configured for instrument {instrument}"))
    }
}

#[derive(Default, Deserialize)]
struct HyperliquidMarketDataConfigFile {
    #[serde(default)]
    markets: Vec<HyperliquidMarketDataConfigMarket>,
}

impl HyperliquidMarketDataConfigFile {
    fn load(path: Option<PathBuf>) -> Result<Self> {
        let path = path
            .unwrap_or_else(|| canonical_market_data_config_path("hyperliquid-market-data.json"));
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        serde_json::from_str(&raw)
            .with_context(|| format!("failed to parse config {}", path.display()))
    }
}

#[derive(Deserialize)]
struct HyperliquidMarketDataConfigMarket {
    #[serde(default)]
    coin: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
}

#[derive(Clone, Debug)]
struct HyperliquidMarketConfig {
    coin: String,
    symbol: String,
}

impl HyperliquidMarketConfig {
    fn instrument(&self) -> String {
        format!("HYPERLIQUID.{}", self.symbol)
    }
}

#[derive(Clone, Debug)]
struct HyperliquidRawEvent {
    timestamp_ns: i64,
    kind: HyperliquidRawEventKind,
}

#[derive(Clone, Debug)]
enum HyperliquidRawEventKind {
    L2Book {
        bids: Vec<HyperliquidLevel>,
        asks: Vec<HyperliquidLevel>,
    },
    Bbo {
        bid: Option<HyperliquidLevel>,
        ask: Option<HyperliquidLevel>,
    },
    Trade {
        side: Side,
        price: f64,
        size: f64,
    },
}

#[derive(Clone, Debug, PartialEq)]
struct HyperliquidLevel {
    price: f64,
    size: f64,
}

#[derive(Default)]
struct HyperliquidBookState {
    bids: Vec<HyperliquidLevel>,
    asks: Vec<HyperliquidLevel>,
}

impl HyperliquidBookState {
    fn apply_to_updates(
        &mut self,
        event: HyperliquidRawEvent,
        instrument: InstrumentId,
    ) -> Result<Vec<MarketDataUpdate>> {
        let timestamp =
            Timestamp::try_from(event.timestamp_ns).context("market-data timestamp is negative")?;
        match event.kind {
            HyperliquidRawEventKind::L2Book { bids, asks } => {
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
            HyperliquidRawEventKind::Bbo { bid, ask } => {
                let bid_changed = self.apply_bbo_level(Side::Buy, bid);
                let ask_changed = self.apply_bbo_level(Side::Sell, ask);
                if bid_changed || ask_changed {
                    Ok(vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
                        timestamp,
                        instrument,
                        self.feed_levels(Side::Buy),
                        self.feed_levels(Side::Sell),
                    ))])
                } else {
                    Ok(Vec::new())
                }
            }
            HyperliquidRawEventKind::Trade { side, price, size } => {
                Ok(vec![MarketDataUpdate::trade_update(
                    instrument,
                    TradeUpdate::new(timestamp, side, price, size),
                )])
            }
        }
    }

    fn apply_bbo_level(&mut self, side: Side, level: Option<HyperliquidLevel>) -> bool {
        let Some(level) = level else {
            return !self.clear_side(side).is_empty();
        };

        let removed_count = self.remove_levels_better_than(side, level.price).len();
        let before = self.set_level(side, level.clone());
        removed_count > 0 || before != level.size
    }

    fn clear_side(&mut self, side: Side) -> Vec<HyperliquidLevel> {
        match side {
            Side::Buy => std::mem::take(&mut self.bids),
            Side::Sell => std::mem::take(&mut self.asks),
        }
    }

    fn remove_levels_better_than(&mut self, side: Side, price: f64) -> Vec<HyperliquidLevel> {
        let levels = match side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        };
        let removed = levels
            .iter()
            .filter(|level| better_price(side, level.price, price))
            .cloned()
            .collect::<Vec<_>>();
        levels.retain(|level| !better_price(side, level.price, price));
        removed
    }

    fn set_level(&mut self, side: Side, level: HyperliquidLevel) -> f64 {
        let levels = match side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        };
        let before = levels
            .iter()
            .find(|existing| existing.price == level.price)
            .map(|existing| existing.size)
            .unwrap_or(0.0);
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
        before
    }

    fn feed_levels(&self, side: Side) -> Vec<FeedBookLevel> {
        let levels = match side {
            Side::Buy => &self.bids,
            Side::Sell => &self.asks,
        };
        levels
            .iter()
            .map(|level| FeedBookLevel::aggregate(level.price, level.size))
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
    events: &mut Vec<HyperliquidRawEvent>,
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
        events.push(HyperliquidRawEvent {
            timestamp_ns,
            kind: event_kind(fields)?,
        });
    }
    Ok(())
}

fn event_kind(fields: &[(String, AvroValue)]) -> Result<HyperliquidRawEventKind> {
    let (payload_index, payload_fields) = union_record_field(fields, "payload")?;
    match payload_index {
        0 => Ok(HyperliquidRawEventKind::L2Book {
            bids: levels(array_field(payload_fields, "bids")?)?,
            asks: levels(array_field(payload_fields, "asks")?)?,
        }),
        1 => Ok(HyperliquidRawEventKind::Bbo {
            bid: optional_level(payload_fields, "bid")?,
            ask: optional_level(payload_fields, "ask")?,
        }),
        2 => Ok(HyperliquidRawEventKind::Trade {
            side: side_field(payload_fields, "side")?,
            price: double_field(payload_fields, "price")?,
            size: double_field(payload_fields, "size")?,
        }),
        other => bail!("unsupported Hyperliquid payload union index {other}"),
    }
}

fn levels(values: &[AvroValue]) -> Result<Vec<HyperliquidLevel>> {
    values
        .iter()
        .map(|value| level(record_fields(value)?))
        .collect()
}

fn optional_level(fields: &[(String, AvroValue)], name: &str) -> Result<Option<HyperliquidLevel>> {
    match super::field(fields, name)? {
        AvroValue::Union(0, value) if matches!(value.as_ref(), AvroValue::Null) => Ok(None),
        AvroValue::Union(1, value) => Ok(Some(level(record_fields(value)?)?)),
        other => bail!("field {name} expected optional Hyperliquid level, got {other:?}"),
    }
}

fn level(fields: &[(String, AvroValue)]) -> Result<HyperliquidLevel> {
    Ok(HyperliquidLevel {
        price: double_field(fields, "price")?,
        size: double_field(fields, "size")?,
    })
}

fn market_data_file_path(market_data_root: &Path, coin: &str, window_start_ns: i64) -> PathBuf {
    let dt = Utc.timestamp_nanos(window_start_ns);
    market_data_root
        .join("hyperliquid")
        .join("events")
        .join(coin)
        .join(format!("{:04}", dt.year()))
        .join(format!("{:02}", dt.month()))
        .join(format!("{:02}", dt.day()))
        .join(format!("{window_start_ns}.avro"))
}

fn normalize_hyperliquid_coin(value: &str) -> String {
    value.trim().to_ascii_uppercase()
}

fn normalize_hyperliquid_symbol(value: &str) -> String {
    value.replace('/', "").to_ascii_uppercase()
}

fn better_price(side: Side, candidate: f64, current: f64) -> bool {
    match side {
        Side::Buy => candidate > current,
        Side::Sell => candidate < current,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_config_includes_requested_perp_markets() {
        let source = HyperliquidHistoricalSource::new(None).unwrap();
        for instrument in [
            "HYPERLIQUID.MONUSDCP",
            "HYPERLIQUID.BTCUSDCP",
            "HYPERLIQUID.ETHUSDCP",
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
    fn hyperliquid_uses_configured_canonical_symbol() {
        let source = HyperliquidHistoricalSource {
            markets: vec![HyperliquidMarketConfig {
                coin: "MON".to_string(),
                symbol: "MONUSDCP".to_string(),
            }],
        };

        let market = source
            .market_for_instrument(&InstrumentId::from("HYPERLIQUID.MONUSDCP"))
            .unwrap();
        assert_eq!(market.coin, "MON");
        assert_eq!(market.symbol, "MONUSDCP");
        assert!(source
            .market_for_instrument(&InstrumentId::from("HYPERLIQUID.MON"))
            .is_err());
    }
}
