use super::continuation::ReplayContinuation;
use super::segments::Segments;
use crate::avro_files::{discover_avro_files, ensure_partition_covers_end};
use algo_mm_core::{InstrumentId, Side, Timestamp};
use algo_mm_engine::{BookSnapshot, MarketDataPacket, MarketDataUpdate};
use algo_mm_feed::{FeedBookLevel, TradeUpdate};
use anyhow::{Context, Result, anyhow};
use serde::Deserialize;
use std::{
    fs,
    path::{Path, PathBuf},
};

#[cfg(feature = "profiling")]
use super::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};
use super::{archived_side, canonical_market_data_config_path, collect_packets};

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
        require_end_coverage: bool,
        mut continuation: Option<&mut ReplayContinuation>,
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
        let mut transient = Segments::transient();
        let segments = match continuation.as_deref_mut() {
            Some(state) => state.segments(),
            None => &mut transient,
        };
        self.read_events(
            segments,
            market_data_root,
            &market.coin,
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

        let mut local_state = HyperliquidBookState::default();
        let book = match continuation {
            Some(state) => state.book::<HyperliquidBookState>(),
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

    #[allow(clippy::too_many_arguments)]
    fn read_events(
        &self,
        segments: &mut Segments,
        market_data_root: &Path,
        coin: &str,
        start_ns: i64,
        end_ns: i64,
        dataset_name: &str,
        require_end_coverage: bool,
        events: &mut Vec<HyperliquidRawEvent>,
    ) -> Result<()> {
        let partition_root = market_data_partition_root(market_data_root, coin);
        let paths = discover_avro_files(&partition_root, start_ns, end_ns)?;
        if require_end_coverage {
            ensure_partition_covers_end(&partition_root, &paths, end_ns, dataset_name)?;
        }
        segments.retain(&paths);
        for path in &paths {
            read_events(segments.rows(path)?, start_ns, end_ns, events);
        }
        Ok(())
    }

    fn market_for_instrument(&self, instrument: &InstrumentId) -> Result<HyperliquidMarketConfig> {
        self.markets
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

/// The archived payload union, read by branch index in declaration order.
#[derive(Clone, Debug, Deserialize)]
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
        #[serde(deserialize_with = "archived_side")]
        side: Side,
        price: f64,
        size: f64,
    },
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
struct HyperliquidLevel {
    price: f64,
    size: f64,
    #[serde(rename = "numOrders")]
    num_orders: i64,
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
            existing.num_orders = level.num_orders;
        } else {
            levels.push(level);
        }
        self.sort();
        before
    }

    /// A count outside the range a level holds reads as unknown rather than
    /// failing the segment: nothing prices against it, and `None` is the state
    /// every level already takes once the feed changes its quantity. The live
    /// recorder degrades the same way.
    fn feed_levels(&self, side: Side) -> Vec<FeedBookLevel> {
        let levels = match side {
            Side::Buy => &self.bids,
            Side::Sell => &self.asks,
        };
        levels
            .iter()
            .map(|level| {
                FeedBookLevel::aggregate(level.price, level.size)
                    .with_order_count(u32::try_from(level.num_orders).ok())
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

/// An archived record, as far as replay reads it.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedRecord {
    received_timestamp_ns: i64,
    payload: HyperliquidRawEventKind,
}

fn read_events(
    records: &[ArchivedRecord],
    start_ns: i64,
    end_ns: i64,
    events: &mut Vec<HyperliquidRawEvent>,
) {
    for record in records {
        // Replay runs on receive time: the clock a live strategy saw,
        // rather than an exchange clock that can lag or jump.
        let timestamp_ns = record.received_timestamp_ns;
        if timestamp_ns < start_ns || timestamp_ns >= end_ns {
            continue;
        }
        events.push(HyperliquidRawEvent {
            timestamp_ns,
            kind: record.payload.clone(),
        });
    }
}

fn market_data_partition_root(market_data_root: &Path, coin: &str) -> PathBuf {
    market_data_root
        .join("hyperliquid")
        .join("events")
        .join(coin)
}

/// Normalise a Hyperliquid coin string.
///
/// For builder-deployed perp (BDP) markets the coin is `"<dex>:<asset>"`. The
/// dex namespace is case-sensitive on Hyperliquid (`xyz` ≠ `XYZ`) so we must
/// preserve it verbatim; only the asset portion gets uppercased.
fn normalize_hyperliquid_coin(value: &str) -> String {
    let trimmed = value.trim();
    match trimmed.split_once(':') {
        Some((dex, asset)) => format!("{dex}:{}", asset.to_ascii_uppercase()),
        None => trimmed.to_ascii_uppercase(),
    }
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

    fn level(price: f64, size: f64) -> HyperliquidLevel {
        HyperliquidLevel {
            price,
            size,
            num_orders: 1,
        }
    }

    fn prices(levels: &[HyperliquidLevel]) -> Vec<f64> {
        levels.iter().map(|level| level.price).collect()
    }

    fn sizes(levels: &[HyperliquidLevel]) -> Vec<f64> {
        levels.iter().map(|level| level.size).collect()
    }

    /// A snapshot replaces both sides and orders each best first.
    #[test]
    fn snapshot_orders_each_side_best_first() {
        let mut book = HyperliquidBookState::default();
        let updates = book
            .apply_to_updates(
                HyperliquidRawEvent {
                    timestamp_ns: 1,
                    kind: HyperliquidRawEventKind::L2Book {
                        bids: vec![level(99.0, 1.0), level(101.0, 2.0), level(100.0, 3.0)],
                        asks: vec![level(104.0, 1.0), level(102.0, 2.0), level(103.0, 3.0)],
                    },
                },
                InstrumentId::from("HYPERLIQUID.BTCUSDCP"),
            )
            .unwrap();

        assert_eq!(updates.len(), 1);
        assert_eq!(prices(&book.bids), vec![101.0, 100.0, 99.0]);
        assert_eq!(prices(&book.asks), vec![102.0, 103.0, 104.0]);
    }

    /// Every level carries the order count Hyperliquid reported for it, and a
    /// BBO that resizes a resting level replaces its count too.
    #[test]
    fn snapshots_carry_the_reported_order_counts() {
        let counted = |price, size, num_orders| HyperliquidLevel {
            price,
            size,
            num_orders,
        };
        let instrument = InstrumentId::from("HYPERLIQUID.BTCUSDCP");
        let mut book = HyperliquidBookState::default();
        book.apply_to_updates(
            HyperliquidRawEvent {
                timestamp_ns: 1,
                kind: HyperliquidRawEventKind::L2Book {
                    bids: vec![counted(101.0, 2.0, 3), counted(100.0, 1.0, 1)],
                    asks: vec![counted(102.0, 4.0, 5)],
                },
            },
            instrument.clone(),
        )
        .unwrap();

        let updates = book
            .apply_to_updates(
                HyperliquidRawEvent {
                    timestamp_ns: 2,
                    kind: HyperliquidRawEventKind::Bbo {
                        bid: Some(counted(101.0, 6.0, 4)),
                        ask: Some(counted(102.0, 4.0, 5)),
                    },
                },
                instrument,
            )
            .unwrap();

        let snapshot = updates[0].as_book_snapshot().unwrap();
        let counts = |levels: &[FeedBookLevel]| {
            levels
                .iter()
                .map(|level| level.order_count)
                .collect::<Vec<_>>()
        };
        assert_eq!(counts(&snapshot.bids), [Some(4), Some(1)]);
        assert_eq!(counts(&snapshot.asks), [Some(5)]);
    }

    /// The archived count is a `long`, so one outside the range a level holds
    /// reads as unknown. Failing the segment would lose a whole replay window
    /// over a field nothing prices against, and the recorder keeps going.
    #[test]
    fn an_out_of_range_order_count_reads_as_unknown() {
        let mut book = HyperliquidBookState::default();
        let updates = book
            .apply_to_updates(
                HyperliquidRawEvent {
                    timestamp_ns: 1,
                    kind: HyperliquidRawEventKind::L2Book {
                        bids: vec![HyperliquidLevel {
                            price: 101.0,
                            size: 2.0,
                            num_orders: -1,
                        }],
                        asks: vec![HyperliquidLevel {
                            price: 102.0,
                            size: 4.0,
                            num_orders: i64::from(u32::MAX) + 1,
                        }],
                    },
                },
                InstrumentId::from("HYPERLIQUID.BTCUSDCP"),
            )
            .unwrap();

        let snapshot = updates[0].as_book_snapshot().unwrap();
        assert_eq!(snapshot.bids[0].order_count, None);
        assert_eq!(snapshot.asks[0].order_count, None);
    }

    /// A BBO inside the book drops everything resting better than it.
    #[test]
    fn bbo_drops_levels_better_than_the_new_top() {
        let mut book = HyperliquidBookState::default();
        book.bids = vec![level(101.0, 1.0), level(100.0, 2.0), level(99.0, 3.0)];
        book.asks = vec![level(102.0, 1.0), level(103.0, 2.0)];

        let changed = book.apply_bbo_level(Side::Buy, Some(level(100.5, 5.0)));

        assert!(changed);
        assert_eq!(prices(&book.bids), vec![100.5, 100.0, 99.0]);
        assert_eq!(sizes(&book.bids), vec![5.0, 2.0, 3.0]);
    }

    /// The ask side drops levels below a new best ask, keeping ascending order.
    #[test]
    fn bbo_drops_ask_levels_better_than_the_new_top() {
        let mut book = HyperliquidBookState::default();
        book.asks = vec![level(102.0, 1.0), level(103.0, 2.0), level(104.0, 3.0)];

        let changed = book.apply_bbo_level(Side::Sell, Some(level(103.5, 7.0)));

        assert!(changed);
        assert_eq!(prices(&book.asks), vec![103.5, 104.0]);
        assert_eq!(sizes(&book.asks), vec![7.0, 3.0]);
    }

    /// Re-sending the resting top level changes nothing and reports no change.
    #[test]
    fn bbo_repeating_the_top_level_reports_no_change() {
        let mut book = HyperliquidBookState::default();
        book.bids = vec![level(101.0, 1.0), level(100.0, 2.0)];

        let changed = book.apply_bbo_level(Side::Buy, Some(level(101.0, 1.0)));

        assert!(!changed);
        assert_eq!(prices(&book.bids), vec![101.0, 100.0]);
        assert_eq!(sizes(&book.bids), vec![1.0, 2.0]);
    }

    /// Resizing the resting top level reports a change and keeps its place.
    #[test]
    fn bbo_resizing_the_top_level_reports_a_change() {
        let mut book = HyperliquidBookState::default();
        book.bids = vec![level(101.0, 1.0), level(100.0, 2.0)];

        let changed = book.apply_bbo_level(Side::Buy, Some(level(101.0, 4.0)));

        assert!(changed);
        assert_eq!(prices(&book.bids), vec![101.0, 100.0]);
        assert_eq!(sizes(&book.bids), vec![4.0, 2.0]);
    }

    /// A level sent with no size leaves the book rather than resting at zero.
    /// The levels better than it go too, as they do for any BBO, so a zero at
    /// the top of a two level side empties it.
    #[test]
    fn bbo_with_zero_size_removes_the_level() {
        let mut book = HyperliquidBookState::default();
        book.bids = vec![level(101.0, 1.0), level(100.0, 2.0), level(99.0, 3.0)];

        let changed = book.apply_bbo_level(Side::Buy, Some(level(100.0, 0.0)));

        assert!(changed);
        assert_eq!(prices(&book.bids), vec![99.0]);
    }

    /// A BBO worse than everything resting takes its place in book order.
    #[test]
    fn bbo_below_the_book_is_inserted_in_order() {
        let mut book = HyperliquidBookState::default();
        book.bids = vec![level(101.0, 1.0), level(100.0, 2.0)];

        let changed = book.apply_bbo_level(Side::Buy, Some(level(99.5, 6.0)));

        assert!(changed);
        assert_eq!(prices(&book.bids), vec![99.5]);
        assert_eq!(sizes(&book.bids), vec![6.0]);
    }

    /// An absent BBO clears the side, and clearing an empty side is no change.
    #[test]
    fn bbo_absent_clears_the_side_once() {
        let mut book = HyperliquidBookState::default();
        book.bids = vec![level(101.0, 1.0)];

        assert!(book.apply_bbo_level(Side::Buy, None));
        assert!(book.bids.is_empty());
        assert!(!book.apply_bbo_level(Side::Buy, None));
    }

    #[test]
    fn canonical_config_includes_requested_perp_markets() {
        let source = HyperliquidHistoricalSource::new(None).unwrap();
        for instrument in [
            "HYPERLIQUID.MONUSDCP",
            "HYPERLIQUID.BTCUSDCP",
            "HYPERLIQUID.ETHUSDCP",
            "HYPERLIQUID.SOLUSDCP",
            "HYPERLIQUID.HYPEUSDC",
            "HYPERLIQUID.HYPEUSDCP",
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
        assert!(
            source
                .market_for_instrument(&InstrumentId::from("HYPERLIQUID.MON"))
                .is_err()
        );
    }
}
