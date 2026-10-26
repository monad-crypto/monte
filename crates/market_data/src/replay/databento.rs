use super::continuation::ReplayContinuation;
use super::segments::Segments;
use crate::avro_files::{discover_avro_files, ensure_partition_covers_end};
use crate::databento::DatabentoTradeSideInferer;
use algo_mm_core::{InstrumentId, Side, Timestamp};
use algo_mm_engine::{BookSnapshot, MarketDataPacket, MarketDataUpdate};
use algo_mm_feed::{BookOrder, FeedBookLevel, TradeUpdate};
use anyhow::{Context, Result, anyhow};
use serde::Deserialize;
use std::{
    fs,
    path::{Path, PathBuf},
};

#[cfg(feature = "profiling")]
use super::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};
use super::{archived_optional_side, canonical_market_data_config_path, collect_packets};

pub(crate) struct DatabentoHistoricalSource {
    markets: Vec<DatabentoMarketConfig>,
}

impl DatabentoHistoricalSource {
    pub(crate) fn new(market_data_config: Option<PathBuf>) -> Result<Self> {
        let config = DatabentoMarketDataConfigFile::load(market_data_config)?;
        Ok(Self {
            markets: config
                .markets
                .into_iter()
                .filter_map(|market| {
                    let raw_symbol = market.raw_symbol.or(market.symbol.clone())?;
                    let symbol = market.symbol.unwrap_or_else(|| raw_symbol.clone());
                    Some(DatabentoMarketConfig {
                        raw_symbol: normalize_raw_symbol(&raw_symbol),
                        symbol: normalize_instrument_symbol(&symbol),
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
            &market.raw_symbol,
            start_ns_i64,
            end_ns_i64,
            instrument.as_str(),
            require_end_coverage,
            &mut raw_events,
        )?;
        raw_events.sort_by_key(|event| event.timestamp_ns);
        #[cfg(feature = "profiling")]
        record_replay_avro_read(
            profile.as_deref_mut(),
            avro_start,
            raw_events.len().saturating_sub(raw_events_before),
        );

        let mut local_state = DatabentoTradeSideInferer::default();
        let side_inferer = match continuation {
            Some(state) => state.book::<DatabentoTradeSideInferer>(),
            None => &mut local_state,
        };
        collect_packets(
            raw_events,
            |event| event.timestamp_ns,
            end_ns_i64,
            |event| event.apply_to_updates(instrument.clone(), side_inferer),
            #[cfg(feature = "profiling")]
            profile.as_deref_mut(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn read_events(
        &self,
        segments: &mut Segments,
        market_data_root: &Path,
        raw_symbol: &str,
        start_ns: i64,
        end_ns: i64,
        dataset_name: &str,
        require_end_coverage: bool,
        events: &mut Vec<DatabentoRawEvent>,
    ) -> Result<()> {
        let partition_root = market_data_partition_root(market_data_root, raw_symbol);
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

    fn market_for_instrument(&self, instrument: &InstrumentId) -> Result<DatabentoMarketConfig> {
        self.markets
            .iter()
            .find(|market| market.instrument() == instrument.as_str())
            .cloned()
            .ok_or_else(|| anyhow!("no Databento market configured for instrument {instrument}"))
    }
}

#[derive(Default, Deserialize)]
struct DatabentoMarketDataConfigFile {
    #[serde(default)]
    markets: Vec<DatabentoMarketDataConfigMarket>,
}

impl DatabentoMarketDataConfigFile {
    fn load(path: Option<PathBuf>) -> Result<Self> {
        let path =
            path.unwrap_or_else(|| canonical_market_data_config_path("databento-market-data.json"));
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        serde_json::from_str(&raw)
            .with_context(|| format!("failed to parse config {}", path.display()))
    }
}

#[derive(Deserialize)]
struct DatabentoMarketDataConfigMarket {
    #[serde(default, alias = "rawSymbol")]
    raw_symbol: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
}

#[derive(Clone, Debug)]
struct DatabentoMarketConfig {
    raw_symbol: String,
    symbol: String,
}

impl DatabentoMarketConfig {
    fn instrument(&self) -> String {
        format!("DATABENTO.{}", self.symbol)
    }
}

#[derive(Clone, Debug)]
struct DatabentoRawEvent {
    timestamp_ns: i64,
    kind: DatabentoRawEventKind,
}

impl DatabentoRawEvent {
    fn apply_to_updates(
        self,
        instrument: InstrumentId,
        side_inferer: &mut DatabentoTradeSideInferer,
    ) -> Result<Vec<MarketDataUpdate>> {
        let timestamp =
            Timestamp::try_from(self.timestamp_ns).context("market-data timestamp is negative")?;
        match self.kind {
            DatabentoRawEventKind::Bbo {
                bid_price,
                bid_size,
                ask_price,
                ask_size,
            } => {
                side_inferer.observe_bbo(bid_price, ask_price);
                Ok(vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
                    timestamp,
                    instrument,
                    feed_levels(Side::Buy, bid_price, bid_size),
                    feed_levels(Side::Sell, ask_price, ask_size),
                ))])
            }
            DatabentoRawEventKind::Trade { side, price, size } => Ok(side_inferer
                .side_for_trade(side, price)
                .map(|side| {
                    vec![MarketDataUpdate::trade_update(
                        instrument,
                        TradeUpdate::new(timestamp, side, price, size),
                    )]
                })
                .unwrap_or_default()),
        }
    }
}

/// The archived payload union, read by branch index in declaration order.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all_fields = "camelCase")]
enum DatabentoRawEventKind {
    Bbo {
        bid_price: f64,
        bid_size: f64,
        ask_price: f64,
        ask_size: f64,
    },
    Trade {
        /// `None` for a trade Databento could not attribute.
        #[serde(deserialize_with = "archived_optional_side")]
        side: Option<Side>,
        price: f64,
        size: f64,
    },
}

/// An archived record, as far as replay reads it.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedRecord {
    ts_recv_ns: i64,
    payload: DatabentoRawEventKind,
}

fn read_events(
    records: &[ArchivedRecord],
    start_ns: i64,
    end_ns: i64,
    events: &mut Vec<DatabentoRawEvent>,
) {
    for record in records {
        // Replay runs on receive time: the clock a live strategy saw,
        // rather than an exchange clock that can lag or jump.
        let timestamp_ns = record.ts_recv_ns;
        if timestamp_ns < start_ns || timestamp_ns >= end_ns {
            continue;
        }
        events.push(DatabentoRawEvent {
            timestamp_ns,
            kind: record.payload.clone(),
        });
    }
}

fn feed_levels(side: Side, price: f64, size: f64) -> Vec<FeedBookLevel> {
    if !price.is_finite() || size <= 0.0 {
        return Vec::new();
    }
    vec![FeedBookLevel::new(
        price,
        vec![BookOrder::new(
            format!("databento-{}:{price:.12}", side_name(side)),
            size,
        )],
    )]
}

fn side_name(side: Side) -> &'static str {
    match side {
        Side::Buy => "bid",
        Side::Sell => "ask",
    }
}

fn market_data_partition_root(market_data_root: &Path, raw_symbol: &str) -> PathBuf {
    market_data_root
        .join("databento")
        .join("events")
        .join(raw_symbol)
}

fn normalize_raw_symbol(value: &str) -> String {
    value.trim().to_ascii_uppercase()
}

fn normalize_instrument_symbol(value: &str) -> String {
    value
        .trim()
        .replace(['/', '-', '_', '.'], "")
        .to_ascii_uppercase()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_config_includes_spy() {
        let source = DatabentoHistoricalSource::new(None).unwrap();
        assert!(
            source
                .market_for_instrument(&InstrumentId::from("DATABENTO.SPY"))
                .is_ok()
        );
    }

    #[test]
    fn bbo_replays_as_top_of_book_snapshot() {
        let event = DatabentoRawEvent {
            timestamp_ns: 1,
            kind: DatabentoRawEventKind::Bbo {
                bid_price: 500.0,
                bid_size: 100.0,
                ask_price: 500.01,
                ask_size: 200.0,
            },
        };

        let mut side_inferer = DatabentoTradeSideInferer::default();
        let updates = event
            .apply_to_updates(InstrumentId::from("DATABENTO.SPY"), &mut side_inferer)
            .unwrap();

        let snapshot = updates[0]
            .as_book_snapshot()
            .expect("expected book snapshot");
        assert_eq!(snapshot.bids[0].price, 500.0);
        assert_eq!(snapshot.bids[0].quantity(), 100.0);
        assert_eq!(snapshot.asks[0].price, 500.01);
        assert_eq!(snapshot.asks[0].quantity(), 200.0);
    }

    #[test]
    fn trade_replays_with_aggressor_side() {
        let event = DatabentoRawEvent {
            timestamp_ns: 2,
            kind: DatabentoRawEventKind::Trade {
                side: Some(Side::Buy),
                price: 501.0,
                size: 10.0,
            },
        };

        let mut side_inferer = DatabentoTradeSideInferer::default();
        let updates = event
            .apply_to_updates(InstrumentId::from("DATABENTO.SPY"), &mut side_inferer)
            .unwrap();

        let trade = updates[0].as_trade_update().expect("expected trade update");
        assert_eq!(trade.side, Side::Buy);
        assert_eq!(trade.price, 501.0);
        assert_eq!(trade.size, 10.0);
    }

    #[test]
    fn unknown_side_trade_uses_bbo_midpoint() {
        let mut side_inferer = DatabentoTradeSideInferer::default();
        DatabentoRawEvent {
            timestamp_ns: 1,
            kind: DatabentoRawEventKind::Bbo {
                bid_price: 759.31,
                bid_size: 100.0,
                ask_price: 759.34,
                ask_size: 200.0,
            },
        }
        .apply_to_updates(InstrumentId::from("DATABENTO.SPY"), &mut side_inferer)
        .unwrap();
        let event = DatabentoRawEvent {
            timestamp_ns: 2,
            kind: DatabentoRawEventKind::Trade {
                side: None,
                price: 759.32,
                size: 40.0,
            },
        };

        let updates = event
            .apply_to_updates(InstrumentId::from("DATABENTO.SPY"), &mut side_inferer)
            .unwrap();

        let trade = updates[0].as_trade_update().expect("expected trade update");
        assert_eq!(trade.side, Side::Sell);
        assert_eq!(trade.price, 759.32);
        assert_eq!(trade.size, 40.0);
    }

    #[test]
    fn unknown_side_trade_uses_tick_rule_after_first_trade() {
        let mut side_inferer = DatabentoTradeSideInferer::default();
        DatabentoRawEvent {
            timestamp_ns: 1,
            kind: DatabentoRawEventKind::Trade {
                side: Some(Side::Sell),
                price: 759.32,
                size: 40.0,
            },
        }
        .apply_to_updates(InstrumentId::from("DATABENTO.SPY"), &mut side_inferer)
        .unwrap();
        let event = DatabentoRawEvent {
            timestamp_ns: 2,
            kind: DatabentoRawEventKind::Trade {
                side: None,
                price: 759.33,
                size: 10.0,
            },
        };

        let updates = event
            .apply_to_updates(InstrumentId::from("DATABENTO.SPY"), &mut side_inferer)
            .unwrap();

        let trade = updates[0].as_trade_update().expect("expected trade update");
        assert_eq!(trade.side, Side::Buy);
        assert_eq!(trade.price, 759.33);
        assert_eq!(trade.size, 10.0);
    }
}
