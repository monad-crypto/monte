use algo_mm_core::Side;
use algo_mm_feed::{BookUpdate, Feed, FeedBookLevel};
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Reader, types::Value as AvroValue};
use chrono::{Datelike, TimeZone, Utc};
use serde::Deserialize;
use std::{
    fs::File,
    path::{Path, PathBuf},
};

use super::{
    Args, BOOK_DEPTH, EventTypeMatch, LEVEL_INDEX_WIDTH, THREE_HOURS_NS, array_field, double_field,
    enum_string_field, env_var_any, feed_quantity_at, floor_to_window_start, format_timestamp,
    format_total, level_index, long_field, optional_long_union_field, print_feed_book, print_field,
    record_fields, replace_feed, side_field, side_label, string_field, timestamp_u64,
    union_record_field,
};

pub(super) struct CoinbaseFeedReplay {
    args: Args,
    market: CoinbaseMarketConfig,
    start_ns: i64,
    stop_ns: i64,
}

impl CoinbaseFeedReplay {
    pub(super) fn new(args: Args) -> Result<Self> {
        let (start_ns, stop_ns) = args.start_stop_ns()?;
        let config = CoinbaseMarketDataConfigFile::load(args.market_data_config.clone())?;
        let market = config.market_for_instrument(&args.instrument)?;
        Ok(Self {
            args,
            market,
            start_ns,
            stop_ns,
        })
    }

    pub(super) fn run(&self) -> Result<()> {
        let replay_start_ns = self.start_ns.saturating_sub(THREE_HOURS_NS);
        let mut book = CoinbaseBookState::default();
        let mut feed_book = self
            .args
            .print_feed_book
            .then(|| Feed::new(self.args.instrument.clone()));
        println!(
            "replay instrument={} product_id={} start={} stop={}",
            self.args.instrument,
            self.market.product_id,
            format_timestamp(self.start_ns),
            format_timestamp(self.stop_ns)
        );

        let mut event_index = 0usize;
        self.read_events(replay_start_ns, self.stop_ns, |event| {
            let before_bbo = book.bbo();
            book.apply_event(event);
            if let Some(feed) = feed_book.as_mut() {
                apply_coinbase_feed_event(feed, event)?;
            }
            let event_type_match =
                EventTypeMatch::from_coinbase_event(event, &before_bbo, &book.bbo());
            let should_print =
                event.timestamp_ns >= self.start_ns && event.timestamp_ns < self.stop_ns;
            if should_print && self.args.event_filter.matches(event_type_match) {
                event_index += 1;
                print_coinbase_event(event_index, event, &book, feed_book.as_ref());
            }
            Ok(())
        })?;
        Ok(())
    }

    fn read_events<F>(&self, start_ns: i64, end_ns: i64, mut on_event: F) -> Result<()>
    where
        F: FnMut(&CoinbaseMarketEvent) -> Result<()>,
    {
        let mut window_start_ns = floor_to_window_start(start_ns);
        while window_start_ns < end_ns {
            let path = coinbase_event_file_path(
                &self.args.market_data_root,
                &self.market.product_id,
                window_start_ns,
            );
            if path.exists() {
                read_coinbase_event_file(&path, start_ns, end_ns, &mut on_event)?;
            }
            window_start_ns += THREE_HOURS_NS;
        }
        Ok(())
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
                markets: vec![
                    CoinbaseMarketDataConfigMarket {
                        product_id: Some("MON-USD".to_owned()),
                        symbol: Some("MONUSD".to_owned()),
                    },
                    CoinbaseMarketDataConfigMarket {
                        product_id: Some("BTC-USD".to_owned()),
                        symbol: Some("BTCUSD".to_owned()),
                    },
                    CoinbaseMarketDataConfigMarket {
                        product_id: Some("ETH-USD".to_owned()),
                        symbol: Some("ETHUSD".to_owned()),
                    },
                ],
            });
        };
        let raw = std::fs::read_to_string(&path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        serde_json::from_str(&raw)
            .with_context(|| format!("failed to parse config {}", path.display()))
    }

    fn market_for_instrument(&self, instrument: &str) -> Result<CoinbaseMarketConfig> {
        for market in &self.markets {
            let product_id = market.product_id.clone().or_else(|| {
                market
                    .symbol
                    .as_deref()
                    .map(coinbase_product_id_from_symbol)
            });
            let Some(product_id) = product_id else {
                continue;
            };
            let symbol = market.symbol.as_deref().unwrap_or(product_id.as_str());
            let market_config = CoinbaseMarketConfig {
                product_id: normalize_coinbase_product_id(&product_id),
                symbol: normalize_coinbase_symbol(symbol),
            };
            if market_config.instrument() == instrument {
                return Ok(market_config);
            }
        }

        Err(anyhow!(
            "no Coinbase market configured for instrument {instrument}"
        ))
    }
}

#[derive(Deserialize)]
struct CoinbaseMarketDataConfigMarket {
    #[serde(default, alias = "productId")]
    product_id: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
}

#[derive(Clone)]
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
struct CoinbaseMarketEvent {
    event_type: String,
    sequence_number: i64,
    source_sequence: Option<i64>,
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    product_id: String,
    payload: CoinbasePayload,
}

#[derive(Clone, Debug)]
enum CoinbasePayload {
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
        trade_id: String,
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

#[derive(Clone, Debug, PartialEq)]
struct CoinbaseBbo {
    bid: Option<(f64, f64)>,
    ask: Option<(f64, f64)>,
}

impl CoinbaseBbo {
    fn same_prices(&self, other: &Self) -> bool {
        self.bid.map(|(price, _)| price) == other.bid.map(|(price, _)| price)
            && self.ask.map(|(price, _)| price) == other.ask.map(|(price, _)| price)
    }
}

impl EventTypeMatch {
    fn from_coinbase_event(
        event: &CoinbaseMarketEvent,
        before_bbo: &CoinbaseBbo,
        after_bbo: &CoinbaseBbo,
    ) -> Self {
        Self {
            trade: matches!(&event.payload, CoinbasePayload::Trade { .. }),
            bbo_quantity: before_bbo != after_bbo,
            bbo_price: !before_bbo.same_prices(after_bbo),
        }
    }
}

#[derive(Default)]
struct CoinbaseBookState {
    bids: Vec<CoinbaseLevel>,
    asks: Vec<CoinbaseLevel>,
}

impl CoinbaseBookState {
    fn bbo(&self) -> CoinbaseBbo {
        CoinbaseBbo {
            bid: self.bids.first().map(|level| (level.price, level.size)),
            ask: self.asks.first().map(|level| (level.price, level.size)),
        }
    }

    fn apply_event(&mut self, event: &CoinbaseMarketEvent) {
        match &event.payload {
            CoinbasePayload::Snapshot { bids, asks } => {
                self.bids = bids.clone();
                self.asks = asks.clone();
                self.sort();
            }
            CoinbasePayload::L2Update { changes } => {
                for change in changes {
                    self.set_level(
                        change.side,
                        CoinbaseLevel {
                            price: change.price,
                            size: change.size,
                        },
                    );
                }
            }
            CoinbasePayload::Trade { .. } => {}
        }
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
            *existing = level;
        } else {
            levels.push(level);
        }
        self.sort();
    }

    fn displayed_levels(&self, side: Side) -> Vec<&CoinbaseLevel> {
        match side {
            Side::Buy => self.bids.iter().take(BOOK_DEPTH).collect(),
            Side::Sell => self.asks.iter().take(BOOK_DEPTH).rev().collect(),
        }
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

fn apply_coinbase_feed_event(feed: &mut Feed, event: &CoinbaseMarketEvent) -> Result<()> {
    match &event.payload {
        CoinbasePayload::Snapshot { bids, asks } => {
            replace_feed(feed, coinbase_feed_levels(bids), coinbase_feed_levels(asks));
        }
        CoinbasePayload::L2Update { changes } => {
            let timestamp = timestamp_u64(event.timestamp_ns)?;
            for change in changes {
                let qty_before = feed_quantity_at(feed, change.side, change.price);
                feed.apply_book_update(&BookUpdate::new(
                    timestamp,
                    change.side,
                    change.price,
                    qty_before,
                    change.size,
                ));
            }
        }
        CoinbasePayload::Trade { .. } => {}
    }
    Ok(())
}

fn coinbase_feed_levels(levels: &[CoinbaseLevel]) -> Vec<FeedBookLevel> {
    levels
        .iter()
        .map(|level| FeedBookLevel::aggregate(level.price, level.size))
        .collect()
}

fn print_coinbase_event(
    event_index: usize,
    event: &CoinbaseMarketEvent,
    book: &CoinbaseBookState,
    feed: Option<&Feed>,
) {
    println!();
    println!("event:");
    print_field("index", event_index);
    print_field("event_type", &event.event_type);
    print_field("sequence_number", event.sequence_number);
    match event.source_sequence {
        Some(sequence) => print_field("source_sequence", sequence),
        None => print_field("source_sequence", "none"),
    }
    print_field("timestamp_ns", event.timestamp_ns);
    print_field("timestamp_utc", format_timestamp(event.timestamp_ns));
    print_field("received_timestamp_ns", event.received_timestamp_ns);
    print_field(
        "received_timestamp_utc",
        format_timestamp(event.received_timestamp_ns),
    );
    print_field("product_id", &event.product_id);
    println!("payload:");
    match &event.payload {
        CoinbasePayload::Snapshot { bids, asks } => {
            print_field("payload_type", "Snapshot");
            print_field("bid_level_count", bids.len());
            print_field("ask_level_count", asks.len());
        }
        CoinbasePayload::L2Update { changes } => {
            print_field("payload_type", "L2Update");
            print_field("change_count", changes.len());
            for (idx, change) in changes.iter().enumerate() {
                print_field(&format!("change_{idx}_side"), side_label(change.side));
                print_field(
                    &format!("change_{idx}_price"),
                    format!("{:.6}", change.price),
                );
                print_field(&format!("change_{idx}_size"), format!("{:.6}", change.size));
            }
        }
        CoinbasePayload::Trade {
            side,
            price,
            size,
            trade_id,
        } => {
            print_field("payload_type", "Trade");
            print_field("side", side_label(*side));
            print_field("price", format!("{price:.6}"));
            print_field("size", format!("{size:.6}"));
            print_field("trade_id", trade_id);
        }
    }
    print_coinbase_book(book);
    if let Some(feed) = feed {
        print_feed_book(feed);
    }
}

fn print_coinbase_book(book: &CoinbaseBookState) {
    println!("book top_{}:", BOOK_DEPTH);
    print_coinbase_side("asks", book.displayed_levels(Side::Sell), false);
    print_coinbase_side("bids", book.displayed_levels(Side::Buy), true);
}

fn print_coinbase_side(label: &str, displayed_levels: Vec<&CoinbaseLevel>, innermost_first: bool) {
    println!("  {label}:");
    for (display_idx, level) in displayed_levels.iter().enumerate() {
        let level_idx = level_index(display_idx, displayed_levels.len(), innermost_first);
        println!(
            "    {:>index_width$} price={:.6} total={}",
            level_idx,
            level.price,
            format_total(level.size),
            index_width = LEVEL_INDEX_WIDTH
        );
    }
}

fn read_coinbase_event_file<F>(
    path: &Path,
    start_ns: i64,
    end_ns: i64,
    on_event: &mut F,
) -> Result<()>
where
    F: FnMut(&CoinbaseMarketEvent) -> Result<()>,
{
    let file = File::open(path).with_context(|| format!("failed to open {}", path.display()))?;
    let reader = Reader::new(file).with_context(|| format!("failed to read {}", path.display()))?;
    for value in reader {
        let value = value.with_context(|| format!("failed to decode {}", path.display()))?;
        let fields = record_fields(&value)?;
        let timestamp_ns = long_field(fields, "timestampNs")?;
        if timestamp_ns < start_ns || timestamp_ns >= end_ns {
            continue;
        }
        let event = coinbase_event(fields)?;
        on_event(&event)?;
    }
    Ok(())
}

fn coinbase_event(fields: &[(String, AvroValue)]) -> Result<CoinbaseMarketEvent> {
    Ok(CoinbaseMarketEvent {
        event_type: enum_string_field(fields, "eventType")?.to_owned(),
        sequence_number: long_field(fields, "sequenceNumber")?,
        source_sequence: optional_long_union_field(fields, "sourceSequence")?,
        timestamp_ns: long_field(fields, "timestampNs")?,
        received_timestamp_ns: long_field(fields, "receivedTimestampNs")?,
        product_id: string_field(fields, "productId")?.to_owned(),
        payload: coinbase_payload(fields)?,
    })
}

fn coinbase_payload(fields: &[(String, AvroValue)]) -> Result<CoinbasePayload> {
    let (payload_index, payload_fields) = union_record_field(fields, "payload")?;
    match payload_index {
        0 => Ok(CoinbasePayload::Snapshot {
            bids: coinbase_levels(array_field(payload_fields, "bids")?)?,
            asks: coinbase_levels(array_field(payload_fields, "asks")?)?,
        }),
        1 => Ok(CoinbasePayload::L2Update {
            changes: coinbase_level_changes(array_field(payload_fields, "changes")?)?,
        }),
        2 => Ok(CoinbasePayload::Trade {
            side: side_field(payload_fields, "side")?,
            price: double_field(payload_fields, "price")?,
            size: double_field(payload_fields, "size")?,
            trade_id: string_field(payload_fields, "tradeId")?.to_owned(),
        }),
        other => bail!("unsupported Coinbase payload union index {other}"),
    }
}

fn coinbase_levels(values: &[AvroValue]) -> Result<Vec<CoinbaseLevel>> {
    values
        .iter()
        .map(|value| coinbase_level(record_fields(value)?))
        .collect()
}

fn coinbase_level(fields: &[(String, AvroValue)]) -> Result<CoinbaseLevel> {
    Ok(CoinbaseLevel {
        price: double_field(fields, "price")?,
        size: double_field(fields, "size")?,
    })
}

fn coinbase_level_changes(values: &[AvroValue]) -> Result<Vec<CoinbaseLevelChange>> {
    values
        .iter()
        .map(|value| coinbase_level_change(record_fields(value)?))
        .collect()
}

fn coinbase_level_change(fields: &[(String, AvroValue)]) -> Result<CoinbaseLevelChange> {
    Ok(CoinbaseLevelChange {
        side: side_field(fields, "side")?,
        price: double_field(fields, "price")?,
        size: double_field(fields, "size")?,
    })
}

fn coinbase_event_file_path(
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

    fn coinbase_level(price: f64, size: f64) -> CoinbaseLevel {
        CoinbaseLevel { price, size }
    }

    fn coinbase_event(payload: CoinbasePayload) -> CoinbaseMarketEvent {
        CoinbaseMarketEvent {
            event_type: match &payload {
                CoinbasePayload::Snapshot { .. } => "Snapshot",
                CoinbasePayload::L2Update { .. } => "L2Update",
                CoinbasePayload::Trade { .. } => "Trade",
            }
            .to_owned(),
            sequence_number: 1,
            source_sequence: Some(2),
            timestamp_ns: 3,
            received_timestamp_ns: 4,
            product_id: "MON-USD".to_owned(),
            payload,
        }
    }

    #[test]
    fn coinbase_replay_updates_aggregate_book_and_event_type_match() {
        let mut book = CoinbaseBookState::default();
        let snapshot = coinbase_event(CoinbasePayload::Snapshot {
            bids: vec![coinbase_level(100.0, 5.0)],
            asks: vec![coinbase_level(101.0, 6.0), coinbase_level(102.0, 7.0)],
        });

        let before_bbo = book.bbo();
        book.apply_event(&snapshot);
        let snapshot_match =
            EventTypeMatch::from_coinbase_event(&snapshot, &before_bbo, &book.bbo());

        assert!(snapshot_match.bbo_quantity);
        assert!(snapshot_match.bbo_price);
        assert_eq!(book.displayed_levels(Side::Sell)[0].price, 102.0);
        assert_eq!(book.displayed_levels(Side::Sell)[1].price, 101.0);

        let quantity_update = coinbase_event(CoinbasePayload::L2Update {
            changes: vec![CoinbaseLevelChange {
                side: Side::Buy,
                price: 100.0,
                size: 8.0,
            }],
        });
        let before_bbo = book.bbo();
        book.apply_event(&quantity_update);
        let quantity_match =
            EventTypeMatch::from_coinbase_event(&quantity_update, &before_bbo, &book.bbo());

        assert!(quantity_match.bbo_quantity);
        assert!(!quantity_match.bbo_price);
        assert_eq!(book.bbo().bid, Some((100.0, 8.0)));

        let price_update = coinbase_event(CoinbasePayload::L2Update {
            changes: vec![CoinbaseLevelChange {
                side: Side::Sell,
                price: 100.5,
                size: 1.0,
            }],
        });
        let before_bbo = book.bbo();
        book.apply_event(&price_update);
        let price_match =
            EventTypeMatch::from_coinbase_event(&price_update, &before_bbo, &book.bbo());

        assert!(price_match.bbo_quantity);
        assert!(price_match.bbo_price);
        assert_eq!(book.bbo().ask, Some((100.5, 1.0)));

        let trade = coinbase_event(CoinbasePayload::Trade {
            side: Side::Sell,
            price: 100.5,
            size: 2.0,
            trade_id: "1".to_owned(),
        });
        let before_bbo = book.bbo();
        book.apply_event(&trade);
        let trade_match = EventTypeMatch::from_coinbase_event(&trade, &before_bbo, &book.bbo());

        assert!(trade_match.trade);
        assert!(!trade_match.bbo_quantity);
        assert!(!trade_match.bbo_price);
    }
}
