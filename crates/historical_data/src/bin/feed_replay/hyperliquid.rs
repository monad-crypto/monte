use algo_mm_core::Side;
use algo_mm_feed::{Feed, FeedBookLevel};
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Reader, types::Value as AvroValue};
use chrono::{Datelike, TimeZone, Utc};
use serde::Deserialize;
use std::{
    fs::File,
    path::{Path, PathBuf},
};

use super::{
    Args, BOOK_DEPTH, EventTypeMatch, LEVEL_INDEX_WIDTH, THREE_HOURS_NS, array_field, better_price,
    double_field, enum_string_field, env_var_any, feed_levels, field, floor_to_window_start,
    format_timestamp, format_total, level_index, long_field, print_feed_book, print_field,
    record_fields, replace_feed, replace_feed_side, set_aggregate_feed_level, side_field,
    side_label, string_array_field, string_field, union_record_field,
};

pub(super) struct HyperliquidFeedReplay {
    args: Args,
    market: HyperliquidMarketConfig,
    start_ns: i64,
    stop_ns: i64,
}

impl HyperliquidFeedReplay {
    pub(super) fn new(args: Args) -> Result<Self> {
        let (start_ns, stop_ns) = args.start_stop_ns()?;
        let config = HyperliquidMarketDataConfigFile::load(args.market_data_config.clone())?;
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
        let mut book = HyperliquidBookState::default();
        let mut feed_book = self
            .args
            .print_feed_book
            .then(|| Feed::new(self.args.instrument.clone()));
        println!(
            "replay instrument={} market={} start={} stop={}",
            self.args.instrument,
            self.market.coin,
            format_timestamp(self.start_ns),
            format_timestamp(self.stop_ns)
        );

        let mut event_index = 0usize;
        self.read_events(replay_start_ns, self.stop_ns, |event| {
            let before_bbo = book.bbo();
            book.apply_event(event);
            if let Some(feed) = feed_book.as_mut() {
                apply_hyperliquid_feed_event(feed, event)?;
            }
            let event_type_match =
                EventTypeMatch::from_hyperliquid_event(event, &before_bbo, &book.bbo());
            let should_print =
                event.timestamp_ns >= self.start_ns && event.timestamp_ns < self.stop_ns;
            if should_print && self.args.event_filter.matches(event_type_match) {
                event_index += 1;
                print_hyperliquid_event(event_index, event, &book, feed_book.as_ref());
            }
            Ok(())
        })?;
        Ok(())
    }

    fn read_events<F>(&self, start_ns: i64, end_ns: i64, mut on_event: F) -> Result<()>
    where
        F: FnMut(&HyperliquidMarketEvent) -> Result<()>,
    {
        let mut window_start_ns = floor_to_window_start(start_ns);
        while window_start_ns < end_ns {
            let path = hyperliquid_event_file_path(
                &self.args.market_data_root,
                &self.market.coin,
                window_start_ns,
            );
            if path.exists() {
                read_hyperliquid_event_file(&path, start_ns, end_ns, &mut on_event)?;
            }
            window_start_ns += THREE_HOURS_NS;
        }
        Ok(())
    }
}

#[derive(Default, Deserialize)]
struct HyperliquidMarketDataConfigFile {
    #[serde(default)]
    markets: Vec<HyperliquidMarketDataConfigMarket>,
}

impl HyperliquidMarketDataConfigFile {
    fn load(path: Option<PathBuf>) -> Result<Self> {
        let path = path.or_else(|| {
            env_var_any(&["HYPERLIQUID_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"])
                .map(PathBuf::from)
        });
        let Some(path) = path else {
            return Ok(Self {
                markets: vec![
                    HyperliquidMarketDataConfigMarket {
                        coin: Some("MON".to_owned()),
                        symbol: Some("MONUSDCP".to_owned()),
                    },
                    HyperliquidMarketDataConfigMarket {
                        coin: Some("BTC".to_owned()),
                        symbol: Some("BTCUSDCP".to_owned()),
                    },
                    HyperliquidMarketDataConfigMarket {
                        coin: Some("ETH".to_owned()),
                        symbol: Some("ETHUSDCP".to_owned()),
                    },
                ],
            });
        };
        let raw = std::fs::read_to_string(&path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        serde_json::from_str(&raw)
            .with_context(|| format!("failed to parse config {}", path.display()))
    }

    fn market_for_instrument(&self, instrument: &str) -> Result<HyperliquidMarketConfig> {
        for market in &self.markets {
            let Some(coin) = market.coin.as_deref() else {
                continue;
            };
            let symbol = market.symbol.as_deref().unwrap_or(coin);
            let market_config = HyperliquidMarketConfig {
                coin: normalize_hyperliquid_coin(coin),
                symbol: normalize_hyperliquid_symbol(symbol),
            };
            if market_config.instrument() == instrument {
                return Ok(market_config);
            }
        }

        Err(anyhow!(
            "no Hyperliquid market configured for instrument {instrument}"
        ))
    }
}

#[derive(Deserialize)]
struct HyperliquidMarketDataConfigMarket {
    #[serde(default)]
    coin: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
}

#[derive(Clone)]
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
struct HyperliquidMarketEvent {
    event_type: String,
    sequence_number: i64,
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    payload: HyperliquidPayload,
}

#[derive(Clone, Debug)]
enum HyperliquidPayload {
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
        hash: String,
        trade_id: String,
        users: Vec<String>,
    },
}

#[derive(Clone, Debug, PartialEq)]
struct HyperliquidLevel {
    price: f64,
    size: f64,
    num_orders: i64,
}

#[derive(Clone, Debug, PartialEq)]
struct HyperliquidBbo {
    bid: Option<(f64, f64)>,
    ask: Option<(f64, f64)>,
}

impl HyperliquidBbo {
    fn same_prices(&self, other: &Self) -> bool {
        self.bid.map(|(price, _)| price) == other.bid.map(|(price, _)| price)
            && self.ask.map(|(price, _)| price) == other.ask.map(|(price, _)| price)
    }
}

impl EventTypeMatch {
    fn from_hyperliquid_event(
        event: &HyperliquidMarketEvent,
        before_bbo: &HyperliquidBbo,
        after_bbo: &HyperliquidBbo,
    ) -> Self {
        Self {
            trade: matches!(&event.payload, HyperliquidPayload::Trade { .. }),
            bbo_quantity: before_bbo != after_bbo,
            bbo_price: !before_bbo.same_prices(after_bbo),
        }
    }
}

#[derive(Default)]
struct HyperliquidBookState {
    bids: Vec<HyperliquidLevel>,
    asks: Vec<HyperliquidLevel>,
}

impl HyperliquidBookState {
    fn bbo(&self) -> HyperliquidBbo {
        HyperliquidBbo {
            bid: self.bids.first().map(|level| (level.price, level.size)),
            ask: self.asks.first().map(|level| (level.price, level.size)),
        }
    }

    fn apply_event(&mut self, event: &HyperliquidMarketEvent) {
        match &event.payload {
            HyperliquidPayload::L2Book { bids, asks } => {
                self.bids = bids.clone();
                self.asks = asks.clone();
                self.sort();
            }
            HyperliquidPayload::Bbo { bid, ask } => {
                self.apply_bbo_level(Side::Buy, bid.clone());
                self.apply_bbo_level(Side::Sell, ask.clone());
            }
            HyperliquidPayload::Trade { .. } => {}
        }
    }

    fn apply_bbo_level(&mut self, side: Side, level: Option<HyperliquidLevel>) {
        let Some(level) = level else {
            self.clear_side(side);
            return;
        };

        self.remove_levels_better_than(side, level.price);
        self.set_level(side, level);
    }

    fn clear_side(&mut self, side: Side) {
        match side {
            Side::Buy => self.bids.clear(),
            Side::Sell => self.asks.clear(),
        }
    }

    fn remove_levels_better_than(&mut self, side: Side, price: f64) {
        let levels = match side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        };
        levels.retain(|level| !better_price(side, level.price, price));
    }

    fn set_level(&mut self, side: Side, level: HyperliquidLevel) {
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

    fn displayed_levels(&self, side: Side) -> Vec<&HyperliquidLevel> {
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

fn apply_hyperliquid_feed_event(feed: &mut Feed, event: &HyperliquidMarketEvent) -> Result<()> {
    match &event.payload {
        HyperliquidPayload::L2Book { bids, asks } => {
            replace_feed(
                feed,
                hyperliquid_feed_levels(bids),
                hyperliquid_feed_levels(asks),
            );
        }
        HyperliquidPayload::Bbo { bid, ask } => {
            apply_hyperliquid_feed_bbo_level(feed, Side::Buy, bid.as_ref());
            apply_hyperliquid_feed_bbo_level(feed, Side::Sell, ask.as_ref());
        }
        HyperliquidPayload::Trade { .. } => {}
    }
    Ok(())
}

fn apply_hyperliquid_feed_bbo_level(feed: &mut Feed, side: Side, level: Option<&HyperliquidLevel>) {
    let Some(level) = level else {
        replace_feed_side(feed, side, Vec::new());
        return;
    };

    let mut levels = feed_levels(feed, side);
    levels.retain(|existing| !better_price(side, existing.price, level.price));
    set_aggregate_feed_level(&mut levels, level.price, level.size);
    replace_feed_side(feed, side, levels);
}

fn hyperliquid_feed_levels(levels: &[HyperliquidLevel]) -> Vec<FeedBookLevel> {
    levels
        .iter()
        .map(|level| FeedBookLevel::aggregate(level.price, level.size))
        .collect()
}

fn print_hyperliquid_event(
    event_index: usize,
    event: &HyperliquidMarketEvent,
    book: &HyperliquidBookState,
    feed: Option<&Feed>,
) {
    println!();
    println!("event:");
    print_field("index", event_index);
    print_field("event_type", &event.event_type);
    print_field("sequence_number", event.sequence_number);
    print_field("timestamp_ns", event.timestamp_ns);
    print_field("timestamp_utc", format_timestamp(event.timestamp_ns));
    print_field("received_timestamp_ns", event.received_timestamp_ns);
    print_field(
        "received_timestamp_utc",
        format_timestamp(event.received_timestamp_ns),
    );
    println!("payload:");
    match &event.payload {
        HyperliquidPayload::L2Book { bids, asks } => {
            print_field("payload_type", "L2Book");
            print_field("bid_level_count", bids.len());
            print_field("ask_level_count", asks.len());
        }
        HyperliquidPayload::Bbo { bid, ask } => {
            print_field("payload_type", "Bbo");
            print_optional_hyperliquid_level("bid", bid.as_ref());
            print_optional_hyperliquid_level("ask", ask.as_ref());
        }
        HyperliquidPayload::Trade {
            side,
            price,
            size,
            hash,
            trade_id,
            users,
        } => {
            print_field("payload_type", "Trade");
            print_field("side", side_label(*side));
            print_field("price", format!("{price:.6}"));
            print_field("size", format!("{size:.6}"));
            print_field("hash", hash);
            print_field("trade_id", trade_id);
            print_field("users", users.join(","));
        }
    }
    print_hyperliquid_book(book);
    if let Some(feed) = feed {
        print_feed_book(feed);
    }
}

fn print_optional_hyperliquid_level(prefix: &str, level: Option<&HyperliquidLevel>) {
    match level {
        Some(level) => {
            print_field(&format!("{prefix}_price"), format!("{:.6}", level.price));
            print_field(&format!("{prefix}_size"), format!("{:.6}", level.size));
            print_field(&format!("{prefix}_num_orders"), level.num_orders);
        }
        None => print_field(prefix, "none"),
    }
}

fn print_hyperliquid_book(book: &HyperliquidBookState) {
    println!("book top_{}:", BOOK_DEPTH);
    print_hyperliquid_side("asks", book.displayed_levels(Side::Sell), false);
    print_hyperliquid_side("bids", book.displayed_levels(Side::Buy), true);
}

fn print_hyperliquid_side(
    label: &str,
    displayed_levels: Vec<&HyperliquidLevel>,
    innermost_first: bool,
) {
    println!("  {label}:");
    for (display_idx, level) in displayed_levels.iter().enumerate() {
        let level_idx = level_index(display_idx, displayed_levels.len(), innermost_first);
        println!(
            "    {:>index_width$} price={:.6} total={} num_orders={}",
            level_idx,
            level.price,
            format_total(level.size),
            level.num_orders,
            index_width = LEVEL_INDEX_WIDTH
        );
    }
}

fn read_hyperliquid_event_file<F>(
    path: &Path,
    start_ns: i64,
    end_ns: i64,
    on_event: &mut F,
) -> Result<()>
where
    F: FnMut(&HyperliquidMarketEvent) -> Result<()>,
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
        let event = hyperliquid_event(fields)?;
        on_event(&event)?;
    }
    Ok(())
}

fn hyperliquid_event(fields: &[(String, AvroValue)]) -> Result<HyperliquidMarketEvent> {
    Ok(HyperliquidMarketEvent {
        event_type: enum_string_field(fields, "eventType")?.to_owned(),
        sequence_number: long_field(fields, "sequenceNumber")?,
        timestamp_ns: long_field(fields, "timestampNs")?,
        received_timestamp_ns: long_field(fields, "receivedTimestampNs")?,
        payload: hyperliquid_payload(fields)?,
    })
}

fn hyperliquid_payload(fields: &[(String, AvroValue)]) -> Result<HyperliquidPayload> {
    let (payload_index, payload_fields) = union_record_field(fields, "payload")?;
    match payload_index {
        0 => Ok(HyperliquidPayload::L2Book {
            bids: hyperliquid_levels(array_field(payload_fields, "bids")?)?,
            asks: hyperliquid_levels(array_field(payload_fields, "asks")?)?,
        }),
        1 => Ok(HyperliquidPayload::Bbo {
            bid: optional_hyperliquid_level(payload_fields, "bid")?,
            ask: optional_hyperliquid_level(payload_fields, "ask")?,
        }),
        2 => Ok(HyperliquidPayload::Trade {
            side: side_field(payload_fields, "side")?,
            price: double_field(payload_fields, "price")?,
            size: double_field(payload_fields, "size")?,
            hash: string_field(payload_fields, "hash")?.to_owned(),
            trade_id: string_field(payload_fields, "tradeId")?.to_owned(),
            users: string_array_field(payload_fields, "users")?,
        }),
        other => bail!("unsupported Hyperliquid payload union index {other}"),
    }
}

fn hyperliquid_levels(values: &[AvroValue]) -> Result<Vec<HyperliquidLevel>> {
    values
        .iter()
        .map(|value| hyperliquid_level(record_fields(value)?))
        .collect()
}

fn optional_hyperliquid_level(
    fields: &[(String, AvroValue)],
    name: &str,
) -> Result<Option<HyperliquidLevel>> {
    match field(fields, name)? {
        AvroValue::Union(0, value) if matches!(value.as_ref(), AvroValue::Null) => Ok(None),
        AvroValue::Union(1, value) => Ok(Some(hyperliquid_level(record_fields(value)?)?)),
        other => bail!("field {name} expected optional Hyperliquid level, got {other:?}"),
    }
}

fn hyperliquid_level(fields: &[(String, AvroValue)]) -> Result<HyperliquidLevel> {
    Ok(HyperliquidLevel {
        price: double_field(fields, "price")?,
        size: double_field(fields, "size")?,
        num_orders: long_field(fields, "numOrders")?,
    })
}

fn hyperliquid_event_file_path(
    market_data_root: &Path,
    coin: &str,
    window_start_ns: i64,
) -> PathBuf {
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

#[cfg(test)]
mod tests {
    use super::*;

    fn hyper_level(price: f64, size: f64, num_orders: i64) -> HyperliquidLevel {
        HyperliquidLevel {
            price,
            size,
            num_orders,
        }
    }

    fn hyper_event(payload: HyperliquidPayload) -> HyperliquidMarketEvent {
        HyperliquidMarketEvent {
            event_type: match &payload {
                HyperliquidPayload::L2Book { .. } => "L2Book",
                HyperliquidPayload::Bbo { .. } => "Bbo",
                HyperliquidPayload::Trade { .. } => "Trade",
            }
            .to_owned(),
            sequence_number: 1,
            timestamp_ns: 2,
            received_timestamp_ns: 3,
            payload,
        }
    }

    #[test]
    fn hyperliquid_replay_updates_aggregate_book_and_event_type_match() {
        let mut book = HyperliquidBookState::default();
        let l2 = hyper_event(HyperliquidPayload::L2Book {
            bids: vec![hyper_level(100.0, 5.0, 2)],
            asks: vec![hyper_level(101.0, 6.0, 3), hyper_level(102.0, 7.0, 4)],
        });

        let before_bbo = book.bbo();
        book.apply_event(&l2);
        let l2_match = EventTypeMatch::from_hyperliquid_event(&l2, &before_bbo, &book.bbo());

        assert!(l2_match.bbo_quantity);
        assert!(l2_match.bbo_price);
        assert_eq!(book.displayed_levels(Side::Sell)[0].price, 102.0);
        assert_eq!(book.displayed_levels(Side::Sell)[1].price, 101.0);

        let bbo = hyper_event(HyperliquidPayload::Bbo {
            bid: Some(hyper_level(100.0, 8.0, 4)),
            ask: Some(hyper_level(101.0, 6.0, 3)),
        });
        let before_bbo = book.bbo();
        book.apply_event(&bbo);
        let bbo_match = EventTypeMatch::from_hyperliquid_event(&bbo, &before_bbo, &book.bbo());

        assert!(bbo_match.bbo_quantity);
        assert!(!bbo_match.bbo_price);
        assert_eq!(book.bbo().bid, Some((100.0, 8.0)));

        let trade = hyper_event(HyperliquidPayload::Trade {
            side: Side::Buy,
            price: 101.0,
            size: 1.0,
            hash: "0xabc".to_owned(),
            trade_id: "1".to_owned(),
            users: vec![],
        });
        let before_bbo = book.bbo();
        book.apply_event(&trade);
        let trade_match = EventTypeMatch::from_hyperliquid_event(&trade, &before_bbo, &book.bbo());

        assert!(trade_match.trade);
        assert!(!trade_match.bbo_quantity);
        assert!(!trade_match.bbo_price);
    }
}
