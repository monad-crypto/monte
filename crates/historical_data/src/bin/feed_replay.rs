#[path = "feed_replay/coinbase.rs"]
mod coinbase;
#[path = "feed_replay/hyperliquid.rs"]
mod hyperliquid;
#[path = "feed_replay/kuru.rs"]
mod kuru;

use coinbase::CoinbaseFeedReplay;
use hyperliquid::HyperliquidFeedReplay;
use kuru::KuruBookReplay;

use algo_mm_core::{Side, Timestamp};
use algo_mm_feed::{Feed, FeedBookLevel};
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::types::Value as AvroValue;
use chrono::{DateTime, NaiveDate, NaiveTime, SecondsFormat, TimeZone, Utc};
use num_bigint::BigInt;
use num_traits::ToPrimitive;
use std::{env, path::PathBuf};

const THREE_HOURS_NS: i64 = 3 * 60 * 60 * 1_000_000_000;
const BOOK_DEPTH: usize = 10;
const LEVEL_INDEX_WIDTH: usize = 2;
const TOTAL_WIDTH: usize = 15;
const FIELD_NAME_WIDTH: usize = 24;

fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    let args = Args::parse(env::args().skip(1))?;
    match instrument_exchange(&args.instrument)? {
        "KURU" => KuruBookReplay::new(args)?.run(),
        "HYPERLIQUID" => HyperliquidFeedReplay::new(args)?.run(),
        "COINBASE" => CoinbaseFeedReplay::new(args)?.run(),
        other => bail!("feed_replay does not support exchange {other}"),
    }
}

#[derive(Debug)]
struct Args {
    instrument: String,
    date: NaiveDate,
    start_time: NaiveTime,
    stop_time: NaiveTime,
    event_filter: EventTypeFilter,
    print_feed_book: bool,
    market_data_root: PathBuf,
    market_data_config: Option<PathBuf>,
}

impl Args {
    fn parse<I>(mut args: I) -> Result<Self>
    where
        I: Iterator<Item = String>,
    {
        let mut instrument = None;
        let mut date = None;
        let mut start_time = None;
        let mut stop_time = None;
        let mut event_filter = EventTypeFilter::empty();
        let mut saw_event_type = false;
        let mut print_feed_book = false;
        let mut market_data_root = None;
        let mut market_data_config = None;

        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--instrument" => instrument = Some(required_arg(&mut args, "--instrument")?),
                "--date" => {
                    let value = required_arg(&mut args, "--date")?;
                    date = Some(
                        NaiveDate::parse_from_str(&value, "%Y-%m-%d").with_context(|| {
                            format!("invalid --date {value}; expected YYYY-MM-DD")
                        })?,
                    );
                }
                "--start-time" => {
                    start_time = Some(parse_time(&required_arg(&mut args, "--start-time")?)?);
                }
                "--stop-time" => {
                    stop_time = Some(parse_time(&required_arg(&mut args, "--stop-time")?)?);
                }
                "--type" => {
                    saw_event_type = true;
                    let value = required_arg(&mut args, "--type")?;
                    event_filter.add_arg(&value)?;
                }
                "--feed-book" => {
                    print_feed_book = true;
                }
                "--market-data-root" => {
                    market_data_root = Some(PathBuf::from(required_arg(
                        &mut args,
                        "--market-data-root",
                    )?));
                }
                "--market-data-config" => {
                    market_data_config = Some(PathBuf::from(required_arg(
                        &mut args,
                        "--market-data-config",
                    )?));
                }
                "--help" | "-h" => {
                    print_usage();
                    std::process::exit(0);
                }
                other => bail!("unknown argument {other}"),
            }
        }

        let market_data_root = market_data_root
            .or_else(|| env_var_any(&["MARKET_DATA_ROOT", "DATA_DIR"]).map(PathBuf::from))
            .unwrap_or_else(|| PathBuf::from("data"));

        Ok(Self {
            instrument: instrument.context("--instrument is required")?,
            date: date.context("--date is required")?,
            start_time: start_time.context("--start-time is required")?,
            stop_time: stop_time.context("--stop-time is required")?,
            event_filter: if saw_event_type {
                event_filter
            } else {
                EventTypeFilter::all()
            },
            print_feed_book,
            market_data_root,
            market_data_config,
        })
    }

    fn start_stop_ns(&self) -> Result<(i64, i64)> {
        let start_ns = timestamp_ns(self.date, self.start_time)?;
        let stop_ns = timestamp_ns(self.date, self.stop_time)?;
        if start_ns >= stop_ns {
            bail!(
                "--start-time must be earlier than --stop-time on {}",
                self.date
            );
        }
        Ok((start_ns, stop_ns))
    }
}

fn print_usage() {
    eprintln!(
        "usage: feed_replay --instrument KURU.MONUSDC|HYPERLIQUID.MONUSDCP|COINBASE.MONUSD --date YYYY-MM-DD --start-time HH:MM[:SS[.frac]] --stop-time HH:MM[:SS[.frac]] [--type trade|trades|bbo|bbo_quantity|bbo_price|all]... [--feed-book] [--market-data-root PATH] [--market-data-config PATH]"
    );
    eprintln!();
    eprintln!("book output:");
    eprintln!("  Kuru books print order-granularity quantities at each price level.");
    eprintln!("  Hyperliquid books print aggregate L2 size and num_orders at each price level.");
    eprintln!("  Coinbase books print aggregate L2 size at each price level.");
    eprintln!(
        "  --feed-book also prints the book held by an algo-mm Feed after applying the same update."
    );
    eprintln!();
    eprintln!("event type filters:");
    eprintln!("  --type can be repeated, and each value may be comma-separated.");
    eprintln!("  If no --type is provided, feed_replay prints all events.");
    eprintln!("  If multiple filters are provided, an update is printed if it matches any filter.");
    eprintln!("  trade, trades     print trade events.");
    eprintln!(
        "  bbo, bbo_quantity print updates where best bid/ask price or aggregate quantity changes."
    );
    eprintln!("  bbo_price         print updates where best bid/ask price changes.");
    eprintln!("  all               print every update in the requested time range.");
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct EventTypeFilter {
    all: bool,
    trade: bool,
    bbo_quantity: bool,
    bbo_price: bool,
}

impl EventTypeFilter {
    // Multiple --type values are combined with OR semantics. The all flag is
    // intentionally dominant so "--type all --type trade" still prints all events.
    fn empty() -> Self {
        Self {
            all: false,
            trade: false,
            bbo_quantity: false,
            bbo_price: false,
        }
    }

    fn all() -> Self {
        Self {
            all: true,
            trade: false,
            bbo_quantity: false,
            bbo_price: false,
        }
    }

    fn add_arg(&mut self, value: &str) -> Result<()> {
        for raw_flag in value.split(',') {
            let flag = raw_flag.trim();
            if flag.is_empty() {
                bail!("--type contains an empty flag");
            }
            match flag {
                "trade" | "trades" => self.trade = true,
                "bbo" | "bbo_quantity" => self.bbo_quantity = true,
                "bbo_price" => self.bbo_price = true,
                "all" => self.all = true,
                other => bail!(
                    "unknown --type {other}; expected trade/trades, bbo/bbo_quantity, bbo_price, or all"
                ),
            }
        }
        Ok(())
    }

    fn matches(&self, event_type: EventTypeMatch) -> bool {
        self.all
            || (self.trade && event_type.trade)
            || (self.bbo_quantity && event_type.bbo_quantity)
            || (self.bbo_price && event_type.bbo_price)
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct EventTypeMatch {
    trade: bool,
    bbo_quantity: bool,
    bbo_price: bool,
}

fn required_arg<I>(args: &mut I, flag: &str) -> Result<String>
where
    I: Iterator<Item = String>,
{
    args.next()
        .ok_or_else(|| anyhow!("{flag} requires a value"))
}

fn instrument_exchange(instrument: &str) -> Result<&str> {
    instrument
        .split_once('.')
        .map(|(exchange, _)| exchange)
        .ok_or_else(|| anyhow!("instrument must have exchange prefix: {instrument}"))
}

fn parse_time(value: &str) -> Result<NaiveTime> {
    let normalized = value.trim_end_matches('Z');
    NaiveTime::parse_from_str(normalized, "%H:%M:%S%.f")
        .or_else(|_| NaiveTime::parse_from_str(normalized, "%H:%M"))
        .with_context(|| format!("invalid time {value}; expected HH:MM or HH:MM:SS[.frac] UTC"))
}

fn timestamp_ns(date: NaiveDate, time: NaiveTime) -> Result<i64> {
    let dt = Utc.from_utc_datetime(&date.and_time(time));
    dt.timestamp_nanos_opt()
        .ok_or_else(|| anyhow!("timestamp out of range for {date} {time} UTC"))
}

fn replace_feed(feed: &mut Feed, bids: Vec<FeedBookLevel>, asks: Vec<FeedBookLevel>) {
    let instrument = feed.instrument().clone();
    *feed = Feed::from_levels(instrument, bids, asks);
}

fn replace_feed_side(feed: &mut Feed, side: Side, levels: Vec<FeedBookLevel>) {
    let mut bids = feed_levels(feed, Side::Buy);
    let mut asks = feed_levels(feed, Side::Sell);
    match side {
        Side::Buy => bids = levels,
        Side::Sell => asks = levels,
    }
    replace_feed(feed, bids, asks);
}

fn feed_levels(feed: &Feed, side: Side) -> Vec<FeedBookLevel> {
    match side {
        Side::Buy => feed.buy_book().levels().to_vec(),
        Side::Sell => feed.sell_book().levels().to_vec(),
    }
}

fn feed_quantity_at(feed: &Feed, side: Side, price: f64) -> f64 {
    match side {
        Side::Buy => feed.buy_book().quantity_at(price),
        Side::Sell => feed.sell_book().quantity_at(price),
    }
}

fn set_aggregate_feed_level(levels: &mut Vec<FeedBookLevel>, price: f64, quantity: f64) {
    if quantity <= 0.0 {
        levels.retain(|level| level.price != price);
    } else if let Some(level) = levels.iter_mut().find(|level| level.price == price) {
        *level = FeedBookLevel::aggregate(price, quantity);
    } else {
        levels.push(FeedBookLevel::aggregate(price, quantity));
    }
}

fn print_field(name: &str, value: impl std::fmt::Display) {
    let label = format!("{name}:");
    println!("  {:<width$} {}", label, value, width = FIELD_NAME_WIDTH);
}

fn print_feed_book(feed: &Feed) {
    println!("feed_book top_{}:", BOOK_DEPTH);
    let asks = feed
        .sell_book()
        .levels()
        .iter()
        .take(BOOK_DEPTH)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect::<Vec<_>>();
    let bids = feed
        .buy_book()
        .levels()
        .iter()
        .take(BOOK_DEPTH)
        .collect::<Vec<_>>();
    print_feed_side("asks", asks, false);
    print_feed_side("bids", bids, true);
}

fn print_feed_side(label: &str, displayed_levels: Vec<&FeedBookLevel>, innermost_first: bool) {
    println!("  {label}:");
    for (display_idx, level) in displayed_levels.iter().enumerate() {
        let level_idx = level_index(display_idx, displayed_levels.len(), innermost_first);
        let orders = level
            .orders
            .iter()
            .map(|order| match &order.order_id {
                Some(order_id) => format!("{}:{:.6}", order_id, order.quantity),
                None => format!("aggregate:{:.6}", order.quantity),
            })
            .collect::<Vec<_>>()
            .join(", ");
        println!(
            "    {:>index_width$} price={:.6} total={} orders=[{}]",
            level_idx,
            level.price,
            format_total(level.quantity()),
            orders,
            index_width = LEVEL_INDEX_WIDTH
        );
    }
}

fn format_total(value: f64) -> String {
    format!("{value:>width$.6}", width = TOTAL_WIDTH)
}

fn level_index(display_idx: usize, displayed_len: usize, innermost_first: bool) -> usize {
    if innermost_first {
        display_idx
    } else {
        displayed_len.saturating_sub(display_idx + 1)
    }
}

fn record_fields(value: &AvroValue) -> Result<&[(String, AvroValue)]> {
    match value {
        AvroValue::Record(fields) => Ok(fields),
        other => bail!("expected record, got {other:?}"),
    }
}

fn field<'a>(fields: &'a [(String, AvroValue)], name: &str) -> Result<&'a AvroValue> {
    fields
        .iter()
        .find_map(|(field_name, value)| (field_name == name).then_some(value))
        .ok_or_else(|| anyhow!("missing field {name}"))
}

fn long_field(fields: &[(String, AvroValue)], name: &str) -> Result<i64> {
    match field(fields, name)? {
        AvroValue::Long(value) => Ok(*value),
        other => bail!("field {name} expected long, got {other:?}"),
    }
}

fn double_field(fields: &[(String, AvroValue)], name: &str) -> Result<f64> {
    match field(fields, name)? {
        AvroValue::Double(value) => Ok(*value),
        other => bail!("field {name} expected double, got {other:?}"),
    }
}

fn string_field<'a>(fields: &'a [(String, AvroValue)], name: &str) -> Result<&'a str> {
    match field(fields, name)? {
        AvroValue::String(value) => Ok(value.as_str()),
        other => bail!("field {name} expected string, got {other:?}"),
    }
}

fn optional_long_union_field(fields: &[(String, AvroValue)], name: &str) -> Result<Option<i64>> {
    match field(fields, name)? {
        AvroValue::Union(0, value) if matches!(value.as_ref(), AvroValue::Null) => Ok(None),
        AvroValue::Union(1, value) => match value.as_ref() {
            AvroValue::Long(value) => Ok(Some(*value)),
            other => bail!("field {name} expected optional long, got {other:?}"),
        },
        other => bail!("field {name} expected optional long union, got {other:?}"),
    }
}

fn string_array_field(fields: &[(String, AvroValue)], name: &str) -> Result<Vec<String>> {
    match field(fields, name)? {
        AvroValue::Array(values) => values
            .iter()
            .map(|value| match value {
                AvroValue::String(value) => Ok(value.clone()),
                other => bail!("field {name} expected string array, got item {other:?}"),
            })
            .collect(),
        other => bail!("field {name} expected string array, got {other:?}"),
    }
}

fn array_field<'a>(fields: &'a [(String, AvroValue)], name: &str) -> Result<&'a [AvroValue]> {
    match field(fields, name)? {
        AvroValue::Array(values) => Ok(values),
        other => bail!("field {name} expected array, got {other:?}"),
    }
}

fn union_record_field<'a>(
    fields: &'a [(String, AvroValue)],
    name: &str,
) -> Result<(u32, &'a [(String, AvroValue)])> {
    match field(fields, name)? {
        AvroValue::Union(index, value) => Ok((*index, record_fields(value)?)),
        other => bail!("field {name} expected union record, got {other:?}"),
    }
}

fn enum_string_field<'a>(fields: &'a [(String, AvroValue)], name: &str) -> Result<&'a str> {
    match field(fields, name)? {
        AvroValue::Enum(_, value) => Ok(value.as_str()),
        other => bail!("field {name} expected enum, got {other:?}"),
    }
}

fn side_field(fields: &[(String, AvroValue)], name: &str) -> Result<Side> {
    match enum_string_field(fields, name)? {
        "Buy" => Ok(Side::Buy),
        "Sell" => Ok(Side::Sell),
        other => bail!("field {name} expected Buy/Sell enum, got {other}"),
    }
}

fn decimal_field(fields: &[(String, AvroValue)], name: &str) -> Result<BigInt> {
    match field(fields, name)? {
        AvroValue::Decimal(value) => Ok(BigInt::from(value.clone())),
        other => bail!("field {name} expected decimal, got {other:?}"),
    }
}

fn decimal_string_field(fields: &[(String, AvroValue)], name: &str) -> Result<String> {
    Ok(decimal_field(fields, name)?.to_string())
}

fn decimal_to_f64(fields: &[(String, AvroValue)], name: &str, scale: i32) -> Result<f64> {
    let value = decimal_field(fields, name)?
        .to_f64()
        .ok_or_else(|| anyhow!("decimal field {name} does not fit in f64"))?;
    Ok(value / 10_f64.powi(scale))
}

fn fixed_hex_field(fields: &[(String, AvroValue)], name: &str) -> Result<String> {
    match field(fields, name)? {
        AvroValue::Fixed(_, bytes) => Ok(format!("0x{}", hex::encode(bytes))),
        other => bail!("field {name} expected fixed bytes, got {other:?}"),
    }
}

fn format_timestamp(timestamp_ns: i64) -> String {
    DateTime::<Utc>::from_timestamp_nanos(timestamp_ns).to_rfc3339_opts(SecondsFormat::Nanos, true)
}

fn timestamp_u64(timestamp_ns: i64) -> Result<Timestamp> {
    Timestamp::try_from(timestamp_ns).context("market-data timestamp must be non-negative")
}

fn side_label(side: Side) -> &'static str {
    match side {
        Side::Buy => "Buy",
        Side::Sell => "Sell",
    }
}

fn better_price(side: Side, candidate: f64, current: f64) -> bool {
    match side {
        Side::Buy => candidate > current,
        Side::Sell => candidate < current,
    }
}

fn env_var_any(keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| env::var(key).ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_args(extra: &[&str]) -> Args {
        let mut args = vec![
            "--instrument",
            "KURU.MONUSDC",
            "--date",
            "2026-05-26",
            "--start-time",
            "00:00:00",
            "--stop-time",
            "00:01:00",
        ];
        args.extend_from_slice(extra);
        Args::parse(args.into_iter().map(str::to_owned)).unwrap()
    }

    #[test]
    fn args_default_event_type_filter_prints_all() {
        let args = parse_args(&[]);

        assert_eq!(args.event_filter, EventTypeFilter::all());
    }

    #[test]
    fn args_accept_repeated_and_comma_separated_event_type_filters() {
        let args = parse_args(&["--type", "trade,bbo", "--type", "bbo_price"]);

        assert_eq!(
            args.event_filter,
            EventTypeFilter {
                all: false,
                trade: true,
                bbo_quantity: true,
                bbo_price: true,
            }
        );
    }

    #[test]
    fn args_accept_feed_book_flag() {
        let args = parse_args(&["--feed-book"]);

        assert!(args.print_feed_book);
    }

    #[test]
    fn event_type_filter_matches_any_requested_flag() {
        let mut filter = EventTypeFilter::empty();
        filter.add_arg("trades,bbo_price").unwrap();

        assert!(filter.matches(EventTypeMatch {
            trade: true,
            ..EventTypeMatch::default()
        }));
        assert!(filter.matches(EventTypeMatch {
            bbo_price: true,
            ..EventTypeMatch::default()
        }));
        assert!(!filter.matches(EventTypeMatch {
            bbo_quantity: true,
            ..EventTypeMatch::default()
        }));
    }

    #[test]
    fn level_index_numbers_innermost_as_zero() {
        let bid_indices = (0..BOOK_DEPTH)
            .map(|idx| level_index(idx, BOOK_DEPTH, true))
            .collect::<Vec<_>>();
        let ask_indices = (0..BOOK_DEPTH)
            .map(|idx| level_index(idx, BOOK_DEPTH, false))
            .collect::<Vec<_>>();

        assert_eq!(bid_indices, vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
        assert_eq!(ask_indices, vec![9, 8, 7, 6, 5, 4, 3, 2, 1, 0]);
    }

    #[test]
    fn total_width_accommodates_large_coinbase_size() {
        let total = format_total(11_287_288.0);

        assert_eq!(total, "11287288.000000");
        assert_eq!(total.len(), TOTAL_WIDTH);
    }
}
