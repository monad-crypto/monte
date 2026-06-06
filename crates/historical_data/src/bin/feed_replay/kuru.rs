use algo_mm_core::{InstrumentId, Side, Timestamp};
use algo_mm_feed::{BlockchainAttrs, BookOrder, BookUpdate, Feed, FeedBookLevel};
use algo_mm_historical_data::avro_files::discover_avro_files;
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Reader, types::Value as AvroValue};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    fs::File,
    path::{Path, PathBuf},
};

use super::{
    Args, BOOK_DEPTH, EventTypeMatch, LEVEL_INDEX_WIDTH, THREE_HOURS_NS, array_field, better_price,
    decimal_string_field, decimal_to_f64, enum_string_field, env_var_any, fixed_hex_field,
    format_timestamp, format_total, level_index, long_field, print_feed_book, print_field,
    record_fields, side_field, side_label, timestamp_u64, union_record_field,
};

pub(super) struct KuruBookReplay {
    args: Args,
    market: KuruMarketConfig,
    start_ns: i64,
    stop_ns: i64,
}

impl KuruBookReplay {
    pub(super) fn new(args: Args) -> Result<Self> {
        let (start_ns, stop_ns) = args.start_stop_ns()?;
        let config = KuruMarketDataConfigFile::load(args.market_data_config.clone())?;
        let market = config.market_for_instrument(&args.instrument)?;
        Ok(Self {
            args,
            market,
            start_ns,
            stop_ns,
        })
    }

    pub(super) fn run(&self) -> Result<()> {
        let seed_start_ns = self.start_ns.saturating_sub(THREE_HOURS_NS);
        let seed_snapshot = self.latest_snapshot(seed_start_ns, self.start_ns)?;
        let incremental_start_ns = seed_snapshot
            .as_ref()
            .map(|snapshot| snapshot.timestamp_ns)
            .unwrap_or(seed_start_ns);

        let mut book = KuruBookState::default();
        let mut feed_book = self
            .args
            .print_feed_book
            .then(|| Feed::new(self.args.instrument.clone()));
        if let Some(snapshot) = seed_snapshot {
            if let Some(feed) = feed_book.as_mut() {
                *feed = feed_from_kuru_orders(&self.args.instrument, &snapshot.orders);
            }
            book.seed(snapshot.orders);
            println!(
                "seed_snapshot timestamp_ns={} timestamp_utc={} orders={}",
                snapshot.timestamp_ns,
                format_timestamp(snapshot.timestamp_ns),
                book.orders.len()
            );
        } else {
            println!("seed_snapshot none");
        }
        println!(
            "replay instrument={} market={} start={} stop={}",
            self.args.instrument,
            self.market.address,
            format_timestamp(self.start_ns),
            format_timestamp(self.stop_ns)
        );

        let mut event_index = 0usize;
        self.read_incrementals(incremental_start_ns, self.stop_ns, |event| {
            let before_bbo = book.bbo();
            let feed_update = if feed_book.is_some() {
                kuru_feed_book_update(event, &book)?
            } else {
                None
            };
            let warning = book.apply_event(event);
            if let (Some(feed), Some(update)) = (feed_book.as_mut(), feed_update) {
                feed.apply_book_update(&update);
            }
            let event_type_match = EventTypeMatch::from_event(event, &before_bbo, &book.bbo());
            let should_print =
                event.timestamp_ns >= self.start_ns && event.timestamp_ns < self.stop_ns;
            if should_print && self.args.event_filter.matches(event_type_match) {
                event_index += 1;
                print_kuru_event(
                    event_index,
                    event,
                    warning.as_deref(),
                    &book,
                    feed_book.as_ref(),
                );
            }
            Ok(())
        })?;
        Ok(())
    }

    fn latest_snapshot(&self, start_ns: i64, target_ns: i64) -> Result<Option<KuruSnapshotEvent>> {
        let mut latest = None;
        let partition_root = market_data_partition_root(
            &self.args.market_data_root,
            "snapshot",
            &self.market.address,
        );
        for path in discover_avro_files(&partition_root, start_ns, target_ns.saturating_add(1))? {
            read_latest_snapshot_file(&path, start_ns, target_ns, &mut latest)?;
        }
        Ok(latest)
    }

    fn read_incrementals<F>(&self, start_ns: i64, end_ns: i64, mut on_event: F) -> Result<()>
    where
        F: FnMut(&KuruIncrementalEvent) -> Result<()>,
    {
        let partition_root = market_data_partition_root(
            &self.args.market_data_root,
            "incremental",
            &self.market.address,
        );
        for path in discover_avro_files(&partition_root, start_ns, end_ns)? {
            read_incremental_file(&path, start_ns, end_ns, &mut on_event)?;
        }
        Ok(())
    }
}

#[derive(Default, Deserialize)]
struct KuruMarketDataConfigFile {
    #[serde(default)]
    markets: Vec<KuruMarketDataConfigMarket>,
}

impl KuruMarketDataConfigFile {
    fn load(path: Option<PathBuf>) -> Result<Self> {
        let path = path
            .or_else(|| env_var_any(&["MARKET_DATA_CONFIG", "KURU_MARKET_DATA_CONFIG"]).map(PathBuf::from))
            .context(
                "MARKET_DATA_CONFIG or --market-data-config is required to map instruments to Kuru market files",
            )?;
        let raw = std::fs::read_to_string(&path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        serde_json::from_str(&raw)
            .with_context(|| format!("failed to parse config {}", path.display()))
    }

    fn market_for_instrument(&self, instrument: &str) -> Result<KuruMarketConfig> {
        for market in &self.markets {
            if market.instrument() == instrument {
                return Ok(KuruMarketConfig {
                    address: normalize_address(&market.address)?,
                });
            }
        }
        Err(anyhow!(
            "no Kuru market configured for instrument {instrument}"
        ))
    }
}

#[derive(Deserialize)]
struct KuruMarketDataConfigMarket {
    symbol: String,
    address: String,
}

struct KuruMarketConfig {
    address: String,
}

impl KuruMarketDataConfigMarket {
    fn instrument(&self) -> String {
        format!("KURU.{}", self.symbol.replace('/', "").to_ascii_uppercase())
    }
}

#[derive(Clone, Debug)]
struct KuruSnapshotEvent {
    timestamp_ns: i64,
    orders: Vec<KuruRestingOrder>,
}

#[derive(Clone, Debug)]
struct KuruIncrementalEvent {
    event_type: String,
    block_number: i64,
    transaction_index: i64,
    log_index: i64,
    timestamp_ns: i64,
    transaction_hash: String,
    action: KuruAction,
}

#[derive(Clone, Debug)]
enum KuruAction {
    OrderCreated {
        order_id: i64,
        owner: String,
        side: Side,
        price_raw: String,
        price: f64,
        size_raw: String,
        size: f64,
    },
    OrderCanceled {
        order_id: i64,
        owner: String,
        side: Side,
        price_raw: String,
        price: f64,
        size_raw: String,
        size: f64,
    },
    Trade {
        order_id: i64,
        side: Side,
        maker: String,
        taker: String,
        price_raw: String,
        price: f64,
        filled_size_raw: String,
        filled_size: f64,
        remaining_size_raw: String,
        remaining_size: f64,
        notional: f64,
    },
}

impl EventTypeMatch {
    fn from_event(event: &KuruIncrementalEvent, before_bbo: &KuruBbo, after_bbo: &KuruBbo) -> Self {
        Self {
            trade: matches!(&event.action, KuruAction::Trade { .. }),
            bbo_quantity: before_bbo != after_bbo,
            bbo_price: !before_bbo.same_prices(after_bbo),
        }
    }
}

#[derive(Clone, Debug)]
struct KuruRestingOrder {
    order_id: i64,
    side: Side,
    price: f64,
    size: f64,
}

#[derive(Clone, Debug, PartialEq)]
struct KuruBbo {
    bid: Option<(f64, f64)>,
    ask: Option<(f64, f64)>,
}

impl KuruBbo {
    fn same_prices(&self, other: &Self) -> bool {
        self.bid.map(|(price, _)| price) == other.bid.map(|(price, _)| price)
            && self.ask.map(|(price, _)| price) == other.ask.map(|(price, _)| price)
    }
}

#[derive(Default)]
struct KuruBookState {
    orders: BTreeMap<i64, KuruRestingOrder>,
}

impl KuruBookState {
    fn seed(&mut self, orders: Vec<KuruRestingOrder>) {
        self.orders = orders
            .into_iter()
            .map(|order| (order.order_id, order))
            .collect();
    }

    fn bbo(&self) -> KuruBbo {
        KuruBbo {
            bid: self.best_level(Side::Buy),
            ask: self.best_level(Side::Sell),
        }
    }

    fn best_level(&self, side: Side) -> Option<(f64, f64)> {
        let mut best_price = None;
        let mut total = 0.0;
        for order in self.orders.values().filter(|order| order.side == side) {
            match best_price {
                None => {
                    best_price = Some(order.price);
                    total = order.size;
                }
                Some(price) if better_price(side, order.price, price) => {
                    best_price = Some(order.price);
                    total = order.size;
                }
                Some(price) if order.price == price => total += order.size,
                Some(_) => {}
            }
        }
        best_price.map(|price| (price, total))
    }

    fn quantity_at(&self, side: Side, price: f64) -> f64 {
        self.orders
            .values()
            .filter(|order| order.side == side && order.price == price)
            .map(|order| order.size)
            .sum()
    }

    fn apply_event(&mut self, event: &KuruIncrementalEvent) -> Option<String> {
        match &event.action {
            KuruAction::OrderCreated {
                order_id,
                side,
                price,
                size,
                ..
            } => {
                self.orders.insert(
                    *order_id,
                    KuruRestingOrder {
                        order_id: *order_id,
                        side: *side,
                        price: *price,
                        size: *size,
                    },
                );
                None
            }
            KuruAction::OrderCanceled { order_id, .. } => self
                .orders
                .remove(order_id)
                .is_none()
                .then(|| format!("cancel referenced unknown order_id={order_id}")),
            KuruAction::Trade {
                order_id,
                side,
                price,
                remaining_size,
                ..
            } => {
                if *remaining_size > 0.0 {
                    self.orders.insert(
                        *order_id,
                        KuruRestingOrder {
                            order_id: *order_id,
                            side: *side,
                            price: *price,
                            size: *remaining_size,
                        },
                    );
                    None
                } else {
                    self.orders
                        .remove(order_id)
                        .is_none()
                        .then(|| format!("trade removed unknown order_id={order_id}"))
                }
            }
        }
    }

    fn levels(&self, side: Side) -> Vec<BookLevelView<'_>> {
        let mut levels: Vec<BookLevelView<'_>> = Vec::new();
        for order in self.orders.values().filter(|order| order.side == side) {
            if let Some(level) = levels.iter_mut().find(|level| level.price == order.price) {
                level.orders.push(order);
            } else {
                levels.push(BookLevelView {
                    price: order.price,
                    orders: vec![order],
                });
            }
        }
        match side {
            Side::Buy => levels.sort_by(|left, right| {
                right
                    .price
                    .partial_cmp(&left.price)
                    .unwrap_or(std::cmp::Ordering::Equal)
            }),
            Side::Sell => levels.sort_by(|left, right| {
                left.price
                    .partial_cmp(&right.price)
                    .unwrap_or(std::cmp::Ordering::Equal)
            }),
        }
        for level in &mut levels {
            level.orders.sort_by_key(|order| order.order_id);
        }
        levels
    }
}

struct BookLevelView<'a> {
    price: f64,
    orders: Vec<&'a KuruRestingOrder>,
}

fn feed_from_kuru_orders(instrument: &str, orders: &[KuruRestingOrder]) -> Feed {
    let mut bids: Vec<FeedBookLevel> = Vec::new();
    let mut asks: Vec<FeedBookLevel> = Vec::new();
    for order in orders {
        let levels = match order.side {
            Side::Buy => &mut bids,
            Side::Sell => &mut asks,
        };
        if let Some(level) = levels.iter_mut().find(|level| level.price == order.price) {
            level
                .orders
                .push(BookOrder::new(order.order_id.to_string(), order.size));
        } else {
            levels.push(FeedBookLevel::new(
                order.price,
                vec![BookOrder::new(order.order_id.to_string(), order.size)],
            ));
        }
    }
    Feed::from_levels(InstrumentId::from(instrument), bids, asks)
}

fn kuru_feed_book_update(
    event: &KuruIncrementalEvent,
    book: &KuruBookState,
) -> Result<Option<BookUpdate>> {
    let timestamp = timestamp_u64(event.timestamp_ns)?;
    let attrs = blockchain_attrs_from_event(event)?;
    match &event.action {
        KuruAction::OrderCreated {
            order_id,
            side,
            price,
            size,
            ..
        } => Ok(Some(kuru_book_update_with_attrs(
            timestamp,
            *side,
            *price,
            book.quantity_at(*side, *price),
            quantity_after_order_update(book, *order_id, *side, *price, *size),
            Some(*order_id),
            Some(*size),
            previous_order_location(book.orders.get(order_id), *side, *price),
            attrs,
        ))),
        KuruAction::OrderCanceled { order_id, .. } => {
            let Some(order) = book.orders.get(order_id) else {
                return Ok(None);
            };
            let qty_before = book.quantity_at(order.side, order.price);
            Ok(Some(kuru_book_update_with_attrs(
                timestamp,
                order.side,
                order.price,
                qty_before,
                (qty_before - order.size).max(0.0),
                Some(*order_id),
                Some(0.0),
                None,
                attrs,
            )))
        }
        KuruAction::Trade {
            order_id,
            side,
            price,
            remaining_size,
            ..
        } => Ok(Some(kuru_book_update_with_attrs(
            timestamp,
            *side,
            *price,
            book.quantity_at(*side, *price),
            quantity_after_order_update(book, *order_id, *side, *price, *remaining_size),
            Some(*order_id),
            Some(*remaining_size),
            previous_order_location(book.orders.get(order_id), *side, *price),
            attrs,
        ))),
    }
}

fn quantity_after_order_update(
    book: &KuruBookState,
    order_id: i64,
    side: Side,
    price: f64,
    order_qty_after: f64,
) -> f64 {
    let previous = book.orders.get(&order_id);
    let mut total = book.quantity_at(side, price);
    if let Some(previous) = previous {
        if previous.side == side && previous.price == price {
            total -= previous.size;
        }
    }
    (total + order_qty_after.max(0.0)).max(0.0)
}

fn previous_order_location(
    previous: Option<&KuruRestingOrder>,
    next_side: Side,
    next_price: f64,
) -> Option<(Side, f64)> {
    previous.and_then(|order| {
        (order.side != next_side || order.price != next_price).then_some((order.side, order.price))
    })
}

fn kuru_book_update_with_attrs(
    timestamp: Timestamp,
    side: Side,
    price: f64,
    qty_before: f64,
    qty_after: f64,
    order_id: Option<i64>,
    order_qty_after: Option<f64>,
    previous_order_location: Option<(Side, f64)>,
    attrs: BlockchainAttrs,
) -> BookUpdate {
    let mut update = BookUpdate::new(timestamp, side, price, qty_before, qty_after);
    if let (Some(order_id), Some(order_qty_after)) = (order_id, order_qty_after) {
        update = update.with_order_quantity(order_id.to_string(), order_qty_after);
    }
    if let Some((previous_side, previous_price)) = previous_order_location {
        update = update.with_previous_order_location(previous_side, previous_price);
    }
    update.with_blockchain_attrs(attrs)
}

fn blockchain_attrs_from_event(event: &KuruIncrementalEvent) -> Result<BlockchainAttrs> {
    Ok(BlockchainAttrs::new(
        u64::try_from(event.block_number).context("blockNumber must be non-negative")?,
        u64::try_from(event.transaction_index).context("transactionIndex must be non-negative")?,
        u64::try_from(event.log_index).context("logIndex must be non-negative")?,
    ))
}

fn print_kuru_event(
    event_index: usize,
    event: &KuruIncrementalEvent,
    warning: Option<&str>,
    book: &KuruBookState,
    feed: Option<&Feed>,
) {
    println!();
    println!("event:");
    print_field("index", event_index);
    print_field("event_type", &event.event_type);
    print_field("timestamp_ns", event.timestamp_ns);
    print_field("timestamp_utc", format_timestamp(event.timestamp_ns));
    print_field("block_number", event.block_number);
    print_field("transaction_index", event.transaction_index);
    print_field("log_index", event.log_index);
    print_field("transaction_hash", &event.transaction_hash);
    println!("payload:");
    match &event.action {
        KuruAction::OrderCreated {
            order_id,
            owner,
            side,
            price_raw,
            price,
            size_raw,
            size,
        } => {
            print_field("payload_type", "OrderCreated");
            print_field("order_id", order_id);
            print_field("owner", owner);
            print_field("side", side_label(*side));
            print_field("price_raw", price_raw);
            print_field("price", format!("{price:.6}"));
            print_field("size_raw", size_raw);
            print_field("size", format!("{size:.6}"));
        }
        KuruAction::OrderCanceled {
            order_id,
            owner,
            side,
            price_raw,
            price,
            size_raw,
            size,
        } => {
            print_field("payload_type", "OrderCanceled");
            print_field("order_id", order_id);
            print_field("owner", owner);
            print_field("side", side_label(*side));
            print_field("price_raw", price_raw);
            print_field("price", format!("{price:.6}"));
            print_field("size_raw", size_raw);
            print_field("size", format!("{size:.6}"));
        }
        KuruAction::Trade {
            order_id,
            side,
            maker,
            taker,
            price_raw,
            price,
            filled_size_raw,
            filled_size,
            remaining_size_raw,
            remaining_size,
            notional,
        } => {
            print_field("payload_type", "Trade");
            print_field("order_id", order_id);
            print_field("side", side_label(*side));
            print_field("maker", maker);
            print_field("taker", taker);
            print_field("price_raw", price_raw);
            print_field("price", format!("{price:.6}"));
            print_field("filled_size_raw", filled_size_raw);
            print_field("filled_size", format!("{filled_size:.6}"));
            print_field("remaining_size_raw", remaining_size_raw);
            print_field("remaining_size", format!("{remaining_size:.6}"));
            print_field("notional", format!("{notional:.6}"));
        }
    }
    if let Some(warning) = warning {
        println!("warning {warning}");
    }
    print_book(book);
    if let Some(feed) = feed {
        print_feed_book(feed);
    }
}

fn print_book(book: &KuruBookState) {
    println!("book top_{}:", BOOK_DEPTH);
    print_side("asks", book.levels(Side::Sell), false);
    print_side("bids", book.levels(Side::Buy), true);
}

fn print_side(label: &str, levels: Vec<BookLevelView<'_>>, innermost_first: bool) {
    println!("  {label}:");
    let mut displayed_levels = levels.iter().take(BOOK_DEPTH).collect::<Vec<_>>();
    if !innermost_first {
        displayed_levels.reverse();
    }
    for (display_idx, level) in displayed_levels.iter().enumerate() {
        let level_idx = level_index(display_idx, displayed_levels.len(), innermost_first);
        let total: f64 = level.orders.iter().map(|order| order.size).sum();
        let orders = level
            .orders
            .iter()
            .map(|order| format!("{}:{:.6}", order.order_id, order.size))
            .collect::<Vec<_>>()
            .join(", ");
        println!(
            "    {:>index_width$} price={:.6} total={} orders=[{}]",
            level_idx,
            level.price,
            format_total(total),
            orders,
            index_width = LEVEL_INDEX_WIDTH
        );
    }
}

fn read_latest_snapshot_file(
    path: &Path,
    start_ns: i64,
    target_ns: i64,
    latest: &mut Option<KuruSnapshotEvent>,
) -> Result<()> {
    let file = File::open(path).with_context(|| format!("failed to open {}", path.display()))?;
    let reader = Reader::new(file).with_context(|| format!("failed to read {}", path.display()))?;
    for value in reader {
        let value = value.with_context(|| format!("failed to decode {}", path.display()))?;
        let fields = record_fields(&value)?;
        let timestamp_ns = long_field(fields, "snapshotTimestampNs")?;
        if timestamp_ns < start_ns {
            continue;
        }
        if timestamp_ns > target_ns {
            break;
        }
        let mut orders = Vec::new();
        orders.extend(snapshot_orders(array_field(fields, "bids")?, Side::Buy)?);
        orders.extend(snapshot_orders(array_field(fields, "asks")?, Side::Sell)?);
        *latest = Some(KuruSnapshotEvent {
            timestamp_ns,
            orders,
        });
    }
    Ok(())
}

fn snapshot_orders(values: &[AvroValue], side: Side) -> Result<Vec<KuruRestingOrder>> {
    let mut orders = Vec::new();
    for value in values {
        let fields = record_fields(value)?;
        orders.push(KuruRestingOrder {
            order_id: long_field(fields, "orderId")?,
            side,
            price: decimal_to_f64(fields, "price", 6)?,
            size: decimal_to_f64(fields, "size", 6)?,
        });
    }
    Ok(orders)
}

fn read_incremental_file<F>(path: &Path, start_ns: i64, end_ns: i64, on_event: &mut F) -> Result<()>
where
    F: FnMut(&KuruIncrementalEvent) -> Result<()>,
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
        let event = incremental_event(fields)?;
        on_event(&event)?;
    }
    Ok(())
}

fn incremental_event(fields: &[(String, AvroValue)]) -> Result<KuruIncrementalEvent> {
    Ok(KuruIncrementalEvent {
        event_type: enum_string_field(fields, "eventType")?.to_owned(),
        block_number: long_field(fields, "blockNumber")?,
        transaction_index: long_field(fields, "transactionIndex")?,
        log_index: long_field(fields, "logIndex")?,
        timestamp_ns: long_field(fields, "timestampNs")?,
        transaction_hash: fixed_hex_field(fields, "transactionHash")?,
        action: incremental_action(fields)?,
    })
}

fn incremental_action(fields: &[(String, AvroValue)]) -> Result<KuruAction> {
    let (payload_index, payload_fields) = union_record_field(fields, "payload")?;
    match payload_index {
        0 => Ok(KuruAction::OrderCreated {
            order_id: long_field(payload_fields, "orderId")?,
            owner: fixed_hex_field(payload_fields, "owner")?,
            side: side_field(payload_fields, "side")?,
            price_raw: long_field(payload_fields, "priceRaw")?.to_string(),
            price: decimal_to_f64(payload_fields, "price", 6)?,
            size_raw: decimal_string_field(payload_fields, "sizeRaw")?,
            size: decimal_to_f64(payload_fields, "size", 6)?,
        }),
        1 => Ok(KuruAction::OrderCanceled {
            order_id: long_field(payload_fields, "orderId")?,
            owner: fixed_hex_field(payload_fields, "owner")?,
            side: side_field(payload_fields, "side")?,
            price_raw: long_field(payload_fields, "priceRaw")?.to_string(),
            price: decimal_to_f64(payload_fields, "price", 6)?,
            size_raw: decimal_string_field(payload_fields, "sizeRaw")?,
            size: decimal_to_f64(payload_fields, "size", 6)?,
        }),
        2 => Ok(KuruAction::Trade {
            order_id: long_field(payload_fields, "orderId")?,
            side: side_field(payload_fields, "side")?,
            maker: fixed_hex_field(payload_fields, "maker")?,
            taker: fixed_hex_field(payload_fields, "taker")?,
            price_raw: decimal_string_field(payload_fields, "priceRaw")?,
            price: decimal_to_f64(payload_fields, "price", 6)?,
            filled_size_raw: decimal_string_field(payload_fields, "filledSizeRaw")?,
            filled_size: decimal_to_f64(payload_fields, "filledSize", 6)?,
            remaining_size_raw: decimal_string_field(payload_fields, "remainingSizeRaw")?,
            remaining_size: decimal_to_f64(payload_fields, "remainingSize", 6)?,
            notional: decimal_to_f64(payload_fields, "notional", 6)?,
        }),
        other => bail!("unsupported Kuru incremental payload union index {other}"),
    }
}

fn market_data_partition_root(
    market_data_root: &Path,
    dataset: &str,
    market_address: &str,
) -> PathBuf {
    market_data_root
        .join("kuru")
        .join(dataset)
        .join(market_address)
}

fn normalize_address(value: &str) -> Result<String> {
    let raw = value.trim_start_matches("0x");
    let bytes = hex::decode(raw).with_context(|| format!("invalid hex address {value}"))?;
    if bytes.len() != 20 {
        bail!("expected 20 byte address, got {} for {value}", bytes.len());
    }
    Ok(format!("0x{}", hex::encode(bytes)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(action: KuruAction) -> KuruIncrementalEvent {
        KuruIncrementalEvent {
            event_type: "event".to_owned(),
            block_number: 1,
            transaction_index: 2,
            log_index: 3,
            timestamp_ns: 4,
            transaction_hash: "0x00".to_owned(),
            action,
        }
    }

    fn create_order(order_id: i64, side: Side, price: f64, size: f64) -> KuruAction {
        KuruAction::OrderCreated {
            order_id,
            owner: "0x00".to_owned(),
            side,
            price_raw: "0".to_owned(),
            price,
            size_raw: "0".to_owned(),
            size,
        }
    }

    #[test]
    fn event_type_match_distinguishes_bbo_quantity_from_bbo_price() {
        let mut book = KuruBookState::default();
        book.apply_event(&event(create_order(1, Side::Buy, 100.0, 5.0)));
        book.apply_event(&event(create_order(2, Side::Sell, 101.0, 4.0)));

        let quantity_event = event(create_order(3, Side::Buy, 100.0, 2.0));
        let before_bbo = book.bbo();
        book.apply_event(&quantity_event);
        let quantity_match = EventTypeMatch::from_event(&quantity_event, &before_bbo, &book.bbo());

        assert!(quantity_match.bbo_quantity);
        assert!(!quantity_match.bbo_price);
        assert!(!quantity_match.trade);

        let price_event = event(create_order(4, Side::Sell, 99.0, 1.0));
        let before_bbo = book.bbo();
        book.apply_event(&price_event);
        let price_match = EventTypeMatch::from_event(&price_event, &before_bbo, &book.bbo());

        assert!(price_match.bbo_quantity);
        assert!(price_match.bbo_price);
        assert!(!price_match.trade);
    }
}
