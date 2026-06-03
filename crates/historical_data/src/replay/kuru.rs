use algo_mm_core::{InstrumentId, Side, Timestamp};
use algo_mm_feed::{BlockchainAttrs, BookOrder, BookUpdate, FeedBookLevel, TradeUpdate};
use algo_mm_strategy::{BookSnapshot, MarketDataPacket, MarketDataUpdate};
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Reader, types::Value as AvroValue};
use chrono::{Datelike, TimeZone, Utc};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    fs::{self, File},
    path::{Path, PathBuf},
};

use super::{
    THREE_HOURS_NS, array_field, blockchain_attrs, collect_packets, decimal_to_f64, env_var_any,
    floor_to_window_start, long_field, record_fields, side_field, union_record_field,
};

pub(crate) struct KuruHistoricalSource {
    markets: Vec<KuruMarketConfig>,
}

impl KuruHistoricalSource {
    pub(crate) fn new(market_data_config: Option<PathBuf>) -> Result<Self> {
        let config = KuruMarketDataConfigFile::load(market_data_config)?;
        if config.markets.is_empty() {
            bail!("market data config must contain at least one market");
        }
        Ok(Self {
            markets: config
                .markets
                .into_iter()
                .map(|market| {
                    Ok(KuruMarketConfig {
                        symbol: market.symbol,
                        address: normalize_address(&market.address)?,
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
    ) -> Result<Vec<MarketDataPacket>> {
        let market = self.market_for_instrument(instrument)?;
        let start_ns_i64 = i64::try_from(start_ns).context("start_ts exceeds i64")?;
        let end_ns_i64 = i64::try_from(end_ns).context("end_ts exceeds i64")?;
        let seed_start_ns = start_ns_i64.saturating_sub(THREE_HOURS_NS);
        // Preserve Avro replay order: use one seed snapshot, then consume
        // incremental records in their file order without timestamp sorting.
        let seed_snapshot = self.latest_snapshot(
            market_data_root,
            &market.address,
            seed_start_ns,
            start_ns_i64,
        )?;
        let incremental_start_ns = seed_snapshot
            .as_ref()
            .map(|snapshot| snapshot.timestamp_ns)
            .unwrap_or(seed_start_ns);

        let mut book = KuruBookState::default();
        let mut packets = Vec::new();
        if let Some(raw_event) = seed_snapshot {
            let updates = book.apply_to_updates(
                raw_event.kind,
                raw_event.timestamp_ns,
                raw_event.blockchain_attrs,
                instrument.clone(),
            )?;
            if !updates.is_empty() {
                packets.push(MarketDataPacket::new(updates));
            }
        }

        let mut raw_events = Vec::new();
        self.read_incrementals(
            market_data_root,
            &market.address,
            incremental_start_ns,
            end_ns_i64,
            &mut raw_events,
        )?;
        packets.extend(collect_packets(
            raw_events,
            |event| event.timestamp_ns,
            i64::MAX,
            |event| {
                book.apply_to_updates(
                    event.kind,
                    event.timestamp_ns,
                    event.blockchain_attrs,
                    instrument.clone(),
                )
            },
        )?);
        Ok(packets)
    }

    fn latest_snapshot(
        &self,
        market_data_root: &Path,
        market_address: &str,
        start_ns: i64,
        target_ns: i64,
    ) -> Result<Option<KuruRawBookEvent>> {
        let mut window_start_ns = floor_to_window_start(start_ns);
        let target_window_start_ns = floor_to_window_start(target_ns);
        let mut latest = None;
        while window_start_ns <= target_window_start_ns {
            let path = market_data_file_path(
                market_data_root,
                "snapshot",
                market_address,
                window_start_ns,
            );
            if path.exists() {
                read_latest_snapshot_file(&path, start_ns, target_ns, &mut latest)?;
            }
            window_start_ns += THREE_HOURS_NS;
        }
        Ok(latest)
    }

    fn read_incrementals(
        &self,
        market_data_root: &Path,
        market_address: &str,
        start_ns: i64,
        end_ns: i64,
        events: &mut Vec<KuruRawBookEvent>,
    ) -> Result<()> {
        let mut window_start_ns = floor_to_window_start(start_ns);
        while window_start_ns < end_ns {
            let path = market_data_file_path(
                market_data_root,
                "incremental",
                market_address,
                window_start_ns,
            );
            if path.exists() {
                read_incremental_file(&path, start_ns, end_ns, events)?;
            }
            window_start_ns += THREE_HOURS_NS;
        }
        Ok(())
    }

    fn market_for_instrument(&self, instrument: &InstrumentId) -> Result<&KuruMarketConfig> {
        self.markets
            .iter()
            .find(|market| market.instrument() == instrument.as_str())
            .ok_or_else(|| anyhow!("no Kuru market configured for instrument {instrument}"))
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
            .or_else(|| {
                env_var_any(&["MARKET_DATA_CONFIG", "KURU_MARKET_DATA_CONFIG"]).map(PathBuf::from)
            })
            .context(
                "MARKET_DATA_CONFIG is required to map instruments to historical market files",
            )?;
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        serde_json::from_str(&raw)
            .with_context(|| format!("failed to parse config {}", path.display()))
    }
}

#[derive(Deserialize)]
struct KuruMarketDataConfigMarket {
    symbol: String,
    address: String,
}

struct KuruMarketConfig {
    symbol: String,
    address: String,
}

impl KuruMarketConfig {
    fn instrument(&self) -> String {
        format!("KURU.{}", self.symbol.replace('/', "").to_ascii_uppercase())
    }
}

#[derive(Clone, Debug)]
struct KuruRawBookEvent {
    timestamp_ns: i64,
    blockchain_attrs: Option<BlockchainAttrs>,
    kind: KuruBookEventKind,
}

#[derive(Clone, Debug)]
enum KuruBookEventKind {
    Snapshot { orders: Vec<KuruRestingOrder> },
    Incremental { action: KuruIncrementalAction },
}

#[derive(Clone, Debug)]
enum KuruIncrementalAction {
    OrderCreated(KuruRestingOrder),
    OrderCanceled {
        order_id: i64,
    },
    Trade {
        resting_order: KuruRestingOrder,
        filled_size: f64,
    },
}

#[derive(Clone, Debug)]
struct KuruRestingOrder {
    order_id: i64,
    side: Side,
    price: f64,
    size: f64,
}

#[derive(Default)]
struct KuruBookState {
    orders: BTreeMap<i64, KuruRestingOrder>,
}

impl KuruBookState {
    fn apply_to_updates(
        &mut self,
        event: KuruBookEventKind,
        timestamp_ns: i64,
        blockchain_attrs: Option<BlockchainAttrs>,
        instrument: InstrumentId,
    ) -> Result<Vec<MarketDataUpdate>> {
        let timestamp =
            Timestamp::try_from(timestamp_ns).context("market-data timestamp is negative")?;
        match event {
            KuruBookEventKind::Snapshot { orders } => {
                self.orders = orders
                    .into_iter()
                    .map(|order| (order.order_id, order))
                    .collect();
                Ok(vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
                    timestamp,
                    instrument,
                    self.feed_levels(Side::Buy),
                    self.feed_levels(Side::Sell),
                ))])
            }
            KuruBookEventKind::Incremental { action } => {
                self.apply_incremental_action(action, timestamp, blockchain_attrs, instrument)
            }
        }
    }

    fn apply_incremental_action(
        &mut self,
        action: KuruIncrementalAction,
        timestamp: Timestamp,
        blockchain_attrs: Option<BlockchainAttrs>,
        instrument: InstrumentId,
    ) -> Result<Vec<MarketDataUpdate>> {
        match action {
            KuruIncrementalAction::OrderCreated(order) => {
                let side = order.side;
                let price = order.price;
                let order_id = order.order_id;
                let order_size = order.size;
                let qty_before = self.quantity_at(side, price);
                let replaced = self.orders.insert(order_id, order);
                let qty_after = self.quantity_at(side, price);
                let previous_location = previous_order_location(replaced.as_ref(), side, price);
                Ok(vec![MarketDataUpdate::book_update(
                    instrument,
                    book_update_with_attrs(
                        timestamp,
                        side,
                        price,
                        qty_before,
                        qty_after,
                        Some(order_id),
                        Some(order_size),
                        previous_location,
                        blockchain_attrs,
                    ),
                )])
            }
            KuruIncrementalAction::OrderCanceled { order_id } => {
                let Some(order) = self.orders.remove(&order_id) else {
                    return Ok(Vec::new());
                };
                let qty_after = self.quantity_at(order.side, order.price);
                Ok(vec![MarketDataUpdate::book_update(
                    instrument,
                    book_update_with_attrs(
                        timestamp,
                        order.side,
                        order.price,
                        qty_after + order.size,
                        qty_after,
                        Some(order.order_id),
                        Some(0.0),
                        None,
                        blockchain_attrs,
                    ),
                )])
            }
            KuruIncrementalAction::Trade {
                resting_order,
                filled_size,
            } => {
                let side = resting_order.side;
                let price = resting_order.price;
                let order_id = resting_order.order_id;
                let order_size = resting_order.size;
                let qty_before = self.quantity_at(side, price);
                let replaced = if resting_order.size > 0.0 {
                    self.orders.insert(resting_order.order_id, resting_order)
                } else {
                    self.orders.remove(&resting_order.order_id)
                };
                let qty_after = self.quantity_at(side, price);
                let previous_location = previous_order_location(replaced.as_ref(), side, price);
                Ok(vec![
                    MarketDataUpdate::book_update(
                        instrument.clone(),
                        book_update_with_attrs(
                            timestamp,
                            side,
                            price,
                            qty_before,
                            qty_after,
                            Some(order_id),
                            Some(order_size),
                            previous_location,
                            blockchain_attrs,
                        ),
                    ),
                    MarketDataUpdate::trade_update(
                        instrument,
                        TradeUpdate::new(timestamp, side, price, filled_size),
                    ),
                ])
            }
        }
    }

    fn quantity_at(&self, side: Side, price: f64) -> f64 {
        self.orders
            .values()
            .filter(|order| order.side == side && order.price == price)
            .map(|order| order.size)
            .sum()
    }

    fn feed_levels(&self, side: Side) -> Vec<FeedBookLevel> {
        let mut levels: Vec<FeedBookLevel> = Vec::new();
        for order in self.orders.values().filter(|order| order.side == side) {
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
        levels
    }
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

fn book_update_with_attrs(
    timestamp: Timestamp,
    side: Side,
    price: f64,
    qty_before: f64,
    qty_after: f64,
    order_id: Option<i64>,
    order_qty_after: Option<f64>,
    previous_order_location: Option<(Side, f64)>,
    blockchain_attrs: Option<BlockchainAttrs>,
) -> BookUpdate {
    let mut update = BookUpdate::new(timestamp, side, price, qty_before, qty_after);
    if let (Some(order_id), Some(order_qty_after)) = (order_id, order_qty_after) {
        update = update.with_order_quantity(order_id.to_string(), order_qty_after);
    }
    if let Some((previous_side, previous_price)) = previous_order_location {
        update = update.with_previous_order_location(previous_side, previous_price);
    }
    if let Some(attrs) = blockchain_attrs {
        update.with_blockchain_attrs(attrs)
    } else {
        update
    }
}

fn read_latest_snapshot_file(
    path: &Path,
    start_ns: i64,
    target_ns: i64,
    latest: &mut Option<KuruRawBookEvent>,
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
        *latest = Some(KuruRawBookEvent {
            timestamp_ns,
            blockchain_attrs: None,
            kind: KuruBookEventKind::Snapshot { orders },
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

fn read_incremental_file(
    path: &Path,
    start_ns: i64,
    end_ns: i64,
    events: &mut Vec<KuruRawBookEvent>,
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
        events.push(KuruRawBookEvent {
            timestamp_ns,
            blockchain_attrs: Some(blockchain_attrs(fields)?),
            kind: KuruBookEventKind::Incremental {
                action: incremental_action(fields)?,
            },
        });
    }
    Ok(())
}

fn incremental_action(fields: &[(String, AvroValue)]) -> Result<KuruIncrementalAction> {
    let (payload_index, payload_fields) = union_record_field(fields, "payload")?;
    match payload_index {
        0 => Ok(KuruIncrementalAction::OrderCreated(KuruRestingOrder {
            order_id: long_field(payload_fields, "orderId")?,
            side: side_field(payload_fields, "side")?,
            price: decimal_to_f64(payload_fields, "price", 6)?,
            size: decimal_to_f64(payload_fields, "size", 6)?,
        })),
        1 => Ok(KuruIncrementalAction::OrderCanceled {
            order_id: long_field(payload_fields, "orderId")?,
        }),
        2 => Ok(KuruIncrementalAction::Trade {
            resting_order: KuruRestingOrder {
                order_id: long_field(payload_fields, "orderId")?,
                side: side_field(payload_fields, "side")?,
                price: decimal_to_f64(payload_fields, "price", 6)?,
                size: decimal_to_f64(payload_fields, "remainingSize", 6)?,
            },
            filled_size: decimal_to_f64(payload_fields, "filledSize", 6)?,
        }),
        other => bail!("unsupported Kuru incremental payload union index {other}"),
    }
}

fn market_data_file_path(
    market_data_root: &Path,
    dataset: &str,
    market_address: &str,
    window_start_ns: i64,
) -> PathBuf {
    let dt = Utc.timestamp_nanos(window_start_ns);
    market_data_root
        .join("kuru")
        .join(dataset)
        .join(market_address)
        .join(format!("{:04}", dt.year()))
        .join(format!("{:02}", dt.month()))
        .join(format!("{:02}", dt.day()))
        .join(format!("{window_start_ns}.avro"))
}

fn normalize_address(value: &str) -> Result<String> {
    let raw = value.trim_start_matches("0x");
    let bytes = hex::decode(raw).with_context(|| format!("invalid hex address {value}"))?;
    if bytes.len() != 20 {
        bail!("expected 20 byte address, got {} for {value}", bytes.len());
    }
    Ok(format!("0x{}", hex::encode(bytes)))
}
