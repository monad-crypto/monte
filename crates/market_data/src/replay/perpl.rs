use super::continuation::ReplayContinuation;
use crate::avro_files::{
    discover_avro_files, discover_avro_files_at_or_before, ensure_avro_files_cover_end,
    ensure_avro_files_cover_start,
};
use crate::replay::avro_cursor::read_records;
use algo_mm_core::{InstrumentId, Side, Timestamp};
use algo_mm_engine::{
    BookSnapshot, MarketDataPacket, MarketDataUpdate, PerplMakerOrderFilledUpdate,
    PerplSourceEventType,
};
use algo_mm_feed::{
    BlockchainAttrs, BookOrder, BookUpdate, FeedBookLevel, OrderBookUpdate, TradeUpdate,
};
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Reader, types::Value as AvroValue};
use num_bigint::BigInt;
use serde::Deserialize;
use std::{
    collections::HashMap,
    fs::{self, File},
    path::{Path, PathBuf},
};

use super::{
    ChainPosition, array_field, blockchain_attrs, canonical_market_data_config_path,
    collect_packets, decimal_field, decimal_to_f64, is_after_seed_position, long_field,
    optional_chain_position, optional_long_field, record_fields, replay_incremental_start_ns,
    scaled_decimal_to_f64, side_field, union_record_field,
};
#[cfg(feature = "profiling")]
use super::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};

pub(crate) struct PerplHistoricalSource {
    markets: Vec<PerplMarketConfig>,
}

#[derive(Default)]
struct PerplReplayState {
    book: PerplOrderBookState,
    request_context: Option<(Option<String>, Option<u64>)>,
}

impl PerplHistoricalSource {
    pub(crate) fn new(market_data_config: Option<PathBuf>) -> Result<Self> {
        let config = PerplMarketDataConfigFile::load(market_data_config)?;
        Ok(Self {
            markets: config
                .markets
                .into_iter()
                .map(|market| {
                    let id = market.id.context("Perpl market missing id")?;
                    let symbol = market
                        .symbol
                        .with_context(|| format!("Perpl market {id} missing symbol"))?;
                    let size_decimals = market
                        .size_decimals
                        .with_context(|| format!("Perpl market {id} missing size_decimals"))?;
                    Ok(PerplMarketConfig {
                        id,
                        symbol: normalize_perpl_symbol(&symbol),
                        size_decimals,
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
        let continuing = continuation.as_ref().is_some_and(|state| state.initialized);
        let market = self.market_for_instrument(instrument)?;
        let start_ns_i64 = i64::try_from(start_ns).context("start_ts exceeds i64")?;
        let end_ns_i64 = i64::try_from(end_ns).context("end_ts exceeds i64")?;

        #[cfg(feature = "profiling")]
        let snapshot_read_start = replay_profile_start(profile.as_deref());
        let seed_snapshot = if continuing {
            None
        } else {
            latest_snapshot(market_data_root, market.id, start_ns_i64)?
        };
        #[cfg(feature = "profiling")]
        record_replay_avro_read(
            profile.as_deref_mut(),
            snapshot_read_start,
            usize::from(seed_snapshot.is_some()),
        );
        let seed_position = seed_snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.chain_position);
        let snapshot_start_ns = seed_snapshot
            .as_ref()
            .map(|snapshot| snapshot.timestamp_ns)
            .unwrap_or(start_ns_i64);
        let event_start_ns = replay_incremental_start_ns(seed_position, snapshot_start_ns);

        let mut local_state = PerplReplayState::default();
        let state = match continuation {
            Some(state) => state.book::<PerplReplayState>(),
            None => &mut local_state,
        };
        let book = &mut state.book;
        let mut packets = Vec::new();
        #[cfg(feature = "profiling")]
        let seed_normalize_start = replay_profile_start(profile.as_deref());
        if let Some(snapshot) = seed_snapshot {
            let updates = book.apply_to_updates(snapshot, instrument.clone())?;
            if !updates.is_empty() {
                packets.push(MarketDataPacket::new(updates));
            }
        }
        #[cfg(feature = "profiling")]
        if let (Some(profile), Some(seed_normalize_start)) =
            (profile.as_deref_mut(), seed_normalize_start)
        {
            profile.record_packet_normalize(seed_normalize_start.elapsed());
        }

        let mut raw_events = Vec::new();
        let dataset_name = format!("{instrument} order events");
        #[cfg(feature = "profiling")]
        let raw_events_before = raw_events.len();
        #[cfg(feature = "profiling")]
        let event_read_start = replay_profile_start(profile.as_deref());
        read_order_events(
            market_data_root,
            market.id,
            market.size_decimals,
            event_start_ns,
            end_ns_i64,
            seed_position.is_some(),
            &dataset_name,
            require_end_coverage,
            &mut raw_events,
            &mut state.request_context,
        )?;
        raw_events
            .retain(|event| is_after_seed_position(seed_position, event.blockchain_attrs.as_ref()));
        #[cfg(feature = "profiling")]
        record_replay_avro_read(
            profile.as_deref_mut(),
            event_read_start,
            raw_events.len().saturating_sub(raw_events_before),
        );
        packets.extend(collect_packets(
            raw_events,
            |event| event.timestamp_ns,
            i64::MAX,
            |event| book.apply_to_updates(event, instrument.clone()),
            #[cfg(feature = "profiling")]
            profile.as_deref_mut(),
        )?);
        Ok(packets)
    }

    fn market_for_instrument(&self, instrument: &InstrumentId) -> Result<PerplMarketConfig> {
        self.markets
            .iter()
            .find(|market| market.instrument() == instrument.as_str())
            .cloned()
            .ok_or_else(|| anyhow!("no Perpl market configured for instrument {instrument}"))
    }
}

#[derive(Default, Deserialize)]
struct PerplMarketDataConfigFile {
    #[serde(default)]
    markets: Vec<PerplMarketDataConfigMarket>,
}

impl PerplMarketDataConfigFile {
    fn load(path: Option<PathBuf>) -> Result<Self> {
        let path =
            path.unwrap_or_else(|| canonical_market_data_config_path("perpl-market-data.json"));
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        serde_json::from_str(&raw)
            .with_context(|| format!("failed to parse config {}", path.display()))
    }
}

#[derive(Deserialize)]
struct PerplMarketDataConfigMarket {
    #[serde(default, alias = "market_id", alias = "marketId")]
    id: Option<u64>,
    #[serde(default)]
    symbol: Option<String>,
    #[serde(default)]
    size_decimals: Option<u32>,
}

#[derive(Clone, Debug)]
struct PerplMarketConfig {
    id: u64,
    symbol: String,
    size_decimals: u32,
}

impl PerplMarketConfig {
    fn instrument(&self) -> String {
        format!("PERPL.{}", self.symbol)
    }
}

#[derive(Clone, Debug)]
struct PerplRawEvent {
    timestamp_ns: i64,
    blockchain_attrs: Option<BlockchainAttrs>,
    chain_position: Option<ChainPosition>,
    kind: PerplRawEventKind,
}

#[derive(Clone, Debug)]
enum PerplRawEventKind {
    Clock,
    Snapshot {
        bids: Vec<PerplOrder>,
        asks: Vec<PerplOrder>,
    },
    OrderPlaced(PerplOrder),
    OrderChanged(PerplOrder),
    OrderCancelled {
        account_id: u64,
        order_id: u64,
    },
    OrderExpired {
        account_id: u64,
        order_id: u64,
    },
    MakerOrderFilled {
        account_id: u64,
        order_id: u64,
        price_raw: String,
        price: f64,
        filled_lot_raw: String,
        filled_lot: f64,
        remaining_lot: Option<f64>,
    },
}

#[derive(Clone, Debug)]
struct PerplOrder {
    account_id: u64,
    order_id: u64,
    side: Side,
    price: f64,
    lot: f64,
    expiry_block: Option<u64>,
    queue_sequence: u64,
}

impl PerplOrder {
    fn key(&self) -> PerplOrderKey {
        PerplOrderKey::new(self.account_id, self.order_id)
    }

    fn expires_before(&self, block_number: u64) -> bool {
        self.expiry_block
            .is_some_and(|expiry_block| expiry_block < block_number)
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct PerplOrderKey {
    account_id: u64,
    order_id: u64,
}

impl PerplOrderKey {
    fn new(account_id: u64, order_id: u64) -> Self {
        Self {
            account_id,
            order_id,
        }
    }

    fn feed_order_id(self) -> String {
        format!("{}:{}", self.account_id, self.order_id)
    }
}

#[derive(Default)]
struct PerplOrderBookState {
    orders: HashMap<PerplOrderKey, PerplOrder>,
    next_queue_sequence: u64,
}

impl PerplOrderBookState {
    fn apply_to_updates(
        &mut self,
        event: PerplRawEvent,
        instrument: InstrumentId,
    ) -> Result<Vec<MarketDataUpdate>> {
        let mut updates = Vec::new();
        if !matches!(event.kind, PerplRawEventKind::Snapshot { .. }) {
            if let Some(position) = event
                .blockchain_attrs
                .as_ref()
                .map(ChainPosition::from_attrs)
                .or(event.chain_position)
            {
                updates = self.prune_expired_orders_before(
                    position.block_number,
                    Timestamp::try_from(event.timestamp_ns)?,
                    instrument.clone(),
                );
            }
        }
        updates.extend(self.apply_event(event, instrument)?);
        Ok(updates)
    }

    fn apply_event(
        &mut self,
        event: PerplRawEvent,
        instrument: InstrumentId,
    ) -> Result<Vec<MarketDataUpdate>> {
        let timestamp =
            Timestamp::try_from(event.timestamp_ns).context("market-data timestamp is negative")?;
        match event.kind {
            PerplRawEventKind::Clock => Ok(Vec::new()),
            PerplRawEventKind::Snapshot { bids, asks } => {
                self.orders = bids
                    .into_iter()
                    .chain(asks)
                    .filter(|order| {
                        event
                            .chain_position
                            .is_none_or(|position| !order.expires_before(position.block_number))
                    })
                    .map(|order| (order.key(), order))
                    .collect();
                self.next_queue_sequence = self
                    .orders
                    .values()
                    .map(|o| o.queue_sequence)
                    .max()
                    .unwrap_or(0)
                    + 1;
                Ok(vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
                    timestamp,
                    instrument,
                    self.feed_levels(Side::Buy),
                    self.feed_levels(Side::Sell),
                ))])
            }
            PerplRawEventKind::OrderPlaced(order) => Ok(vec![self.upsert_order(
                timestamp,
                instrument,
                order,
                PerplSourceEventType::OrderPlaced,
                event.blockchain_attrs,
            )]),
            PerplRawEventKind::OrderChanged(order) => Ok(vec![self.upsert_order(
                timestamp,
                instrument,
                order,
                PerplSourceEventType::OrderChanged,
                event.blockchain_attrs,
            )]),
            PerplRawEventKind::OrderCancelled {
                account_id,
                order_id,
            } => Ok(self.remove_order_updates(
                timestamp,
                instrument,
                PerplOrderKey::new(account_id, order_id),
                PerplSourceEventType::OrderCancelled,
                event.blockchain_attrs,
            )),
            PerplRawEventKind::OrderExpired {
                account_id,
                order_id,
            } => Ok(self.remove_order_updates(
                timestamp,
                instrument,
                PerplOrderKey::new(account_id, order_id),
                PerplSourceEventType::OrderExpired,
                event.blockchain_attrs,
            )),
            PerplRawEventKind::MakerOrderFilled {
                account_id,
                order_id,
                price_raw,
                price,
                filled_lot_raw,
                filled_lot,
                remaining_lot,
            } => {
                let key = PerplOrderKey::new(account_id, order_id);
                let Some(previous) = self.orders.get(&key).cloned() else {
                    return Ok(Vec::new());
                };
                let remaining_lot =
                    remaining_lot.unwrap_or_else(|| (previous.lot - filled_lot).max(0.0));
                let updated = PerplOrder {
                    price: previous.price,
                    lot: remaining_lot,
                    ..previous
                };
                let book_market_update = self.upsert_order(
                    timestamp,
                    instrument.clone(),
                    updated,
                    PerplSourceEventType::MakerOrderFilled,
                    event.blockchain_attrs,
                );
                let order_book_update = book_market_update
                    .as_order_book_update()
                    .expect("Perpl upsert_order must return a book update")
                    .clone();
                let taker_side = opposite_side(previous.side);
                let trade_update = TradeUpdate::new(timestamp, taker_side, price, filled_lot);
                Ok(vec![MarketDataUpdate::perpl_maker_order_filled(
                    instrument,
                    PerplMakerOrderFilledUpdate {
                        order_book_update,
                        trade_update,
                        order_id,
                        account_id,
                        maker_side: previous.side,
                        taker_side,
                        price_raw,
                        price,
                        filled_lot_raw,
                        filled_lot,
                        remaining_lot: Some(remaining_lot),
                    },
                )])
            }
        }
    }

    fn upsert_order(
        &mut self,
        timestamp: Timestamp,
        instrument: InstrumentId,
        mut order: PerplOrder,
        source_event_type: PerplSourceEventType,
        blockchain_attrs: Option<BlockchainAttrs>,
    ) -> MarketDataUpdate {
        let key = order.key();
        order.queue_sequence = match self.orders.get(&key) {
            Some(previous)
                if previous.side == order.side
                    && previous.price == order.price
                    && order.lot <= previous.lot =>
            {
                previous.queue_sequence
            }
            _ => {
                let sequence = self.next_queue_sequence;
                self.next_queue_sequence += 1;
                sequence
            }
        };
        let sequence = order.queue_sequence;
        let side = order.side;
        let price = order.price;
        let order_lot = order.lot;
        let qty_before = self.quantity_at(side, price);
        let replaced = if order.lot > 0.0 {
            self.orders.insert(key, order)
        } else {
            self.orders.remove(&key)
        };
        let qty_after = self.quantity_at(side, price);
        let previous_location = previous_order_location(replaced.as_ref(), side, price);
        let mut update = order_book_update_with_attrs(
            timestamp,
            side,
            price,
            qty_before,
            qty_after,
            key,
            order_lot,
            previous_location,
            blockchain_attrs,
        );
        update.queue_sequence = Some(sequence);
        MarketDataUpdate::perpl_order_update(instrument, source_event_type, update)
    }

    fn quantity_at(&self, side: Side, price: f64) -> f64 {
        self.orders
            .values()
            .filter(|order| order.side == side && order.price == price)
            .map(|order| order.lot)
            .sum()
    }

    fn feed_levels(&self, side: Side) -> Vec<FeedBookLevel> {
        let mut levels: Vec<FeedBookLevel> = Vec::new();
        let mut orders: Vec<_> = self
            .orders
            .values()
            .filter(|order| order.side == side)
            .collect();
        orders.sort_by_key(|o| (o.queue_sequence, o.account_id, o.order_id));
        for order in orders {
            if let Some(level) = levels.iter_mut().find(|level| level.price == order.price) {
                level.orders.push(BookOrder {
                    order_id: Some(order.key().feed_order_id().into()),
                    quantity: order.lot,
                    queue_sequence: Some(order.queue_sequence),
                });
            } else {
                levels.push(FeedBookLevel::new(
                    order.price,
                    vec![BookOrder {
                        order_id: Some(order.key().feed_order_id().into()),
                        quantity: order.lot,
                        queue_sequence: Some(order.queue_sequence),
                    }],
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

    fn remove_order_updates(
        &mut self,
        timestamp: Timestamp,
        instrument: InstrumentId,
        key: PerplOrderKey,
        source_event_type: PerplSourceEventType,
        blockchain_attrs: Option<BlockchainAttrs>,
    ) -> Vec<MarketDataUpdate> {
        let Some(order) = self.orders.remove(&key) else {
            return Vec::new();
        };
        let qty_after = self.quantity_at(order.side, order.price);
        vec![MarketDataUpdate::perpl_order_update(
            instrument,
            source_event_type,
            order_book_update_with_attrs(
                timestamp,
                order.side,
                order.price,
                qty_after + order.lot,
                qty_after,
                order.key(),
                0.0,
                None,
                blockchain_attrs,
            ),
        )]
    }

    fn prune_expired_orders_before(
        &mut self,
        block_number: u64,
        timestamp: Timestamp,
        instrument: InstrumentId,
    ) -> Vec<MarketDataUpdate> {
        let mut expired: Vec<_> = self
            .orders
            .values()
            .filter(|o| o.expires_before(block_number))
            .cloned()
            .collect();
        expired.sort_by_key(|o| (o.account_id, o.order_id));
        expired
            .into_iter()
            .map(|order| {
                self.upsert_order(
                    timestamp,
                    instrument.clone(),
                    PerplOrder { lot: 0.0, ..order },
                    PerplSourceEventType::OrderExpired,
                    None,
                )
            })
            .collect()
    }
}

fn previous_order_location(
    previous: Option<&PerplOrder>,
    next_side: Side,
    next_price: f64,
) -> Option<(Side, f64)> {
    previous.and_then(|order| {
        (order.side != next_side || order.price != next_price).then_some((order.side, order.price))
    })
}

fn order_book_update_with_attrs(
    timestamp: Timestamp,
    side: Side,
    price: f64,
    qty_before: f64,
    qty_after: f64,
    order_key: PerplOrderKey,
    order_qty_after: f64,
    previous_order_location: Option<(Side, f64)>,
    blockchain_attrs: Option<BlockchainAttrs>,
) -> OrderBookUpdate {
    let mut update = OrderBookUpdate::new(
        BookUpdate::new(timestamp, side, price, qty_before, qty_after),
        order_key.feed_order_id(),
        order_qty_after,
    );
    if let Some((previous_side, previous_price)) = previous_order_location {
        update = update.with_previous_order_location(previous_side, previous_price);
    }
    if let Some(attrs) = blockchain_attrs {
        update.with_blockchain_attrs(attrs)
    } else {
        update
    }
}

fn latest_snapshot(
    market_data_root: &Path,
    market_id: u64,
    target_ns: i64,
) -> Result<Option<PerplRawEvent>> {
    let mut latest = None;
    let partition_root =
        market_data_partition_root(market_data_root, "orderbook_snapshots", market_id);
    for path in discover_avro_files_at_or_before(&partition_root, target_ns)? {
        read_latest_snapshot_file(&path, i64::MIN, target_ns, &mut latest)?;
        if latest.is_some() {
            break;
        }
    }
    Ok(latest)
}

fn read_latest_snapshot_file(
    path: &Path,
    start_ns: i64,
    target_ns: i64,
    latest: &mut Option<PerplRawEvent>,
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
        *latest = Some(PerplRawEvent {
            timestamp_ns,
            blockchain_attrs: None,
            chain_position: optional_chain_position(fields)?,
            kind: PerplRawEventKind::Snapshot {
                bids: snapshot_orders(array_field(fields, "bids")?, Side::Buy)?,
                asks: snapshot_orders(array_field(fields, "asks")?, Side::Sell)?,
            },
        });
    }
    Ok(())
}

fn snapshot_orders(values: &[AvroValue], side: Side) -> Result<Vec<PerplOrder>> {
    values
        .iter()
        .enumerate()
        .map(|(index, value)| {
            let fields = record_fields(value)?;
            Ok(PerplOrder {
                account_id: u64::try_from(long_field(fields, "accountId")?)
                    .context("Perpl accountId must be non-negative")?,
                order_id: u64::try_from(long_field(fields, "orderId")?)
                    .context("Perpl orderId must be non-negative")?,
                side,
                price: decimal_to_f64(fields, "price", 6)?,
                lot: decimal_to_f64(fields, "lot", 6)?,
                expiry_block: optional_u64_field(fields, "expiryBlock")?,
                queue_sequence: optional_u64_field(fields, "queueSequence")?
                    .unwrap_or(index as u64 + 1),
            })
        })
        .collect()
}

fn read_order_events(
    market_data_root: &Path,
    market_id: u64,
    size_decimals: u32,
    start_ns: i64,
    end_ns: i64,
    require_start_coverage: bool,
    dataset_name: &str,
    require_end_coverage: bool,
    events: &mut Vec<PerplRawEvent>,
    request_context: &mut Option<(Option<String>, Option<u64>)>,
) -> Result<()> {
    let partition_root = market_data_partition_root(market_data_root, "order_events", market_id);
    let paths = discover_avro_files(&partition_root, start_ns, end_ns)?;
    if require_start_coverage {
        ensure_avro_files_cover_start(&paths, start_ns, dataset_name)?;
    }
    if require_end_coverage {
        ensure_avro_files_cover_end(&paths, end_ns, dataset_name)?;
    }
    for path in paths {
        read_order_event_file(
            &path,
            size_decimals,
            start_ns,
            end_ns,
            events,
            request_context,
        )?;
    }
    Ok(())
}

fn read_order_event_file(
    path: &Path,
    size_decimals: u32,
    start_ns: i64,
    end_ns: i64,
    events: &mut Vec<PerplRawEvent>,
    request_context: &mut Option<(Option<String>, Option<u64>)>,
) -> Result<()> {
    read_records(path, |value| {
        let fields = record_fields(&value)?;
        let timestamp_ns = long_field(fields, "timestampNs")?;
        if timestamp_ns < start_ns || timestamp_ns >= end_ns {
            return Ok(());
        }
        let blockchain_attrs = blockchain_attrs(fields)?;
        if request_context
            .as_ref()
            .is_some_and(|(tx, _)| *tx != blockchain_attrs.transaction_hash)
        {
            *request_context = None;
        }
        let (payload_index, payload_fields) = union_record_field(fields, "payload")?;
        if payload_index == 0 {
            *request_context = Some((
                blockchain_attrs.transaction_hash.clone(),
                optional_u64_field(payload_fields, "expiryBlock")?,
            ));
        } else if payload_index == 11 {
            *request_context = None;
        }
        let mut kind = order_event_kind(fields, size_decimals)?.unwrap_or(PerplRawEventKind::Clock);
        if let PerplRawEventKind::OrderPlaced(ref mut order) = kind {
            if !payload_fields.iter().any(|(name, _)| name == "expiryBlock") {
                order.expiry_block = request_context.as_ref().and_then(|(_, expiry)| *expiry);
            }
        }
        events.push(PerplRawEvent {
            timestamp_ns,
            chain_position: Some(ChainPosition::from_attrs(&blockchain_attrs)),
            blockchain_attrs: Some(blockchain_attrs),
            kind,
        });
        Ok(())
    })
}

fn order_event_kind(
    fields: &[(String, AvroValue)],
    size_decimals: u32,
) -> Result<Option<PerplRawEventKind>> {
    let (payload_index, payload_fields) = union_record_field(fields, "payload")?;
    match payload_index {
        1 => Ok(Some(PerplRawEventKind::OrderPlaced(order(payload_fields)?))),
        2 => Ok(Some(PerplRawEventKind::OrderChanged(order(
            payload_fields,
        )?))),
        3 | 4 | 10 => Ok(Some(PerplRawEventKind::OrderCancelled {
            account_id: u64::try_from(long_field(payload_fields, "accountId")?)
                .context("Perpl accountId must be non-negative")?,
            order_id: u64::try_from(long_field(payload_fields, "orderId")?)
                .context("Perpl orderId must be non-negative")?,
        })),
        13 => Ok(Some(PerplRawEventKind::OrderExpired {
            account_id: u64::try_from(long_field(payload_fields, "accountId")?)
                .context("Perpl accountId must be non-negative")?,
            order_id: u64::try_from(long_field(payload_fields, "orderId")?)
                .context("Perpl orderId must be non-negative")?,
        })),
        7 if string_field(payload_fields, "reason")? == "RemainingLockBeyondBalance" => Ok(None),
        7 => Ok(Some(PerplRawEventKind::OrderCancelled {
            account_id: u64::try_from(long_field(payload_fields, "accountId")?)
                .context("Perpl accountId must be non-negative")?,
            order_id: u64::try_from(long_field(payload_fields, "orderId")?)
                .context("Perpl orderId must be non-negative")?,
        })),
        5 => Ok(Some(PerplRawEventKind::MakerOrderFilled {
            account_id: u64::try_from(long_field(payload_fields, "accountId")?)
                .context("Perpl accountId must be non-negative")?,
            order_id: u64::try_from(long_field(payload_fields, "orderId")?)
                .context("Perpl orderId must be non-negative")?,
            price_raw: decimal_string_field(payload_fields, "priceRaw")?,
            price: decimal_to_f64(payload_fields, "price", 6)?,
            filled_lot_raw: decimal_string_field(payload_fields, "filledLotRaw")?,
            filled_lot: decimal_to_f64(payload_fields, "filledLot", 6)?,
            remaining_lot: optional_decimal_to_f64(
                payload_fields,
                "remainingLotRaw",
                i32::try_from(size_decimals).context("Perpl size_decimals exceeds i32")?,
            )?,
        })),
        0 | 6 | 8 | 9 | 11 | 12 => Ok(None),
        other => bail!("unsupported Perpl order event payload union index {other}"),
    }
}

fn order(fields: &[(String, AvroValue)]) -> Result<PerplOrder> {
    Ok(PerplOrder {
        account_id: u64::try_from(long_field(fields, "accountId")?)
            .context("Perpl accountId must be non-negative")?,
        order_id: u64::try_from(long_field(fields, "orderId")?)
            .context("Perpl orderId must be non-negative")?,
        side: side_field(fields, "side")?,
        price: decimal_to_f64(fields, "price", 6)?,
        lot: decimal_to_f64(fields, "lot", 6)?,
        expiry_block: optional_u64_field(fields, "expiryBlock")?,
        queue_sequence: 0,
    })
}

fn optional_u64_field(fields: &[(String, AvroValue)], name: &str) -> Result<Option<u64>> {
    optional_long_field(fields, name)?
        .map(|value| u64::try_from(value).with_context(|| format!("{name} must be non-negative")))
        .transpose()
}

fn optional_decimal_to_f64(
    fields: &[(String, AvroValue)],
    name: &str,
    scale: i32,
) -> Result<Option<f64>> {
    let Some(value) = fields
        .iter()
        .find_map(|(field_name, value)| (field_name == name).then_some(value))
    else {
        return Ok(None);
    };
    match value {
        AvroValue::Null => Ok(None),
        AvroValue::Decimal(value) => {
            let raw: BigInt = value.clone().into();
            scaled_decimal_to_f64(&raw, scale).map(Some)
        }
        AvroValue::Union(index, value) => match (*index, value.as_ref()) {
            (0, AvroValue::Null) => Ok(None),
            (1, AvroValue::Decimal(value)) => {
                let raw: BigInt = value.clone().into();
                scaled_decimal_to_f64(&raw, scale).map(Some)
            }
            (_, other) => bail!("field {name} expected optional decimal, got {other:?}"),
        },
        other => bail!("field {name} expected optional decimal, got {other:?}"),
    }
}

fn decimal_string_field(fields: &[(String, AvroValue)], name: &str) -> Result<String> {
    Ok(decimal_field(fields, name)?.to_str_radix(10))
}

fn string_field(fields: &[(String, AvroValue)], name: &str) -> Result<String> {
    match fields
        .iter()
        .find_map(|(field_name, value)| (field_name == name).then_some(value))
    {
        Some(AvroValue::String(value)) => Ok(value.clone()),
        Some(other) => bail!("field {name} expected string, got {other:?}"),
        None => bail!("missing field {name}"),
    }
}

fn opposite_side(side: Side) -> Side {
    match side {
        Side::Buy => Side::Sell,
        Side::Sell => Side::Buy,
    }
}

fn market_data_partition_root(
    market_data_root: &Path,
    dataset_kind: &str,
    market_id: u64,
) -> PathBuf {
    market_data_root
        .join("perpl")
        .join(dataset_kind)
        .join(market_id.to_string())
}

fn normalize_perpl_symbol(value: &str) -> String {
    value.replace(['/', '-', '_'], "").to_ascii_uppercase()
}

#[cfg(test)]
mod tests {
    use super::*;
    use apache_avro::Decimal;

    fn decimal_value(value: i64) -> AvroValue {
        AvroValue::Decimal(Decimal::from(BigInt::from(value).to_signed_bytes_be()))
    }

    #[test]
    fn canonical_config_includes_perpl_context_markets() {
        // Perpl market ids and display metadata are published at:
        // https://app.perpl.xyz/api/v1/pub/context
        let source = PerplHistoricalSource::new(None).unwrap();
        for instrument in [
            "PERPL.BTCAUSDP",
            "PERPL.MONAUSDP",
            "PERPL.ETHAUSDP",
            // Market 30 stopped trading on 2026-07-16 when SOL relisted as
            // market 31 with different decimals; both must stay configured so
            // the retired book replays under its own identity.
            "PERPL.SOLAUSDPV1",
            "PERPL.SOLAUSDP",
            "PERPL.HYPEAUSDP",
            "PERPL.ZECAUSDP",
            "PERPL.LITAUSDP",
            "PERPL.PUMPAUSDP",
            "PERPL.VVVAUSDP",
            "PERPL.NEARAUSDP",
            "PERPL.UNIAUSDP",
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
    fn order_events_emit_order_level_book_updates_with_attrs() {
        let mut book = PerplOrderBookState::default();
        let instrument = InstrumentId::from("PERPL.MONAUSDP");
        let attrs = BlockchainAttrs::new(79532051, 12, 34).with_transaction_hash("0xabc");

        let placed = PerplRawEvent {
            timestamp_ns: 1,
            blockchain_attrs: Some(attrs.clone()),
            chain_position: None,
            kind: PerplRawEventKind::OrderPlaced(PerplOrder {
                account_id: 25,
                order_id: 42,
                side: Side::Buy,
                price: 0.021,
                lot: 100.0,
                expiry_block: None,
                queue_sequence: 0,
            }),
        };
        let updates = book.apply_to_updates(placed, instrument.clone()).unwrap();
        let order_update = updates[0]
            .as_order_book_update()
            .unwrap_or_else(|| panic!("expected order book update, got {:?}", updates[0]));
        assert_eq!(order_update.order_id.to_string(), "25:42".to_string());
        assert_eq!(order_update.order_qty_after, 100.0);
        let update = updates[0]
            .as_book_update()
            .unwrap_or_else(|| panic!("expected book update, got {:?}", updates[0]));
        assert_eq!(update.blockchain_attrs.as_ref(), Some(&attrs));

        let cancelled = PerplRawEvent {
            timestamp_ns: 2,
            blockchain_attrs: Some(attrs),
            chain_position: None,
            kind: PerplRawEventKind::OrderCancelled {
                account_id: 25,
                order_id: 42,
            },
        };
        let updates = book.apply_to_updates(cancelled, instrument).unwrap();
        let order_update = updates[0]
            .as_order_book_update()
            .unwrap_or_else(|| panic!("expected order book update, got {:?}", updates[0]));
        assert_eq!(order_update.order_qty_after, 0.0);
        let update = updates[0]
            .as_book_update()
            .unwrap_or_else(|| panic!("expected book update, got {:?}", updates[0]));
        assert_eq!(update.qty_before, 100.0);
        assert_eq!(update.qty_after, 0.0);
    }

    #[test]
    fn snapshot_ignores_orders_expired_before_snapshot_block() {
        let mut book = PerplOrderBookState::default();
        let instrument = InstrumentId::from("PERPL.MONAUSDP");
        let updates = book
            .apply_to_updates(
                PerplRawEvent {
                    timestamp_ns: 1,
                    blockchain_attrs: None,
                    chain_position: Some(ChainPosition {
                        block_number: 11,
                        log_index: 0,
                    }),
                    kind: PerplRawEventKind::Snapshot {
                        bids: vec![
                            PerplOrder {
                                account_id: 25,
                                order_id: 1,
                                side: Side::Buy,
                                price: 0.630275,
                                lot: 100.0,
                                expiry_block: Some(10),
                                queue_sequence: 0,
                            },
                            PerplOrder {
                                account_id: 25,
                                order_id: 2,
                                side: Side::Buy,
                                price: 0.0188,
                                lot: 200.0,
                                expiry_block: Some(11),
                                queue_sequence: 0,
                            },
                        ],
                        asks: vec![PerplOrder {
                            account_id: 25,
                            order_id: 3,
                            side: Side::Sell,
                            price: 0.0189,
                            lot: 300.0,
                            expiry_block: None,
                            queue_sequence: 0,
                        }],
                    },
                },
                instrument,
            )
            .unwrap();

        let snapshot = updates[0].as_book_snapshot().unwrap();
        assert_eq!(snapshot.bids.len(), 1);
        assert_eq!(snapshot.bids[0].price, 0.0188);
        assert_eq!(snapshot.asks.len(), 1);
        assert!(!book.orders.contains_key(&PerplOrderKey::new(25, 1)));
        assert!(book.orders.contains_key(&PerplOrderKey::new(25, 2)));
    }

    #[test]
    fn events_prune_orders_expired_before_event_block() {
        let mut book = PerplOrderBookState::default();
        let instrument = InstrumentId::from("PERPL.MONAUSDP");
        book.apply_to_updates(
            PerplRawEvent {
                timestamp_ns: 1,
                blockchain_attrs: Some(BlockchainAttrs::new(9, 0, 0)),
                chain_position: None,
                kind: PerplRawEventKind::OrderPlaced(PerplOrder {
                    account_id: 25,
                    order_id: 1,
                    side: Side::Buy,
                    price: 0.630275,
                    lot: 100.0,
                    expiry_block: Some(10),
                    queue_sequence: 0,
                }),
            },
            instrument.clone(),
        )
        .unwrap();
        assert!(book.orders.contains_key(&PerplOrderKey::new(25, 1)));

        book.apply_to_updates(
            PerplRawEvent {
                timestamp_ns: 2,
                blockchain_attrs: Some(BlockchainAttrs::new(11, 0, 0)),
                chain_position: None,
                kind: PerplRawEventKind::OrderPlaced(PerplOrder {
                    account_id: 25,
                    order_id: 2,
                    side: Side::Buy,
                    price: 0.0188,
                    lot: 200.0,
                    expiry_block: None,
                    queue_sequence: 0,
                }),
            },
            instrument,
        )
        .unwrap();

        assert!(!book.orders.contains_key(&PerplOrderKey::new(25, 1)));
        assert!(book.orders.contains_key(&PerplOrderKey::new(25, 2)));
    }

    #[test]
    fn maker_fill_with_zero_remaining_removes_order() {
        let mut book = PerplOrderBookState::default();
        let instrument = InstrumentId::from("PERPL.MONAUSDP");
        book.apply_to_updates(
            PerplRawEvent {
                timestamp_ns: 1,
                blockchain_attrs: None,
                chain_position: None,
                kind: PerplRawEventKind::OrderPlaced(PerplOrder {
                    account_id: 25,
                    order_id: 42,
                    side: Side::Sell,
                    price: 0.021,
                    lot: 100.0,
                    expiry_block: None,
                    queue_sequence: 0,
                }),
            },
            instrument.clone(),
        )
        .unwrap();

        let updates = book
            .apply_to_updates(
                PerplRawEvent {
                    timestamp_ns: 2,
                    blockchain_attrs: None,
                    chain_position: None,
                    kind: PerplRawEventKind::MakerOrderFilled {
                        account_id: 25,
                        order_id: 42,
                        price_raw: "21000".to_string(),
                        price: 0.021,
                        filled_lot_raw: "1".to_string(),
                        filled_lot: 1.0,
                        remaining_lot: Some(0.0),
                    },
                },
                instrument,
            )
            .unwrap();

        let order_update = updates[0]
            .as_order_book_update()
            .unwrap_or_else(|| panic!("expected order book update, got {:?}", updates[0]));
        assert_eq!(order_update.order_qty_after, 0.0);
        let update = updates[0]
            .as_book_update()
            .unwrap_or_else(|| panic!("expected book update, got {:?}", updates[0]));
        assert_eq!(update.qty_before, 100.0);
        assert_eq!(update.qty_after, 0.0);
        assert!(!book.orders.contains_key(&PerplOrderKey::new(25, 42)));
    }

    #[test]
    fn maker_fill_preserves_resting_order_price() {
        let mut book = PerplOrderBookState::default();
        let instrument = InstrumentId::from("PERPL.MONAUSDP");
        book.apply_to_updates(
            PerplRawEvent {
                timestamp_ns: 1,
                blockchain_attrs: None,
                chain_position: None,
                kind: PerplRawEventKind::OrderPlaced(PerplOrder {
                    account_id: 900,
                    order_id: 12,
                    side: Side::Buy,
                    price: 0.021098,
                    lot: 97_998.0,
                    expiry_block: None,
                    queue_sequence: 0,
                }),
            },
            instrument.clone(),
        )
        .unwrap();

        let updates = book
            .apply_to_updates(
                PerplRawEvent {
                    timestamp_ns: 2,
                    blockchain_attrs: None,
                    chain_position: None,
                    kind: PerplRawEventKind::MakerOrderFilled {
                        account_id: 900,
                        order_id: 12,
                        price_raw: "21000".to_string(),
                        price: 0.021000,
                        filled_lot_raw: "117".to_string(),
                        filled_lot: 117.0,
                        remaining_lot: Some(97_881.0),
                    },
                },
                instrument,
            )
            .unwrap();

        let update = updates[0]
            .as_book_update()
            .unwrap_or_else(|| panic!("expected book update, got {:?}", updates[0]));
        assert_eq!(update.price, 0.021098);
        assert_eq!(update.qty_after, 97_881.0);
        assert_eq!(book.orders[&PerplOrderKey::new(900, 12)].price, 0.021098);

        match updates[0].as_trade_update() {
            Some(trade) => {
                assert_eq!(trade.side, Side::Sell);
                assert_eq!(trade.price, 0.021000);
            }
            None => panic!("expected trade update"),
        }
    }

    #[test]
    fn same_raw_order_id_from_different_accounts_does_not_collide() {
        let mut book = PerplOrderBookState::default();
        let instrument = InstrumentId::from("PERPL.MONAUSDP");

        for (account_id, side, price) in [(927, Side::Buy, 0.021437), (744, Side::Sell, 0.020890)] {
            book.apply_to_updates(
                PerplRawEvent {
                    timestamp_ns: 1,
                    blockchain_attrs: None,
                    chain_position: None,
                    kind: PerplRawEventKind::OrderPlaced(PerplOrder {
                        account_id,
                        order_id: 69,
                        side,
                        price,
                        lot: 6.0,
                        expiry_block: None,
                        queue_sequence: 0,
                    }),
                },
                instrument.clone(),
            )
            .unwrap();
        }

        assert!(book.orders.contains_key(&PerplOrderKey::new(927, 69)));
        assert!(book.orders.contains_key(&PerplOrderKey::new(744, 69)));

        let updates = book
            .apply_to_updates(
                PerplRawEvent {
                    timestamp_ns: 2,
                    blockchain_attrs: None,
                    chain_position: None,
                    kind: PerplRawEventKind::OrderCancelled {
                        account_id: 927,
                        order_id: 69,
                    },
                },
                instrument,
            )
            .unwrap();

        let order_update = updates[0]
            .as_order_book_update()
            .unwrap_or_else(|| panic!("expected order book update, got {:?}", updates[0]));
        assert_eq!(order_update.order_id.to_string(), "927:69");
        assert!(!book.orders.contains_key(&PerplOrderKey::new(927, 69)));
        assert!(book.orders.contains_key(&PerplOrderKey::new(744, 69)));
    }

    #[test]
    fn order_event_kind_reads_remaining_lot_raw_and_settlement_failures() {
        let fill_fields = vec![
            ("accountId".to_string(), AvroValue::Long(25)),
            ("orderId".to_string(), AvroValue::Long(42)),
            ("priceRaw".to_string(), decimal_value(21_000)),
            ("price".to_string(), decimal_value(21_000)),
            ("filledLotRaw".to_string(), decimal_value(1)),
            ("filledLot".to_string(), decimal_value(1_000_000)),
            (
                "remainingLotRaw".to_string(),
                AvroValue::Union(1, Box::new(decimal_value(12_345))),
            ),
        ];
        let fill = order_event_kind(
            &[(
                "payload".to_string(),
                AvroValue::Union(5, Box::new(AvroValue::Record(fill_fields))),
            )],
            3,
        )
        .unwrap()
        .unwrap();
        match fill {
            PerplRawEventKind::MakerOrderFilled { remaining_lot, .. } => {
                assert_eq!(remaining_lot, Some(12.345));
            }
            other => panic!("expected MakerOrderFilled, got {other:?}"),
        }

        let remaining_lock = order_event_kind(
            &[(
                "payload".to_string(),
                AvroValue::Union(
                    7,
                    Box::new(AvroValue::Record(vec![
                        (
                            "reason".to_string(),
                            AvroValue::String("RemainingLockBeyondBalance".to_string()),
                        ),
                        ("accountId".to_string(), AvroValue::Long(25)),
                        ("orderId".to_string(), AvroValue::Long(42)),
                    ])),
                ),
            )],
            3,
        )
        .unwrap();
        assert!(remaining_lock.is_none());

        let failed = order_event_kind(
            &[(
                "payload".to_string(),
                AvroValue::Union(
                    10,
                    Box::new(AvroValue::Record(vec![
                        ("accountId".to_string(), AvroValue::Long(25)),
                        ("orderId".to_string(), AvroValue::Long(42)),
                    ])),
                ),
            )],
            3,
        )
        .unwrap()
        .unwrap();
        match failed {
            PerplRawEventKind::OrderCancelled {
                account_id,
                order_id,
            } => {
                assert_eq!(account_id, 25);
                assert_eq!(order_id, 42);
            }
            other => panic!("expected OrderCancelled, got {other:?}"),
        }
    }
}

#[cfg(test)]
#[path = "perpl/regressions.rs"]
mod regressions;
