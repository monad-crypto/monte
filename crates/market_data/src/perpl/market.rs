use super::*;
use crate::live_publish::live_updates_from_market_data_updates;
use algo_mm_core::{InstrumentId, Side as CoreSide, Timestamp};
use algo_mm_engine::{MarketDataUpdate, PerplMakerOrderFilledUpdate, PerplSourceEventType};
use algo_mm_feed::{BlockchainAttrs, BookUpdate, OrderBookUpdate, TradeUpdate};

pub(super) fn order_change_book_attrs(
    markets: &HashMap<u64, MarketRuntime>,
    request: &OrderRequest,
    order_id: u64,
) -> Option<(OrderType, BookSide)> {
    if let Some(side) = request.order_type.side() {
        return Some((request.order_type, side));
    }
    if request.order_type != OrderType::Change {
        return None;
    }
    let market = markets.get(&request.perp_id)?;
    let key = OrderKey::new(request.account_id, order_id);
    if let Some(order) = market.orders.get(&key) {
        return Some((order.order_type, order.side));
    }
    market
        .expired_orders
        .get(&key)
        .map(|attrs| (attrs.order_type, attrs.side))
}

pub(super) struct MarketRuntime {
    pub(super) config: MarketConfig,
    pub(super) publisher: BestEffortNatsPublisher,
    pub(super) publisher_session_id: String,
    pub(super) live_sequence_number: i64,
    pub(super) orders: HashMap<OrderKey, ActiveOrder>,
    pub(super) expired_orders: HashMap<OrderKey, ExpiredOrderAttrs>,
    pub(super) next_queue_sequence: u64,
    pub(super) last_snapshot_minute_ns: Option<i64>,
    pub(super) last_position: Option<PersistedPosition>,
    pub(super) event_writer: RotatingAvroWriter,
    pub(super) snapshot_writer: RotatingAvroWriter,
}

impl MarketRuntime {
    pub(super) fn next_snapshot_boundary(&mut self, target_minute_ns: i64) -> bool {
        let next = self
            .last_snapshot_minute_ns
            .unwrap_or(target_minute_ns - MINUTE_NS)
            + MINUTE_NS;
        if next <= target_minute_ns {
            self.last_snapshot_minute_ns = Some(next);
            return true;
        }
        false
    }

    pub(super) fn publish_live_snapshot(&mut self, snapshot_time_ns: i64) {
        match self.live_snapshot_update() {
            Ok(update) => self.publish_live_updates(
                snapshot_time_ns,
                live_received_timestamp_ns(snapshot_time_ns),
                vec![update],
            ),
            Err(error) => eprintln!(
                "failed to build Perpl live market-data snapshot for {}: {error:#}",
                self.config.symbol
            ),
        }
    }

    pub(super) fn publish_live_updates(
        &mut self,
        timestamp_ns: i64,
        received_timestamp_ns: i64,
        updates: Vec<LiveMarketDataUpdate>,
    ) {
        let sequence_number = self.live_sequence_number;
        self.live_sequence_number += 1;
        let meta = LiveEnvelopeMeta::new(
            "PERPL",
            self.config.symbol.clone(),
            sequence_number,
            &self.publisher_session_id,
            timestamp_ns,
            received_timestamp_ns,
        )
        .with_market_type("perp");
        self.publisher.publish_envelope(meta, updates);
    }

    pub(super) fn live_order_updates(
        &self,
        event: &DecodedEvent,
        payload: &NormalizedPayload,
    ) -> Result<Vec<LiveMarketDataUpdate>> {
        match payload {
            NormalizedPayload::OrderPlaced(order) => {
                self.live_order_delta(event, order, PerplSourceEventType::OrderPlaced)
            }
            NormalizedPayload::OrderChanged(order) => {
                self.live_order_delta(event, order, PerplSourceEventType::OrderChanged)
            }
            NormalizedPayload::OrderCancelled {
                account_id,
                order_id,
                ..
            } => {
                let previous_order = self.orders.get(&OrderKey::new(*account_id, *order_id));
                let Some(previous_order) = previous_order else {
                    return Ok(Vec::new());
                };
                self.live_order_removal(event, previous_order, PerplSourceEventType::OrderCancelled)
            }
            NormalizedPayload::AuthorityCancelled {
                account_id,
                order_id,
                ..
            } => {
                let previous_order = self.orders.get(&OrderKey::new(*account_id, *order_id));
                let Some(previous_order) = previous_order else {
                    return Ok(Vec::new());
                };
                self.live_order_removal(
                    event,
                    previous_order,
                    PerplSourceEventType::OrderCancelledByAuthority,
                )
            }
            NormalizedPayload::ClearingOrder {
                reason: ClearingReason::RemainingLockBeyondBalance,
                ..
            } => Ok(Vec::new()),
            NormalizedPayload::ClearingOrder {
                account_id,
                order_id,
                ..
            } => {
                let previous_order = self.orders.get(&OrderKey::new(*account_id, *order_id));
                let Some(previous_order) = previous_order else {
                    return Ok(Vec::new());
                };
                self.live_order_removal(event, previous_order, PerplSourceEventType::ClearingOrder)
            }
            NormalizedPayload::MakerOrderSettlementFailed {
                account_id,
                order_id,
                ..
            } => {
                let previous_order = self.orders.get(&OrderKey::new(*account_id, *order_id));
                let Some(previous_order) = previous_order else {
                    return Ok(Vec::new());
                };
                self.live_order_removal(
                    event,
                    previous_order,
                    PerplSourceEventType::MakerOrderSettlementFailed,
                )
            }
            NormalizedPayload::MakerOrderFilled(fill) => {
                let key = OrderKey::new(fill.account_id, fill.order_id);
                let Some(order_before) = self.orders.get(&key) else {
                    return Ok(Vec::new());
                };
                let remaining_lot_raw = fill.remaining_lot_raw.clone().unwrap_or_else(|| {
                    if fill.filled_lot_raw >= order_before.lot_raw {
                        BigUint::zero()
                    } else {
                        &order_before.lot_raw - &fill.filled_lot_raw
                    }
                });
                let side = order_before.side;
                let price =
                    scaled_biguint_to_f64(&order_before.price_raw, self.config.price_decimals)?;
                let trade_price =
                    scaled_biguint_to_f64(&fill.price_raw, self.config.price_decimals)?;
                let filled_lot =
                    scaled_biguint_to_f64(&fill.filled_lot_raw, self.config.size_decimals)?;
                let remaining_lot =
                    scaled_biguint_to_f64(&remaining_lot_raw, self.config.size_decimals)?;
                let previous_lot =
                    scaled_biguint_to_f64(&order_before.lot_raw, self.config.size_decimals)?;
                let qty_before = self.quantity_at(side, price)?;
                let qty_after = (qty_before - previous_lot + remaining_lot).max(0.0);
                let mut order_book_update = order_book_update(
                    event.timestamp_ns,
                    side,
                    price,
                    qty_before,
                    qty_after,
                    perpl_order_id(fill.account_id, fill.order_id),
                    remaining_lot,
                    None,
                    blockchain_attrs_from_event(event),
                )?;
                order_book_update.queue_sequence = Some(order_before.queue_sequence);
                Ok(live_updates_from_market_data_updates(vec![
                    MarketDataUpdate::perpl_maker_order_filled(
                        self.instrument_id(),
                        PerplMakerOrderFilledUpdate {
                            order_book_update,
                            trade_update: TradeUpdate::new(
                                timestamp_from_i64(event.timestamp_ns)?,
                                opposite_core_side(side),
                                trade_price,
                                filled_lot,
                            ),
                            order_id: fill.order_id,
                            account_id: fill.account_id,
                            maker_side: core_side(side),
                            taker_side: opposite_core_side(side),
                            price_raw: fill.price_raw.to_string(),
                            price: trade_price,
                            filled_lot_raw: fill.filled_lot_raw.to_string(),
                            filled_lot,
                            remaining_lot: Some(remaining_lot),
                        },
                    ),
                ]))
            }
            NormalizedPayload::OrderExpired { .. }
            | NormalizedPayload::OrderRequest(_)
            | NormalizedPayload::TakerOrderFilled(_)
            | NormalizedPayload::OrderPostFailed { .. }
            | NormalizedPayload::UnableToCancelOrder { .. }
            | NormalizedPayload::OrderBatchCompleted(_)
            | NormalizedPayload::PositionClosed(_) => Ok(Vec::new()),
        }
    }

    pub(super) fn live_order_delta(
        &self,
        event: &DecodedEvent,
        order: &NormalizedOrder,
        source_event_type: PerplSourceEventType,
    ) -> Result<Vec<LiveMarketDataUpdate>> {
        let order_qty_after = scaled_biguint_to_f64(&order.lot_raw, self.config.size_decimals)?;
        let previous_order = self.orders.get(&order.key()).filter(|previous| {
            previous.side != order.side || previous.price_raw != order.price_raw
        });
        let previous_order_price = previous_order
            .map(|order| scaled_biguint_to_f64(&order.price_raw, self.config.price_decimals))
            .transpose()?;
        let price = scaled_biguint_to_f64(&order.price_raw, self.config.price_decimals)?;
        let qty_before = self.quantity_at(order.side, price)?;
        let previous_same_location_lot = self
            .orders
            .get(&order.key())
            .filter(|previous| previous.side == order.side && previous.price_raw == order.price_raw)
            .map(|previous| scaled_biguint_to_f64(&previous.lot_raw, self.config.size_decimals))
            .transpose()?
            .unwrap_or(0.0);
        let qty_after = (qty_before - previous_same_location_lot + order_qty_after).max(0.0);
        let previous_location = previous_order
            .and_then(|previous| previous_order_price.map(|price| (previous.side, price)));
        let mut update = order_book_update(
            event.timestamp_ns,
            order.side,
            price,
            qty_before,
            qty_after,
            perpl_order_id(order.account_id, order.order_id),
            order_qty_after,
            previous_location,
            blockchain_attrs_from_event(event),
        )?;
        update.queue_sequence = Some(match self.orders.get(&order.key()) {
            Some(previous)
                if previous.price_raw == order.price_raw && order.lot_raw <= previous.lot_raw =>
            {
                previous.queue_sequence
            }
            _ => self.next_queue_sequence,
        });
        Ok(live_updates_from_market_data_updates(vec![
            MarketDataUpdate::perpl_order_update(self.instrument_id(), source_event_type, update),
        ]))
    }

    pub(super) fn live_snapshot_update(&self) -> Result<LiveMarketDataUpdate> {
        let levels = |side| -> Result<Vec<LiveBookLevel>> {
            let mut orders: Vec<_> = self.orders.values().filter(|o| o.side == side).collect();
            orders.sort_by_key(|o| o.queue_sequence);
            let mut levels: BTreeMap<BigUint, LiveBookLevel> = BTreeMap::new();
            for order in orders {
                let price = scaled_biguint_to_f64(&order.price_raw, self.config.price_decimals)?;
                let quantity = scaled_biguint_to_f64(&order.lot_raw, self.config.size_decimals)?;
                let level = levels
                    .entry(order.price_raw.clone())
                    .or_insert_with(|| LiveBookLevel::new(price, 0.0));
                level.quantity += quantity;
                level.orders.push(algo_mm_feed::BookOrder {
                    order_id: Some(perpl_order_id(order.account_id, order.order_id).into()),
                    quantity,
                    queue_sequence: Some(order.queue_sequence),
                });
            }
            let mut levels: Vec<_> = levels.into_values().collect();
            if side == BookSide::Buy {
                levels.reverse();
            }
            Ok(levels)
        };
        Ok(LiveMarketDataUpdate::BookSnapshot {
            bids: levels(BookSide::Buy)?,
            asks: levels(BookSide::Sell)?,
        })
    }

    fn quantity_at(&self, side: BookSide, price: f64) -> Result<f64> {
        self.orders
            .values()
            .filter(|order| order.side == side)
            .map(|order| {
                let order_price =
                    scaled_biguint_to_f64(&order.price_raw, self.config.price_decimals)?;
                if order_price == price {
                    scaled_biguint_to_f64(&order.lot_raw, self.config.size_decimals)
                } else {
                    Ok(0.0)
                }
            })
            .sum()
    }

    pub(super) fn insert_order(&mut self, order: &NormalizedOrder, event: &DecodedEvent) {
        let queue_sequence = self.allocate_queue_sequence();
        self.expired_orders.remove(&order.key());
        self.orders.insert(
            order.key(),
            ActiveOrder {
                order_id: order.order_id,
                account_id: order.account_id,
                order_type: order.order_type,
                side: order.side,
                price_raw: order.price_raw.clone(),
                lot_raw: order.lot_raw.clone(),
                expiry_block: order.expiry_block,
                queue_sequence,
                last_block_number: event.block_number,
                last_transaction_hash: event.transaction_hash,
                last_log_index: event.log_index,
                last_timestamp_ns: event.timestamp_ns,
            },
        );
    }

    pub(super) fn change_order(&mut self, order: &NormalizedOrder, event: &DecodedEvent) {
        let key = order.key();
        let queue_sequence = match self.orders.get(&key) {
            Some(active)
                if active.price_raw == order.price_raw && order.lot_raw <= active.lot_raw =>
            {
                active.queue_sequence
            }
            _ => self.allocate_queue_sequence(),
        };
        self.expired_orders.remove(&key);
        let active = self.orders.entry(key).or_insert_with(|| ActiveOrder {
            order_id: order.order_id,
            account_id: order.account_id,
            order_type: order.order_type,
            side: order.side,
            price_raw: order.price_raw.clone(),
            lot_raw: BigUint::zero(),
            expiry_block: order.expiry_block,
            queue_sequence,
            last_block_number: event.block_number,
            last_transaction_hash: event.transaction_hash,
            last_log_index: event.log_index,
            last_timestamp_ns: event.timestamp_ns,
        });
        active.queue_sequence = queue_sequence;
        active.account_id = order.account_id;
        active.order_type = order.order_type;
        active.side = order.side;
        active.price_raw = order.price_raw.clone();
        active.lot_raw = order.lot_raw.clone();
        active.expiry_block = order.expiry_block;
        active.last_block_number = event.block_number;
        active.last_transaction_hash = event.transaction_hash;
        active.last_log_index = event.log_index;
        active.last_timestamp_ns = event.timestamp_ns;
        if active.lot_raw.is_zero() {
            self.orders.remove(&key);
        }
    }

    pub(super) fn fill_maker_order(&mut self, fill: &NormalizedMakerFill, event: &DecodedEvent) {
        let mut remove_order = false;
        let key = OrderKey::new(fill.account_id, fill.order_id);
        if let Some(order) = self.orders.get_mut(&key) {
            if let Some(remaining_lot) = &fill.remaining_lot_raw {
                if remaining_lot.is_zero() {
                    remove_order = true;
                } else {
                    order.lot_raw = remaining_lot.clone();
                    order.last_block_number = event.block_number;
                    order.last_transaction_hash = event.transaction_hash;
                    order.last_log_index = event.log_index;
                    order.last_timestamp_ns = event.timestamp_ns;
                }
            } else if fill.filled_lot_raw >= order.lot_raw {
                remove_order = true;
            } else {
                order.lot_raw -= &fill.filled_lot_raw;
                order.last_block_number = event.block_number;
                order.last_transaction_hash = event.transaction_hash;
                order.last_log_index = event.log_index;
                order.last_timestamp_ns = event.timestamp_ns;
            }
        }
        if remove_order {
            self.orders.remove(&key);
        }
    }

    pub(super) fn remove_order(&mut self, account_id: u64, order_id: u64) {
        self.orders.remove(&OrderKey::new(account_id, order_id));
        self.expired_orders
            .remove(&OrderKey::new(account_id, order_id));
    }

    /// Passing `live_event` builds the removal updates for the live bus; the
    /// catch-up and checkpoint paths prune without publishing and pass `None`.
    pub(super) fn prune_expired_orders_before(
        &mut self,
        block_number: u64,
        live_event: Option<&DecodedEvent>,
    ) -> Result<Vec<LiveMarketDataUpdate>> {
        let mut keys: Vec<_> = self
            .orders
            .values()
            .filter(|order| order.expires_before(block_number))
            .map(|order| order.key())
            .collect();
        keys.sort_by_key(|key| (key.account_id, key.order_id));
        let mut updates = Vec::new();
        for key in keys {
            if let Some(event) = live_event {
                let order = self.orders.get(&key).expect("collected order");
                updates.extend(self.live_order_removal(
                    event,
                    order,
                    PerplSourceEventType::OrderExpired,
                )?);
            }
            let order = self.orders.remove(&key).expect("collected order");
            self.expired_orders.insert(
                key,
                ExpiredOrderAttrs {
                    order_type: order.order_type,
                    side: order.side,
                },
            );
        }
        Ok(updates)
    }

    pub(super) fn live_order_removal(
        &self,
        event: &DecodedEvent,
        order: &ActiveOrder,
        source_event_type: PerplSourceEventType,
    ) -> Result<Vec<LiveMarketDataUpdate>> {
        let price = scaled_biguint_to_f64(&order.price_raw, self.config.price_decimals)?;
        let order_lot = scaled_biguint_to_f64(&order.lot_raw, self.config.size_decimals)?;
        let qty_before = self.quantity_at(order.side, price)?;
        let qty_after = (qty_before - order_lot).max(0.0);
        let update = order_book_update(
            event.timestamp_ns,
            order.side,
            price,
            qty_before,
            qty_after,
            perpl_order_id(order.account_id, order.order_id),
            0.0,
            None,
            blockchain_attrs_from_event(event),
        )?;
        Ok(live_updates_from_market_data_updates(vec![
            MarketDataUpdate::perpl_order_update(self.instrument_id(), source_event_type, update),
        ]))
    }

    pub(super) fn allocate_queue_sequence(&mut self) -> u64 {
        let sequence = self.next_queue_sequence;
        self.next_queue_sequence = self.next_queue_sequence.saturating_add(1);
        sequence
    }

    fn instrument_id(&self) -> InstrumentId {
        InstrumentId::from(format!("PERPL.{}", self.config.symbol.to_ascii_uppercase()))
    }
}

fn order_book_update(
    timestamp_ns: i64,
    side: BookSide,
    price: f64,
    qty_before: f64,
    qty_after: f64,
    order_id: String,
    order_qty_after: f64,
    previous_location: Option<(BookSide, f64)>,
    attrs: BlockchainAttrs,
) -> Result<OrderBookUpdate> {
    let mut update = OrderBookUpdate::new(
        BookUpdate::new(
            timestamp_from_i64(timestamp_ns)?,
            core_side(side),
            price,
            qty_before,
            qty_after,
        ),
        order_id,
        order_qty_after,
    )
    .with_blockchain_attrs(attrs);
    if let Some((previous_side, previous_price)) = previous_location {
        update = update.with_previous_order_location(core_side(previous_side), previous_price);
    }
    Ok(update)
}

fn timestamp_from_i64(timestamp_ns: i64) -> Result<Timestamp> {
    Timestamp::try_from(timestamp_ns).context("market-data timestamp is negative")
}

fn live_received_timestamp_ns(fallback: i64) -> i64 {
    Utc::now().timestamp_nanos_opt().unwrap_or(fallback)
}

fn blockchain_attrs_from_event(event: &DecodedEvent) -> BlockchainAttrs {
    BlockchainAttrs::new(event.block_number, event.transaction_index, event.log_index)
        .with_transaction_hash(hash_hex(&event.transaction_hash))
}

fn core_side(side: BookSide) -> CoreSide {
    match side {
        BookSide::Buy => CoreSide::Buy,
        BookSide::Sell => CoreSide::Sell,
    }
}

fn opposite_core_side(side: BookSide) -> CoreSide {
    match side {
        BookSide::Buy => CoreSide::Sell,
        BookSide::Sell => CoreSide::Buy,
    }
}
