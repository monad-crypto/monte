//! One market's resting book: the mutations an event makes to it, and the
//! live-feed updates each mutation produces.
//!
//! Split from the engine-facing venue so neither file runs long. Market
//! settings arrive as a parameter rather than living in the book, so editing
//! the config takes effect without rewriting a checkpoint.
use super::*;
use algo_mm_core::InstrumentId;
use algo_mm_engine::BookSnapshot;
use algo_mm_engine::{MarketDataUpdate, PerplMakerOrderFilledUpdate, PerplSourceEventType};
use algo_mm_feed::{FeedBookLevel, TradeUpdate};

impl PerplMarketState {
    /// Apply one normalized event to the resting book.
    pub(super) fn apply_normalized(&mut self, payload: &NormalizedPayload, event: &DecodedEvent) {
        match payload {
            NormalizedPayload::OrderPlaced(order) => self.insert_order(order, event),
            NormalizedPayload::OrderChanged(order) => self.change_order(order, event),
            NormalizedPayload::OrderCancelled {
                account_id,
                order_id,
                ..
            }
            | NormalizedPayload::AuthorityCancelled {
                account_id,
                order_id,
                ..
            }
            // The contract drops a maker whose settlement fails.
            | NormalizedPayload::MakerOrderSettlementFailed {
                account_id,
                order_id,
                ..
            } => self.remove_order(*account_id, *order_id),
            NormalizedPayload::ClearingOrder {
                reason,
                account_id,
                order_id,
                ..
            } if *reason != ClearingReason::RemainingLockBeyondBalance => {
                self.remove_order(*account_id, *order_id)
            }
            NormalizedPayload::MakerOrderFilled(fill) => self.fill_maker_order(fill, event),
            _ => {}
        }
    }

    pub(super) fn live_order_updates(
        &self,
        config: &MarketConfig,
        event: &DecodedEvent,
        payload: &NormalizedPayload,
    ) -> Result<Vec<MarketDataUpdate>> {
        match payload {
            NormalizedPayload::OrderPlaced(order) => {
                self.live_order_delta(config, event, order, PerplSourceEventType::OrderPlaced)
            }
            NormalizedPayload::OrderChanged(order) => {
                self.live_order_delta(config, event, order, PerplSourceEventType::OrderChanged)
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
                self.live_order_removal(
                    config,
                    event,
                    previous_order,
                    PerplSourceEventType::OrderCancelled,
                )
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
                    config,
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
                self.live_order_removal(
                    config,
                    event,
                    previous_order,
                    PerplSourceEventType::ClearingOrder,
                )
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
                    config,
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
                let price = scaled_biguint_to_f64(&order_before.price_raw, config.price_decimals)?;
                let trade_price = scaled_biguint_to_f64(&fill.price_raw, config.price_decimals)?;
                let filled_lot = scaled_biguint_to_f64(&fill.filled_lot_raw, config.size_decimals)?;
                let remaining_lot =
                    scaled_biguint_to_f64(&remaining_lot_raw, config.size_decimals)?;
                let previous_lot =
                    scaled_biguint_to_f64(&order_before.lot_raw, config.size_decimals)?;
                let qty_before = self.quantity_at(config, side, price)?;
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
                Ok(vec![MarketDataUpdate::perpl_maker_order_filled(
                    instrument_id(config),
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
                )])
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
        config: &MarketConfig,
        event: &DecodedEvent,
        order: &NormalizedOrder,
        source_event_type: PerplSourceEventType,
    ) -> Result<Vec<MarketDataUpdate>> {
        let order_qty_after = scaled_biguint_to_f64(&order.lot_raw, config.size_decimals)?;
        let previous_order = self.orders.get(&order.key()).filter(|previous| {
            previous.side != order.side || previous.price_raw != order.price_raw
        });
        let previous_order_price = previous_order
            .map(|order| scaled_biguint_to_f64(&order.price_raw, config.price_decimals))
            .transpose()?;
        let price = scaled_biguint_to_f64(&order.price_raw, config.price_decimals)?;
        let qty_before = self.quantity_at(config, order.side, price)?;
        let previous_same_location_lot = self
            .orders
            .get(&order.key())
            .filter(|previous| previous.side == order.side && previous.price_raw == order.price_raw)
            .map(|previous| scaled_biguint_to_f64(&previous.lot_raw, config.size_decimals))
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
        Ok(vec![MarketDataUpdate::perpl_order_update(
            instrument_id(config),
            source_event_type,
            update,
        )])
    }

    /// The book as it stands, for the live feed and for a market joining.
    /// A level's quantity is the sum of its orders, so it is not carried
    /// separately as the wire form carries it.
    pub(super) fn book_snapshot(
        &self,
        config: &MarketConfig,
        timestamp_ns: i64,
    ) -> Result<BookSnapshot> {
        let levels = |side| -> Result<Vec<FeedBookLevel>> {
            let mut orders: Vec<_> = self.orders.values().filter(|o| o.side == side).collect();
            orders.sort_by_key(|o| o.queue_sequence);
            let mut levels: BTreeMap<BigUint, FeedBookLevel> = BTreeMap::new();
            for order in orders {
                let price = scaled_biguint_to_f64(&order.price_raw, config.price_decimals)?;
                let quantity = scaled_biguint_to_f64(&order.lot_raw, config.size_decimals)?;
                let level = levels
                    .entry(order.price_raw.clone())
                    .or_insert_with(|| FeedBookLevel::new(price, Vec::new()));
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
        Ok(BookSnapshot::new(
            timestamp_from_i64(timestamp_ns)?,
            instrument_id(config),
            levels(BookSide::Buy)?,
            levels(BookSide::Sell)?,
        ))
    }

    fn quantity_at(&self, config: &MarketConfig, side: BookSide, price: f64) -> Result<f64> {
        self.orders
            .values()
            .filter(|order| order.side == side)
            .map(|order| {
                let order_price = scaled_biguint_to_f64(&order.price_raw, config.price_decimals)?;
                if order_price == price {
                    scaled_biguint_to_f64(&order.lot_raw, config.size_decimals)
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
        config: &MarketConfig,
        block_number: u64,
        live_event: Option<&DecodedEvent>,
    ) -> Result<Vec<MarketDataUpdate>> {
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
                    config,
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
        config: &MarketConfig,
        event: &DecodedEvent,
        order: &ActiveOrder,
        source_event_type: PerplSourceEventType,
    ) -> Result<Vec<MarketDataUpdate>> {
        let price = scaled_biguint_to_f64(&order.price_raw, config.price_decimals)?;
        let order_lot = scaled_biguint_to_f64(&order.lot_raw, config.size_decimals)?;
        let qty_before = self.quantity_at(config, order.side, price)?;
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
        Ok(vec![MarketDataUpdate::perpl_order_update(
            instrument_id(config),
            source_event_type,
            update,
        )])
    }

    pub(super) fn allocate_queue_sequence(&mut self) -> u64 {
        let sequence = self.next_queue_sequence;
        self.next_queue_sequence = self.next_queue_sequence.saturating_add(1);
        sequence
    }
}

pub(super) fn instrument_id(config: &MarketConfig) -> InstrumentId {
    InstrumentId::from(format!("PERPL.{}", config.symbol.to_ascii_uppercase()))
}
