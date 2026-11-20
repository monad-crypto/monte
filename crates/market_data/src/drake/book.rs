//! One market's resting book: how an event changes it, and the live updates
//! each change produces. Market settings arrive as a parameter rather than
//! living in the book, so editing the config needs no rebuild.
use super::*;
use algo_mm_core::InstrumentId;
use algo_mm_engine::{
    BookSnapshot, DrakeAddOrderUpdate, DrakeCancelOrderUpdate, DrakeChangeOrderUpdate,
    DrakeSourceEventType, DrakeTradeOrderUpdate, MarketDataUpdate,
};
use algo_mm_feed::OrderKeyedBook;
use algo_mm_feed::{FeedBookLevel, TradeUpdate};

impl DrakeMarketState {
    /// Apply one decoded event to the resting book.
    pub(super) fn apply(&mut self, config: &MarketConfig, event: &DecodedEvent) {
        match &event.payload {
            EventPayload::LimitOrderCreated(created) => self.insert_order(config, event, created),
            EventPayload::LimitOrderModified(modified) => {
                if !self.orders.contains_key(&modified.order_id) {
                    eprintln!(
                        "Drake LimitOrderModified for unknown order {} on {}",
                        modified.order_id, config.symbol
                    );
                }
                self.modify_order(event, modified);
            }
            EventPayload::OrderCancelled(cancelled) => {
                if !self.remove_order(cancelled.order_id) {
                    eprintln!(
                        "Drake OrderCancelled for unknown order {} on {}",
                        cancelled.order_id, config.symbol
                    );
                }
            }
            EventPayload::MakerOrderMatched(fill) => {
                if !self.orders.contains_key(&fill.order_id) {
                    eprintln!(
                        "Drake MakerOrderMatched for unknown order {} on {}",
                        fill.order_id, config.symbol
                    );
                }
                self.fill_order(event, fill);
            }
            EventPayload::OrderRejectedAndRemoved(rejected) => {
                if !self.remove_order(rejected.order_id) {
                    eprintln!(
                        "Drake OrderRejectedAndRemoved for unknown order {} on {}",
                        rejected.order_id, config.symbol
                    );
                }
            }
            EventPayload::OrderStateChanged(changed)
                if changed.new_state == TERMINAL_ORDER_STATE =>
            {
                if !self.remove_order(changed.order_id) {
                    eprintln!(
                        "Drake OrderStateChanged terminal removal for unknown order {} on {}",
                        changed.order_id, config.symbol
                    );
                }
            }
            EventPayload::TakerOrderExecuted(_)
            | EventPayload::TriggerOrderCreated(_)
            | EventPayload::OrderStateChanged(_)
            | EventPayload::OrderSkipped(_) => {}
        }
    }

    pub(super) fn live_event_updates(
        &self,
        config: &MarketConfig,
        event: &DecodedEvent,
    ) -> Result<Vec<MarketDataUpdate>> {
        match &event.payload {
            EventPayload::LimitOrderCreated(created) => {
                if created.posted_size_raw.is_zero() {
                    return Ok(Vec::new());
                }
                let Some(side) = created.side.known() else {
                    return Ok(Vec::new());
                };
                let size = scaled_biguint_to_f64(&created.posted_size_raw, &config.size_scale)?;
                let price = scaled_biguint_to_f64(&created.limit_price_raw, &config.price_scale)?;
                let qty_before = self.quantity_at(config, venue_side(side), price)?;
                let previous_order = self.orders.get(&created.order_id).filter(|previous| {
                    previous.side != venue_side(side)
                        || previous.price_raw != created.limit_price_raw
                });
                let previous_order_price = previous_order
                    .map(|previous| scaled_biguint_to_f64(&previous.price_raw, &config.price_scale))
                    .transpose()?;
                let previous_location =
                    previous_order.and_then(|_| previous_order_price.map(|price| (side, price)));
                let previous_same_location_size = self
                    .orders
                    .get(&created.order_id)
                    .filter(|previous| {
                        previous.side == venue_side(side)
                            && previous.price_raw == created.limit_price_raw
                    })
                    .map(|previous| scaled_biguint_to_f64(&previous.size_raw, &config.size_scale))
                    .transpose()?
                    .unwrap_or(0.0);
                let qty_after = (qty_before - previous_same_location_size + size).max(0.0);
                let order_book_update = order_book_update(
                    event.timestamp_ns,
                    side,
                    price,
                    qty_before,
                    qty_after,
                    created.order_id,
                    size,
                    previous_location,
                    blockchain_attrs_from_event(event),
                )?;
                Ok(vec![MarketDataUpdate::drake_add_order(
                    instrument_id(config),
                    DrakeAddOrderUpdate {
                        order_book_update,
                        order_id: created.order_id,
                        portfolio: Some(address_hex(&created.portfolio)),
                        side: core_side(side),
                        price_raw: created.limit_price_raw.to_string(),
                        price,
                        size_raw: created.posted_size_raw.to_string(),
                        size,
                    },
                )])
            }
            EventPayload::LimitOrderModified(modified) => {
                let Some(order) = self.orders.get(&modified.order_id) else {
                    return Ok(Vec::new());
                };
                let Some(side) = order.side.known() else {
                    return Ok(Vec::new());
                };
                let size =
                    scaled_biguint_to_f64(&modified.new_remaining_size_raw, &config.size_scale)?;
                let price =
                    scaled_biguint_to_f64(&modified.new_limit_price_raw, &config.price_scale)?;
                let previous_order_price = (order.price_raw != modified.new_limit_price_raw)
                    .then(|| scaled_biguint_to_f64(&order.price_raw, &config.price_scale))
                    .transpose()?;
                let qty_before = self.quantity_at(config, venue_side(side), price)?;
                let previous_same_location_size = (order.price_raw == modified.new_limit_price_raw)
                    .then(|| scaled_biguint_to_f64(&order.size_raw, &config.size_scale))
                    .transpose()?
                    .unwrap_or(0.0);
                let qty_after = (qty_before - previous_same_location_size + size).max(0.0);
                let previous_location =
                    previous_order_price.map(|previous_price| (side, previous_price));
                let order_book_update = order_book_update(
                    event.timestamp_ns,
                    side,
                    price,
                    qty_before,
                    qty_after,
                    modified.order_id,
                    size,
                    previous_location,
                    blockchain_attrs_from_event(event),
                )?;
                Ok(vec![MarketDataUpdate::drake_change_order(
                    instrument_id(config),
                    DrakeChangeOrderUpdate {
                        order_book_update,
                        order_id: modified.order_id,
                        portfolio: Some(address_hex(&order.portfolio)),
                        side: core_side(side),
                        price_raw: modified.new_limit_price_raw.to_string(),
                        price,
                        size_raw: modified.new_remaining_size_raw.to_string(),
                        size,
                    },
                )])
            }
            EventPayload::OrderCancelled(cancelled) => self.live_order_removal(
                config,
                event,
                cancelled.order_id,
                DrakeSourceEventType::OrderCancelled,
            ),
            EventPayload::OrderRejectedAndRemoved(rejected) => self.live_order_removal(
                config,
                event,
                rejected.order_id,
                DrakeSourceEventType::OrderRejectedAndRemoved,
            ),
            EventPayload::OrderStateChanged(changed)
                if changed.new_state == TERMINAL_ORDER_STATE =>
            {
                self.live_order_removal(
                    config,
                    event,
                    changed.order_id,
                    DrakeSourceEventType::OrderStateChanged,
                )
            }
            EventPayload::MakerOrderMatched(fill) => {
                let Some(order) = self.orders.get(&fill.order_id) else {
                    return Ok(Vec::new());
                };
                let remaining = if fill.size_raw >= order.size_raw {
                    BigUint::zero()
                } else {
                    &order.size_raw - &fill.size_raw
                };
                let remaining_size = scaled_biguint_to_f64(&remaining, &config.size_scale)?;
                let fill_size = scaled_biguint_to_f64(&fill.size_raw, &config.size_scale)?;
                let maker_side = order.side.known().expect("active orders have known sides");
                let book_price = scaled_biguint_to_f64(&order.price_raw, &config.price_scale)?;
                let trade_price = scaled_biguint_to_f64(&fill.price_raw, &config.price_scale)?;
                let previous_size = scaled_biguint_to_f64(&order.size_raw, &config.size_scale)?;
                let qty_before = self.quantity_at(config, order.side, book_price)?;
                let qty_after = (qty_before - previous_size + remaining_size).max(0.0);
                let order_book_update = order_book_update(
                    event.timestamp_ns,
                    maker_side,
                    book_price,
                    qty_before,
                    qty_after,
                    fill.order_id,
                    remaining_size,
                    None,
                    blockchain_attrs_from_event(event),
                )?;
                Ok(vec![MarketDataUpdate::drake_maker_order_matched(
                    instrument_id(config),
                    DrakeTradeOrderUpdate {
                        order_book_update,
                        trade_update: TradeUpdate::new(
                            timestamp_from_i64(event.timestamp_ns)?,
                            core_side(maker_side.opposite()),
                            trade_price,
                            fill_size,
                        ),
                        order_id: fill.order_id,
                        portfolio: Some(address_hex(&fill.portfolio)),
                        maker_side: core_side(maker_side),
                        taker_side: core_side(maker_side.opposite()),
                        price_raw: fill.price_raw.to_string(),
                        price: trade_price,
                        filled_size_raw: fill.size_raw.to_string(),
                        filled_size: fill_size,
                        remaining_size_raw: Some(remaining.to_string()),
                        remaining_size: Some(remaining_size),
                    },
                )])
            }
            EventPayload::TriggerOrderCreated(_)
            | EventPayload::TakerOrderExecuted(_)
            | EventPayload::OrderStateChanged(_)
            | EventPayload::OrderSkipped(_) => Ok(Vec::new()),
        }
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
            // Gather each level's orders before building it: a level holds
            // its orders in a shared slice, which one `push` at a time
            // rebuilds per order.
            let mut levels: BTreeMap<BigUint, (f64, Vec<algo_mm_feed::BookOrder>)> =
                BTreeMap::new();
            for order in orders {
                let price = scaled_biguint_to_f64(&order.price_raw, &config.price_scale)?;
                let quantity = scaled_biguint_to_f64(&order.size_raw, &config.size_scale)?;
                let level = levels
                    .entry(order.price_raw.clone())
                    .or_insert_with(|| (price, Vec::new()));
                level.1.push(algo_mm_feed::BookOrder {
                    order_id: Some(order.order_id.to_string().into()),
                    quantity,
                    queue_sequence: Some(order.queue_sequence),
                });
            }
            let mut levels: Vec<_> = levels
                .into_values()
                .map(|(price, orders)| FeedBookLevel::new(price, orders))
                .collect();
            if side == Side::Buy {
                levels.reverse();
            }
            Ok(levels)
        };
        Ok(BookSnapshot::new(
            timestamp_from_i64(timestamp_ns)?,
            instrument_id(config),
            levels(Side::Buy)?,
            levels(Side::Sell)?,
        ))
    }

    fn quantity_at(&self, config: &MarketConfig, side: Side, price: f64) -> Result<f64> {
        self.orders
            .values()
            .filter(|order| order.side == side)
            .map(|order| {
                let order_price = scaled_biguint_to_f64(&order.price_raw, &config.price_scale)?;
                if order_price == price {
                    scaled_biguint_to_f64(&order.size_raw, &config.size_scale)
                } else {
                    Ok(0.0)
                }
            })
            .sum()
    }

    pub(super) fn insert_order(
        &mut self,
        config: &MarketConfig,
        event: &DecodedEvent,
        order: &LimitOrderCreated,
    ) {
        let Some(side) = order.side.known() else {
            eprintln!(
                "Drake skipping order {} with unknown side {} on {}",
                order.order_id,
                order.side.label(),
                config.symbol
            );
            return;
        };
        if order.posted_size_raw.is_zero() {
            self.orders.remove(&order.order_id);
            return;
        }
        let queue_sequence = self.allocate_queue_sequence();
        self.orders.insert(
            order.order_id,
            ActiveOrder {
                order_id: order.order_id,
                portfolio: order.portfolio,
                side: match side {
                    KnownSide::Buy => Side::Buy,
                    KnownSide::Sell => Side::Sell,
                },
                price_raw: order.limit_price_raw.clone(),
                size_raw: order.posted_size_raw.clone(),
                reduce_only: order.reduce_only,
                queue_sequence,
                last_block_number: event.block_number,
                last_transaction_hash: event.transaction_hash,
                last_log_index: event.log_index,
                last_timestamp_ns: event.timestamp_ns,
            },
        );
    }

    pub(super) fn modify_order(&mut self, event: &DecodedEvent, modified: &LimitOrderModified) {
        let mut should_remove = false;
        let next_sequence = self.next_queue_sequence;
        if let Some(order) = self.orders.get_mut(&modified.order_id) {
            if order.price_raw != modified.new_limit_price_raw {
                order.queue_sequence = next_sequence;
                self.next_queue_sequence = self.next_queue_sequence.saturating_add(1);
            }
            order.price_raw = modified.new_limit_price_raw.clone();
            order.size_raw = modified.new_remaining_size_raw.clone();
            order.last_block_number = event.block_number;
            order.last_transaction_hash = event.transaction_hash;
            order.last_log_index = event.log_index;
            order.last_timestamp_ns = event.timestamp_ns;
            should_remove = order.size_raw.is_zero();
        }
        if should_remove {
            self.orders.remove(&modified.order_id);
        }
    }

    pub(super) fn fill_order(&mut self, event: &DecodedEvent, fill: &MakerOrderMatched) {
        let mut should_remove = false;
        if let Some(order) = self.orders.get_mut(&fill.order_id) {
            if fill.size_raw >= order.size_raw {
                should_remove = true;
            } else {
                order.size_raw -= &fill.size_raw;
                order.last_block_number = event.block_number;
                order.last_transaction_hash = event.transaction_hash;
                order.last_log_index = event.log_index;
                order.last_timestamp_ns = event.timestamp_ns;
            }
        }
        if should_remove {
            self.orders.remove(&fill.order_id);
        }
    }

    pub(super) fn remove_order(&mut self, order_id: u64) -> bool {
        self.orders.remove(&order_id).is_some()
    }

    /// Insert orders read from the chain, as of `block_number`.
    pub(super) fn seed_orders(
        &mut self,
        orders: Vec<HistoricalBookOrder>,
        block_number: u64,
        timestamp_ns: i64,
    ) -> usize {
        let mut inserted = 0;
        for order in orders {
            if order.size_raw.is_zero() {
                continue;
            }
            let queue_sequence = self.allocate_queue_sequence();
            self.orders.insert(
                order.order_id,
                ActiveOrder {
                    order_id: order.order_id,
                    portfolio: order.portfolio,
                    side: match order.side {
                        KnownSide::Buy => Side::Buy,
                        KnownSide::Sell => Side::Sell,
                    },
                    price_raw: order.price_raw,
                    size_raw: order.size_raw,
                    reduce_only: false,
                    queue_sequence,
                    last_block_number: block_number,
                    last_transaction_hash: [0u8; 32],
                    last_log_index: 0,
                    last_timestamp_ns: timestamp_ns,
                },
            );
            inserted += 1;
        }
        inserted
    }

    fn live_order_removal(
        &self,
        config: &MarketConfig,
        event: &DecodedEvent,
        order_id: u64,
        source_event_type: DrakeSourceEventType,
    ) -> Result<Vec<MarketDataUpdate>> {
        let Some(order) = self.orders.get(&order_id) else {
            return Ok(Vec::new());
        };
        let Some(side) = order.side.known() else {
            return Ok(Vec::new());
        };
        let price = scaled_biguint_to_f64(&order.price_raw, &config.price_scale)?;
        let order_size = scaled_biguint_to_f64(&order.size_raw, &config.size_scale)?;
        let qty_before = self.quantity_at(config, order.side, price)?;
        let qty_after = (qty_before - order_size).max(0.0);
        let order_book_update = order_book_update(
            event.timestamp_ns,
            side,
            price,
            qty_before,
            qty_after,
            order_id,
            0.0,
            None,
            blockchain_attrs_from_event(event),
        )?;
        Ok(vec![MarketDataUpdate::drake_cancel_order(
            instrument_id(config),
            source_event_type,
            DrakeCancelOrderUpdate {
                order_book_update,
                order_id,
                portfolio: Some(address_hex(&order.portfolio)),
                side: core_side(side),
                price_raw: order.price_raw.to_string(),
                price,
                size_raw: order.size_raw.to_string(),
                size: order_size,
            },
        )])
    }

    pub(super) fn allocate_queue_sequence(&mut self) -> u64 {
        let sequence = self.next_queue_sequence;
        self.next_queue_sequence = self.next_queue_sequence.saturating_add(1);
        sequence
    }
}

pub(super) fn instrument_id(config: &MarketConfig) -> InstrumentId {
    InstrumentId::from(format!("DRAKE.{}", config.symbol.to_ascii_uppercase()))
}

/// One market's book with the settings that price it, for removing the
/// orders an event's updates prove stale. See `crate::stale_orders`.
pub(super) struct DrakeBook<'a> {
    pub(super) market: &'a mut DrakeMarketState,
    pub(super) config: &'a MarketConfig,
}

impl OrderKeyedBook for DrakeBook<'_> {
    type OrderKey = u64;

    fn resting_orders(&self) -> impl Iterator<Item = (&u64, algo_mm_core::Side, f64)> {
        self.market.orders.iter().filter_map(|(id, order)| {
            let side = core_side(order.side.known()?);
            let price = scaled_biguint_to_f64(&order.price_raw, &self.config.price_scale).ok()?;
            Some((id, side, price))
        })
    }

    fn remove_stale_order(&mut self, key: &u64) {
        self.market.orders.remove(key);
    }
}

#[cfg(test)]
mod stale_order_tests {
    use super::*;
    use crate::stale_orders::remove_stale_orders;

    fn order(order_id: u64, side: Side, price_raw: u64) -> ActiveOrder {
        ActiveOrder {
            order_id,
            portfolio: [0; 20],
            side,
            price_raw: BigUint::from(price_raw),
            size_raw: BigUint::from(1_000u64),
            reduce_only: false,
            queue_sequence: order_id,
            last_block_number: 1,
            last_transaction_hash: [0; 32],
            last_log_index: 0,
            last_timestamp_ns: 0,
        }
    }

    /// A trade proves a bid above its price stale, priced by the market's own
    /// scale as its updates are; the bid at the trade price stays.
    #[test]
    fn a_trade_drops_the_stale_bids_it_crosses_from_the_book() {
        let config = MarketConfig {
            id: 1,
            symbol: "BTCUSD".to_owned(),
            order_book_address: [0; 20],
            price_scale: Scale {
                numerator: BigUint::from(1u64),
                denominator: BigUint::from(100u64),
            },
            size_scale: Scale {
                numerator: BigUint::from(1u64),
                denominator: BigUint::from(1_000u64),
            },
            definition: None,
        };
        let mut market = DrakeMarketState::new(1);
        for order in [
            order(1, Side::Buy, 10_100),
            order(2, Side::Buy, 10_000),
            order(3, Side::Sell, 10_200),
        ] {
            market.orders.insert(order.order_id, order);
        }
        let price = scaled_biguint_to_f64(&BigUint::from(10_000u64), &config.price_scale).unwrap();
        let trade = MarketDataUpdate::trade_update(
            "DRAKE.BTCUSD",
            TradeUpdate::new(1, algo_mm_core::Side::Sell, price, 1.0),
        );

        let removed = remove_stale_orders(
            &mut DrakeBook {
                market: &mut market,
                config: &config,
            },
            "DRAKE.BTCUSD",
            &[trade],
        );

        assert_eq!(removed, 1);
        let mut resting: Vec<u64> = market.orders.keys().copied().collect();
        resting.sort();
        assert_eq!(resting, [2, 3]);
    }
}
