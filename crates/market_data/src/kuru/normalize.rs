use algo_mm_core::{InstrumentId, Side, Timestamp};
use algo_mm_engine::{
    BookSnapshot, ChangeOrderUpdate, GenericSourceEventType, KuruAddOrderUpdate,
    KuruCancelOrderUpdate, KuruSourceEventType, KuruTradeOrderUpdate, MarketDataUpdate,
    MarketDataUpdatePayload, MarketUpdateHeader, OrderUpdate, SourceEventType,
};
use algo_mm_feed::{
    BlockchainAttrs, BookOrder, BookUpdate, FeedBookLevel, OrderBookUpdate, TradeUpdate,
};
use anyhow::{Context, Result};
use std::collections::BTreeMap;

#[derive(Clone, Debug)]
pub(crate) enum KuruBookEventKind {
    Snapshot { orders: Vec<KuruRestingOrder> },
    Incremental { action: KuruIncrementalAction },
}

#[derive(Clone, Debug)]
pub(crate) enum KuruIncrementalAction {
    OrderCreated(KuruOrderCreatedAction),
    OrderCanceled(KuruOrderCanceledAction),
    Trade(KuruTradeAction),
}

#[derive(Clone, Debug)]
pub(crate) struct KuruOrderCreatedAction {
    pub(crate) source_event_type: KuruSourceEventType,
    pub(crate) resting_order: KuruRestingOrder,
    pub(crate) owner: String,
    pub(crate) price_raw: i64,
    pub(crate) size_raw: String,
    pub(crate) flipped_id: i64,
    pub(crate) flipped_price_raw: i64,
    pub(crate) flipped_price: f64,
}

#[derive(Clone, Debug)]
pub(crate) struct KuruOrderCanceledAction {
    pub(crate) order_id: i64,
    pub(crate) owner: String,
    pub(crate) side: Side,
    pub(crate) price_raw: i64,
    pub(crate) price: f64,
    pub(crate) size_raw: String,
    pub(crate) size: f64,
}

#[derive(Clone, Debug)]
pub(crate) struct KuruTradeAction {
    pub(crate) order_id: i64,
    pub(crate) taker_side: Side,
    pub(crate) price: f64,
    pub(crate) maker: String,
    pub(crate) taker: String,
    pub(crate) price_raw: String,
    pub(crate) filled_size_raw: String,
    pub(crate) filled_size: f64,
    pub(crate) remaining_size_raw: String,
    pub(crate) remaining_size: f64,
    pub(crate) notional: f64,
}

#[derive(Clone, Debug)]
pub(crate) struct KuruRestingOrder {
    pub(crate) order_id: i64,
    pub(crate) side: Side,
    pub(crate) price: f64,
    pub(crate) size: f64,
}

#[derive(Default)]
pub(crate) struct KuruBookState {
    orders: BTreeMap<i64, KuruRestingOrder>,
}

impl KuruBookState {
    pub(crate) fn from_orders(orders: impl IntoIterator<Item = KuruRestingOrder>) -> Self {
        Self {
            orders: orders
                .into_iter()
                .map(|order| (order.order_id, order))
                .collect(),
        }
    }

    #[cfg(test)]
    pub(crate) fn insert_order(&mut self, order: KuruRestingOrder) {
        self.orders.insert(order.order_id, order);
    }

    pub(crate) fn apply_to_updates(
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
                Ok(vec![MarketDataUpdate::kuru_order_book_snapshot(
                    BookSnapshot::new(
                        timestamp,
                        instrument,
                        self.feed_levels(Side::Buy),
                        self.feed_levels(Side::Sell),
                    ),
                )])
            }
            KuruBookEventKind::Incremental { action } => {
                self.apply_incremental_action(action, timestamp, blockchain_attrs, instrument)
            }
        }
    }

    pub(crate) fn apply_incremental_action(
        &mut self,
        action: KuruIncrementalAction,
        timestamp: Timestamp,
        blockchain_attrs: Option<BlockchainAttrs>,
        instrument: InstrumentId,
    ) -> Result<Vec<MarketDataUpdate>> {
        // Crossing evidence invalidates resting orders even if their cancel was lost.
        // Emit real book deltas so replay and live consumers remove the same orders.
        let stale_ids: Vec<_> = self
            .orders
            .values()
            .filter(|order| action.invalidates(order.side, order.price))
            .map(|order| order.order_id)
            .collect();
        let mut updates = Vec::new();
        for id in stale_ids {
            let order = self.orders.remove(&id).expect("selected resting order");
            let qty_after = self.quantity_at(order.side, order.price);
            let delta = order_book_update_with_attrs(
                timestamp,
                order.side,
                order.price,
                qty_after + order.size,
                qty_after,
                id,
                0.0,
                None,
                blockchain_attrs.clone(),
            );
            updates.push(MarketDataUpdate::new(
                MarketUpdateHeader::new(
                    timestamp,
                    instrument.clone(),
                    SourceEventType::Generic(GenericSourceEventType::LevelUpdate),
                ),
                MarketDataUpdatePayload::Order(OrderUpdate::Change(ChangeOrderUpdate::BookUpdate(
                    delta,
                ))),
            ));
        }
        updates.extend(self.apply_observed_action(
            action,
            timestamp,
            blockchain_attrs,
            instrument,
        )?);
        Ok(updates)
    }

    fn apply_observed_action(
        &mut self,
        action: KuruIncrementalAction,
        timestamp: Timestamp,
        blockchain_attrs: Option<BlockchainAttrs>,
        instrument: InstrumentId,
    ) -> Result<Vec<MarketDataUpdate>> {
        match action {
            KuruIncrementalAction::OrderCreated(action) => {
                let order = action.resting_order;
                let side = order.side;
                let price = order.price;
                let order_id = order.order_id;
                let order_size = order.size;
                let qty_before = self.quantity_at(side, price);
                let replaced = self.orders.insert(order_id, order);
                let qty_after = self.quantity_at(side, price);
                let previous_location = previous_order_location(replaced.as_ref(), side, price);
                let order_book_update = order_book_update_with_attrs(
                    timestamp,
                    side,
                    price,
                    qty_before,
                    qty_after,
                    order_id,
                    order_size,
                    previous_location,
                    blockchain_attrs,
                );
                Ok(vec![MarketDataUpdate::kuru_add_order(
                    instrument,
                    action.source_event_type,
                    KuruAddOrderUpdate {
                        order_book_update,
                        order_id,
                        owner: action.owner,
                        side,
                        price_raw: action.price_raw,
                        price,
                        size_raw: action.size_raw,
                        size: order_size,
                        flipped_id: action.flipped_id,
                        flipped_price_raw: action.flipped_price_raw,
                        flipped_price: action.flipped_price,
                    },
                )])
            }
            KuruIncrementalAction::OrderCanceled(action) => {
                let Some(order) = self.orders.remove(&action.order_id) else {
                    return Ok(Vec::new());
                };
                let qty_after = self.quantity_at(order.side, order.price);
                let order_book_update = order_book_update_with_attrs(
                    timestamp,
                    order.side,
                    order.price,
                    qty_after + order.size,
                    qty_after,
                    order.order_id,
                    0.0,
                    None,
                    blockchain_attrs,
                );
                Ok(vec![MarketDataUpdate::kuru_cancel_order(
                    instrument,
                    KuruCancelOrderUpdate {
                        order_book_update,
                        order_id: action.order_id,
                        owner: action.owner,
                        side: action.side,
                        price_raw: action.price_raw,
                        price: action.price,
                        size_raw: action.size_raw,
                        size: action.size,
                    },
                )])
            }
            KuruIncrementalAction::Trade(action) => {
                let previous_order = self.orders.get(&action.order_id).cloned();
                let side = previous_order
                    .as_ref()
                    .map(|order| order.side)
                    .unwrap_or_else(|| opposite_side(action.taker_side));
                let price = previous_order
                    .as_ref()
                    .map(|order| order.price)
                    .unwrap_or(action.price);
                let order_id = action.order_id;
                let order_size = action.remaining_size;
                let qty_before = self.quantity_at(side, price);
                let updated_order = KuruRestingOrder {
                    order_id,
                    side,
                    price,
                    size: action.remaining_size,
                };
                let replaced = if action.remaining_size > 0.0 {
                    self.orders.insert(order_id, updated_order)
                } else {
                    self.orders.remove(&order_id)
                };
                let qty_after = self.quantity_at(side, price);
                let previous_location = previous_order_location(replaced.as_ref(), side, price);
                let order_book_update = order_book_update_with_attrs(
                    timestamp,
                    side,
                    price,
                    qty_before,
                    qty_after,
                    order_id,
                    order_size,
                    previous_location,
                    blockchain_attrs,
                );
                let trade_update = TradeUpdate::new(
                    timestamp,
                    action.taker_side,
                    action.price,
                    action.filled_size,
                );
                Ok(vec![MarketDataUpdate::kuru_trade_order(
                    instrument,
                    KuruTradeOrderUpdate {
                        order_book_update,
                        trade_update,
                        order_id,
                        maker: action.maker,
                        taker: action.taker,
                        maker_side: side,
                        taker_side: action.taker_side,
                        price_raw: action.price_raw,
                        price: action.price,
                        filled_size_raw: action.filled_size_raw,
                        filled_size: action.filled_size,
                        remaining_size_raw: action.remaining_size_raw,
                        remaining_size: action.remaining_size,
                        notional: action.notional,
                    },
                )])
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

    /// The book as it stands, without applying an event to it, so the engine
    /// can publish a snapshot on a minute boundary or when a market joins.
    pub(crate) fn book_snapshot(
        &self,
        timestamp_ns: i64,
        instrument: InstrumentId,
    ) -> Result<MarketDataUpdate> {
        let timestamp =
            Timestamp::try_from(timestamp_ns).context("market-data timestamp is negative")?;
        Ok(MarketDataUpdate::kuru_order_book_snapshot(
            BookSnapshot::new(
                timestamp,
                instrument,
                self.feed_levels(Side::Buy),
                self.feed_levels(Side::Sell),
            ),
        ))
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

fn order_book_update_with_attrs(
    timestamp: Timestamp,
    side: Side,
    price: f64,
    qty_before: f64,
    qty_after: f64,
    order_id: i64,
    order_qty_after: f64,
    previous_order_location: Option<(Side, f64)>,
    blockchain_attrs: Option<BlockchainAttrs>,
) -> OrderBookUpdate {
    let mut update = OrderBookUpdate::new(
        BookUpdate::new(timestamp, side, price, qty_before, qty_after),
        order_id.to_string(),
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

fn opposite_side(side: Side) -> Side {
    match side {
        Side::Buy => Side::Sell,
        Side::Sell => Side::Buy,
    }
}

impl KuruIncrementalAction {
    pub(super) fn invalidates(&self, side: Side, price: f64) -> bool {
        let evidence_price = match self {
            Self::OrderCreated(action) if action.resting_order.side != side => {
                action.resting_order.price
            }
            Self::Trade(action) => action.price,
            _ => return false,
        };
        match side {
            Side::Buy => price > evidence_price,
            Side::Sell => price < evidence_price,
        }
    }
}

#[cfg(test)]
#[path = "normalize_tests.rs"]
mod tests;
