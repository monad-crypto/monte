//! One Perpl market's resting book, shared by the recorder and replay.
//!
//! Both read the same events: the recorder from chain logs, replay from the
//! rows the recorder archived. [`book_effect`] is the single table of what
//! each event does to the book, and [`PerplMarketState::apply`] the single
//! place the book changes; it returns the feed updates the change produces,
//! so the live feed, the archive's snapshots, and replay cannot disagree.
//!
//! Market settings arrive as a parameter rather than living in the book, so
//! editing the config takes effect without rewriting a checkpoint.
use super::*;
use crate::stale_orders::remove_stale_orders;
use algo_mm_core::InstrumentId;
use algo_mm_engine::BookSnapshot;
use algo_mm_engine::{MarketDataUpdate, PerplMakerOrderFilledUpdate, PerplSourceEventType};
use algo_mm_feed::OrderKeyedBook;
use algo_mm_feed::{BlockchainAttrs, BookOrder as FeedBookOrder, FeedBookLevel, TradeUpdate};

/// The order-event payload variants, in the archive's union order.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum PayloadKind {
    OrderRequest,
    OrderPlaced,
    OrderChanged,
    OrderCancelled,
    OrderCancelledByAuthority,
    MakerOrderFilled,
    TakerOrderFilled,
    ClearingOrder,
    OrderPostFailed,
    UnableToCancelOrder,
    MakerOrderSettlementFailed,
    OrderBatchCompleted,
    PositionClosed,
    OrderExpired,
}

const PAYLOAD_KINDS: [PayloadKind; 14] = [
    PayloadKind::OrderRequest,
    PayloadKind::OrderPlaced,
    PayloadKind::OrderChanged,
    PayloadKind::OrderCancelled,
    PayloadKind::OrderCancelledByAuthority,
    PayloadKind::MakerOrderFilled,
    PayloadKind::TakerOrderFilled,
    PayloadKind::ClearingOrder,
    PayloadKind::OrderPostFailed,
    PayloadKind::UnableToCancelOrder,
    PayloadKind::MakerOrderSettlementFailed,
    PayloadKind::OrderBatchCompleted,
    PayloadKind::PositionClosed,
    PayloadKind::OrderExpired,
];

impl PayloadKind {
    pub(super) fn of(payload: &NormalizedPayload) -> Self {
        match payload {
            NormalizedPayload::OrderRequest(_) => Self::OrderRequest,
            NormalizedPayload::OrderPlaced(_) => Self::OrderPlaced,
            NormalizedPayload::OrderChanged(_) => Self::OrderChanged,
            NormalizedPayload::OrderCancelled { .. } => Self::OrderCancelled,
            NormalizedPayload::AuthorityCancelled { .. } => Self::OrderCancelledByAuthority,
            NormalizedPayload::MakerOrderFilled(_) => Self::MakerOrderFilled,
            NormalizedPayload::TakerOrderFilled(_) => Self::TakerOrderFilled,
            NormalizedPayload::ClearingOrder { .. } => Self::ClearingOrder,
            NormalizedPayload::OrderPostFailed { .. } => Self::OrderPostFailed,
            NormalizedPayload::UnableToCancelOrder { .. } => Self::UnableToCancelOrder,
            NormalizedPayload::MakerOrderSettlementFailed { .. } => {
                Self::MakerOrderSettlementFailed
            }
            NormalizedPayload::OrderBatchCompleted(_) => Self::OrderBatchCompleted,
            NormalizedPayload::PositionClosed(_) => Self::PositionClosed,
            NormalizedPayload::OrderExpired { .. } => Self::OrderExpired,
        }
    }

    /// The payload's index in the archive schema's union.
    pub(super) fn union_index(self) -> usize {
        PAYLOAD_KINDS
            .iter()
            .position(|kind| *kind == self)
            .expect("every kind is listed")
    }

    pub(super) fn from_union_index(index: usize) -> Result<Self> {
        PAYLOAD_KINDS
            .get(index)
            .copied()
            .ok_or_else(|| anyhow!("unsupported Perpl order event payload union index {index}"))
    }
}

/// What an event does to the book.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum BookEffect {
    Place,
    Change,
    /// The order leaves the book, for the reason the source event type names.
    Remove(PerplSourceEventType),
    MakerFill,
    None,
}

/// The one table of each event's effect on the book. `remaining_lock` says a
/// clearing event only released a lock: the order stays, and the maker fill
/// that follows removes it.
pub(super) fn book_effect(kind: PayloadKind, remaining_lock: bool) -> BookEffect {
    match kind {
        PayloadKind::OrderPlaced => BookEffect::Place,
        PayloadKind::OrderChanged => BookEffect::Change,
        PayloadKind::OrderCancelled => BookEffect::Remove(PerplSourceEventType::OrderCancelled),
        PayloadKind::OrderCancelledByAuthority => {
            BookEffect::Remove(PerplSourceEventType::OrderCancelledByAuthority)
        }
        PayloadKind::ClearingOrder if remaining_lock => BookEffect::None,
        PayloadKind::ClearingOrder => BookEffect::Remove(PerplSourceEventType::ClearingOrder),
        // The contract drops a maker whose settlement fails.
        PayloadKind::MakerOrderSettlementFailed => {
            BookEffect::Remove(PerplSourceEventType::MakerOrderSettlementFailed)
        }
        PayloadKind::OrderExpired => BookEffect::Remove(PerplSourceEventType::OrderExpired),
        PayloadKind::MakerOrderFilled => BookEffect::MakerFill,
        PayloadKind::OrderRequest
        | PayloadKind::TakerOrderFilled
        | PayloadKind::OrderPostFailed
        | PayloadKind::UnableToCancelOrder
        | PayloadKind::OrderBatchCompleted
        | PayloadKind::PositionClosed => BookEffect::None,
    }
}

/// An order an event places or changes.
#[derive(Clone, Debug)]
pub(super) struct BookOrder {
    pub(super) account_id: u64,
    pub(super) order_id: u64,
    pub(super) order_type: OrderType,
    pub(super) side: BookSide,
    pub(super) price_raw: BigUint,
    pub(super) lot_raw: BigUint,
    pub(super) expiry_block: Option<u64>,
}

impl BookOrder {
    fn key(&self) -> OrderKey {
        OrderKey::new(self.account_id, self.order_id)
    }
}

/// One event's change to the book.
#[derive(Clone, Debug)]
pub(super) enum BookEvent {
    Place(BookOrder),
    Change(BookOrder),
    Remove {
        account_id: u64,
        order_id: u64,
        source: PerplSourceEventType,
    },
    MakerFill {
        account_id: u64,
        order_id: u64,
        price_raw: BigUint,
        filled_lot_raw: BigUint,
        /// The order's size after the fill, when the event (or the
        /// normalizer's context) settles it; else the fill is subtracted.
        remaining_lot_raw: Option<BigUint>,
    },
}

impl BookEvent {
    /// The recorder's view: a normalized payload's change to the book.
    pub(super) fn from_payload(payload: &NormalizedPayload) -> Option<Self> {
        let remaining_lock = matches!(
            payload,
            NormalizedPayload::ClearingOrder {
                reason: ClearingReason::RemainingLockBeyondBalance,
                ..
            }
        );
        let order = |order: &NormalizedOrder| BookOrder {
            account_id: order.account_id,
            order_id: order.order_id,
            order_type: order.order_type,
            side: order.side,
            price_raw: order.price_raw.clone(),
            lot_raw: order.lot_raw.clone(),
            expiry_block: order.expiry_block,
        };
        let (account_id, order_id) = match payload {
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
            | NormalizedPayload::ClearingOrder {
                account_id,
                order_id,
                ..
            }
            | NormalizedPayload::MakerOrderSettlementFailed {
                account_id,
                order_id,
                ..
            }
            | NormalizedPayload::OrderExpired {
                account_id,
                order_id,
            } => (*account_id, *order_id),
            _ => (0, 0),
        };
        match (
            book_effect(PayloadKind::of(payload), remaining_lock),
            payload,
        ) {
            (BookEffect::Place, NormalizedPayload::OrderPlaced(placed)) => {
                Some(Self::Place(order(placed)))
            }
            (BookEffect::Change, NormalizedPayload::OrderChanged(changed)) => {
                Some(Self::Change(order(changed)))
            }
            (BookEffect::Remove(source), _) => Some(Self::Remove {
                account_id,
                order_id,
                source,
            }),
            (BookEffect::MakerFill, NormalizedPayload::MakerOrderFilled(fill)) => {
                Some(Self::MakerFill {
                    account_id: fill.account_id,
                    order_id: fill.order_id,
                    price_raw: fill.price_raw.clone(),
                    filled_lot_raw: fill.filled_lot_raw.clone(),
                    remaining_lot_raw: fill.remaining_lot_raw.clone(),
                })
            }
            _ => None,
        }
    }
}

/// Where an event sits: its time, and the chain position updates carry.
#[derive(Clone, Debug)]
pub(super) struct EventAt {
    pub(super) timestamp_ns: i64,
    pub(super) block_number: u64,
    pub(super) log_index: u64,
    pub(super) attrs: Option<BlockchainAttrs>,
}

impl EventAt {
    pub(super) fn from_event(event: &DecodedEvent) -> Self {
        Self {
            timestamp_ns: event.timestamp_ns,
            block_number: event.block_number,
            log_index: event.log_index,
            attrs: Some(blockchain_attrs_from_event(event)),
        }
    }
}

fn opposite(side: BookSide) -> BookSide {
    match side {
        BookSide::Buy => BookSide::Sell,
        BookSide::Sell => BookSide::Buy,
    }
}

fn update(
    timestamp_ns: i64,
    side: BookSide,
    price: f64,
    quantities: (f64, f64),
    key: OrderKey,
    order_qty_after: f64,
    previous_location: Option<(BookSide, f64)>,
    attrs: Option<&BlockchainAttrs>,
) -> Result<algo_mm_feed::OrderBookUpdate> {
    let mut update = algo_mm_feed::OrderBookUpdate::new(
        algo_mm_feed::BookUpdate::new(
            timestamp_from_i64(timestamp_ns)?,
            core_side(side),
            price,
            quantities.0,
            quantities.1,
        ),
        perpl_order_id(key.account_id, key.order_id),
        order_qty_after,
    );
    if let Some((previous_side, previous_price)) = previous_location {
        update = update.with_previous_order_location(core_side(previous_side), previous_price);
    }
    Ok(match attrs {
        Some(attrs) => update.with_blockchain_attrs(attrs.clone()),
        None => update,
    })
}

impl PerplMarketState {
    /// Apply one event to the book, returning the feed updates it produces.
    /// The orders those updates prove stale are then dropped, as every
    /// consumer's feed drops them, so a snapshot never restores one.
    pub(super) fn apply(
        &mut self,
        config: &MarketConfig,
        event: BookEvent,
        at: &EventAt,
    ) -> Result<Vec<MarketDataUpdate>> {
        let updates = self.apply_event(config, event, at)?;
        remove_stale_orders(self, instrument_id(config).as_str(), &updates);
        Ok(updates)
    }

    fn apply_event(
        &mut self,
        config: &MarketConfig,
        event: BookEvent,
        at: &EventAt,
    ) -> Result<Vec<MarketDataUpdate>> {
        match event {
            BookEvent::Place(order) => self
                .upsert(config, order, at, PerplSourceEventType::OrderPlaced)
                .map(|update| vec![update]),
            BookEvent::Change(order) => self
                .upsert(config, order, at, PerplSourceEventType::OrderChanged)
                .map(|update| vec![update]),
            BookEvent::Remove {
                account_id,
                order_id,
                source,
            } => self.remove(config, OrderKey::new(account_id, order_id), at, source),
            BookEvent::MakerFill {
                account_id,
                order_id,
                price_raw,
                filled_lot_raw,
                remaining_lot_raw,
            } => self.fill(
                config,
                OrderKey::new(account_id, order_id),
                price_raw,
                filled_lot_raw,
                remaining_lot_raw,
                at,
            ),
        }
    }

    /// Place, resize, or move an order; a zero size removes it. The order
    /// keeps its queue place only when it stays put and does not grow.
    fn upsert(
        &mut self,
        config: &MarketConfig,
        order: BookOrder,
        at: &EventAt,
        source: PerplSourceEventType,
    ) -> Result<MarketDataUpdate> {
        let key = order.key();
        let price = scaled_biguint_to_f64(&order.price_raw, config.price_decimals)?;
        let lot = scaled_biguint_to_f64(&order.lot_raw, config.size_decimals)?;
        let queue_sequence = match self.orders.get(&key) {
            Some(previous)
                if previous.side == order.side
                    && previous.price_raw == order.price_raw
                    && order.lot_raw <= previous.lot_raw =>
            {
                previous.queue_sequence
            }
            _ => self.allocate_queue_sequence(),
        };
        let qty_before = self.quantity_at(order.side, &order.price_raw);
        let previous = match order.lot_raw.is_zero() {
            true => self.orders.remove(&key),
            false => {
                self.expired_orders.remove(&key);
                self.orders.insert(
                    key,
                    ActiveOrder {
                        order_id: order.order_id,
                        account_id: order.account_id,
                        order_type: order.order_type,
                        side: order.side,
                        price_raw: order.price_raw.clone(),
                        lot_raw: order.lot_raw.clone(),
                        price,
                        lot,
                        expiry_block: order.expiry_block,
                        queue_sequence,
                        last_block_number: at.block_number,
                        last_log_index: at.log_index,
                    },
                )
            }
        };
        let qty_after = self.quantity_at(order.side, &order.price_raw);
        let previous_location = previous
            .filter(|previous| previous.side != order.side || previous.price_raw != order.price_raw)
            .map(|previous| (previous.side, previous.price));
        let mut update = update(
            at.timestamp_ns,
            order.side,
            price,
            (qty_before, qty_after),
            key,
            lot,
            previous_location,
            at.attrs.as_ref(),
        )?;
        update.queue_sequence = Some(queue_sequence);
        Ok(MarketDataUpdate::perpl_order_update(
            instrument_id(config),
            source,
            update,
        ))
    }

    fn remove(
        &mut self,
        config: &MarketConfig,
        key: OrderKey,
        at: &EventAt,
        source: PerplSourceEventType,
    ) -> Result<Vec<MarketDataUpdate>> {
        self.expired_orders.remove(&key);
        let Some(order) = self.orders.remove(&key) else {
            return Ok(Vec::new());
        };
        let qty_after = self.quantity_at(order.side, &order.price_raw);
        let update = update(
            at.timestamp_ns,
            order.side,
            order.price,
            (qty_after + order.lot, qty_after),
            key,
            0.0,
            None,
            at.attrs.as_ref(),
        )?;
        Ok(vec![MarketDataUpdate::perpl_order_update(
            instrument_id(config),
            source,
            update,
        )])
    }

    fn fill(
        &mut self,
        config: &MarketConfig,
        key: OrderKey,
        price_raw: BigUint,
        filled_lot_raw: BigUint,
        remaining_lot_raw: Option<BigUint>,
        at: &EventAt,
    ) -> Result<Vec<MarketDataUpdate>> {
        let Some(previous) = self.orders.get(&key).cloned() else {
            return Ok(Vec::new());
        };
        let remaining_lot_raw = remaining_lot_raw.unwrap_or_else(|| {
            if filled_lot_raw >= previous.lot_raw {
                BigUint::zero()
            } else {
                &previous.lot_raw - &filled_lot_raw
            }
        });
        let remaining_lot = scaled_biguint_to_f64(&remaining_lot_raw, config.size_decimals)?;
        let trade_price = scaled_biguint_to_f64(&price_raw, config.price_decimals)?;
        let filled_lot = scaled_biguint_to_f64(&filled_lot_raw, config.size_decimals)?;
        let book_update = self.upsert(
            config,
            BookOrder {
                account_id: previous.account_id,
                order_id: previous.order_id,
                order_type: previous.order_type,
                side: previous.side,
                price_raw: previous.price_raw.clone(),
                lot_raw: remaining_lot_raw,
                expiry_block: previous.expiry_block,
            },
            at,
            PerplSourceEventType::MakerOrderFilled,
        )?;
        let order_book_update = book_update
            .as_order_book_update()
            .expect("a Perpl upsert is an order update")
            .clone();
        let taker_side = opposite(previous.side);
        Ok(vec![MarketDataUpdate::perpl_maker_order_filled(
            instrument_id(config),
            PerplMakerOrderFilledUpdate {
                order_book_update,
                trade_update: TradeUpdate::new(
                    timestamp_from_i64(at.timestamp_ns)?,
                    core_side(taker_side),
                    trade_price,
                    filled_lot,
                ),
                order_id: key.order_id,
                account_id: key.account_id,
                maker_side: core_side(previous.side),
                taker_side: core_side(taker_side),
                price_raw: price_raw.to_string(),
                price: trade_price,
                filled_lot_raw: filled_lot_raw.to_string(),
                filled_lot,
                remaining_lot: Some(remaining_lot),
            },
        )])
    }

    /// Remove every order whose expiry block is before `block_number`, in
    /// key order, remembering each one's side and type for a later change.
    pub(super) fn prune_expired_before(
        &mut self,
        config: &MarketConfig,
        block_number: u64,
        timestamp_ns: i64,
        attrs: Option<&BlockchainAttrs>,
    ) -> Result<Vec<MarketDataUpdate>> {
        let mut expired: Vec<ActiveOrder> = self
            .orders
            .values()
            .filter(|order| order.expires_before(block_number))
            .cloned()
            .collect();
        expired.sort_by_key(|order| (order.account_id, order.order_id));
        let at = EventAt {
            timestamp_ns,
            block_number,
            log_index: 0,
            attrs: attrs.cloned(),
        };
        let mut updates = Vec::with_capacity(expired.len());
        for order in expired {
            updates.push(self.upsert(
                config,
                BookOrder {
                    account_id: order.account_id,
                    order_id: order.order_id,
                    order_type: order.order_type,
                    side: order.side,
                    price_raw: order.price_raw.clone(),
                    lot_raw: BigUint::zero(),
                    expiry_block: order.expiry_block,
                },
                &at,
                PerplSourceEventType::OrderExpired,
            )?);
            self.remember_removed(&order);
        }
        Ok(updates)
    }

    /// Keep a removed order's side and type, which a later change request
    /// naming it does not carry.
    fn remember_removed(&mut self, order: &ActiveOrder) {
        self.expired_orders.insert(
            order.key(),
            ExpiredOrderAttrs {
                order_type: order.order_type,
                side: order.side,
            },
        );
    }

    /// The book as it stands: each level's orders in queue order.
    pub(super) fn book_snapshot(
        &self,
        config: &MarketConfig,
        timestamp_ns: i64,
    ) -> Result<BookSnapshot> {
        let levels = |side| {
            let mut orders: Vec<_> = self.orders.values().filter(|o| o.side == side).collect();
            orders.sort_by_key(|o| (o.queue_sequence, o.account_id, o.order_id));
            // Gather each level's orders before building it: a level holds
            // its orders in a shared slice, which one `push` at a time
            // rebuilds per order.
            let mut levels: BTreeMap<&BigUint, (f64, Vec<FeedBookOrder>)> = BTreeMap::new();
            for order in orders {
                levels
                    .entry(&order.price_raw)
                    .or_insert_with(|| (order.price, Vec::new()))
                    .1
                    .push(FeedBookOrder {
                        order_id: Some(perpl_order_id(order.account_id, order.order_id).into()),
                        quantity: order.lot,
                        queue_sequence: Some(order.queue_sequence),
                    });
            }
            let mut levels: Vec<_> = levels
                .into_values()
                .map(|(price, orders)| FeedBookLevel::new(price, orders))
                .collect();
            if side == BookSide::Buy {
                levels.reverse();
            }
            levels
        };
        Ok(BookSnapshot::new(
            timestamp_from_i64(timestamp_ns)?,
            instrument_id(config),
            levels(BookSide::Buy),
            levels(BookSide::Sell),
        ))
    }

    fn quantity_at(&self, side: BookSide, price_raw: &BigUint) -> f64 {
        self.orders
            .values()
            .filter(|order| order.side == side && &order.price_raw == price_raw)
            .map(|order| order.lot)
            .sum()
    }

    fn allocate_queue_sequence(&mut self) -> u64 {
        let sequence = self.next_queue_sequence;
        self.next_queue_sequence = self.next_queue_sequence.saturating_add(1);
        sequence
    }
}

impl OrderKeyedBook for PerplMarketState {
    type OrderKey = OrderKey;

    fn resting_orders(&self) -> impl Iterator<Item = (&OrderKey, algo_mm_core::Side, f64)> {
        self.orders
            .iter()
            .map(|(key, order)| (key, core_side(order.side), order.price))
    }

    /// Remembered like an expired order, so a later change request naming it
    /// still finds its side.
    fn remove_stale_order(&mut self, key: &OrderKey) {
        if let Some(order) = self.orders.remove(key) {
            self.remember_removed(&order);
        }
    }
}

pub(super) fn instrument_id(config: &MarketConfig) -> InstrumentId {
    InstrumentId::from(format!("PERPL.{}", config.symbol.to_ascii_uppercase()))
}
