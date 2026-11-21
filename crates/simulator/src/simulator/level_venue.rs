//! What the simulator does with a level venue's book messages and trades.
//! See `docs/concepts/simulator-fill-model/level-venues.md`.

use super::{LevelKey, LevelQueuePosition, OrderBookExchangeSimulator};
use crate::util::QTY_EPSILON;
use algo_mm_core::{Side, Timestamp};
use algo_mm_engine::BookSnapshot;
use algo_mm_execution::FillLiquidity;
use algo_mm_feed::BookUpdate;

impl OrderBookExchangeSimulator {
    /// A level venue's book image: each order of ours updates its place in
    /// its own level's queue. Levels without one are not looked at.
    pub(super) fn apply_level_image(&mut self, snapshot: &BookSnapshot) {
        self.level_book.apply_image(snapshot);
        self.update_level_queues(snapshot.timestamp);
        self.fill_level_crosses(snapshot.timestamp);
    }

    /// A message from a level venue that sends changes to the levels that
    /// moved rather than images.
    pub(super) fn apply_level_changes(&mut self, timestamp: Timestamp, changes: &[BookUpdate]) {
        self.level_book.apply_changes(timestamp, changes);
        self.update_level_queues(timestamp);
        self.fill_level_crosses(timestamp);
    }

    /// Each order of ours reads its level as the book now shows it. A level
    /// the message did not move reads as it did, and moves nothing.
    fn update_level_queues(&mut self, timestamp: Timestamp) {
        let exponent = self.config.level_cancel_ahead_exponent;
        let book_lead_ns = self.level_book.feed().book_lead_ns;
        for order in self.live_orders.values_mut() {
            let Some(position) = order.level_queue.as_mut() else {
                continue;
            };
            if let Some(quantity) = self
                .level_book
                .visible_quantity(LevelKey::new(order.side, order.price))
            {
                position.on_level(quantity, exponent, timestamp, book_lead_ns);
            }
        }
    }

    /// A book message showing the other side at or through the price of an
    /// order of ours fills it there, best price first: on the venue, the
    /// order resting there would have traded with ours on its way in rather
    /// than rest. It fills only what those levels hold, and takes that from
    /// them as our aggressive orders do, so a later message still showing it
    /// fills nothing more. Each order fills from the level nearest its price
    /// first, leaving the levels further through it to orders of ours that
    /// they cross and the nearer ones do not. A book whose own levels cross
    /// says nothing about which side is stale, so it fills nothing.
    fn fill_level_crosses(&mut self, timestamp: Timestamp) {
        if self.level_book.crosses_itself() {
            return;
        }
        for side in [Side::Buy, Side::Sell] {
            let crossed = self.orders_best_first(side, |order| {
                self.level_book
                    .nearest_level_crossing(side, order.price)
                    .is_some()
            });
            for (key, local_order_id) in crossed {
                while let Some(remaining) = self
                    .live_orders
                    .get(&local_order_id)
                    .map(|order| order.remaining_size)
                    && let Some((level, available)) =
                        self.level_book.nearest_level_crossing(side, key.price())
                {
                    let filled = self.fill_simulated_order(
                        timestamp,
                        &local_order_id,
                        key.price(),
                        available.min(remaining),
                        FillLiquidity::Passive,
                    );
                    if filled <= QTY_EPSILON {
                        break;
                    }
                    self.level_book.aggress(level, filled);
                }
            }
        }
    }

    /// A trade on a level venue. A trade priced through orders of ours fills
    /// them best price first, up to the trade's quantity, and clears the
    /// quantity ahead of them: the venue's taker would have reached our
    /// better price, and taken what rested there, before the one it printed
    /// at. A trade at an order's price takes the quantity ahead of it first.
    pub(super) fn fill_level_trade(
        &mut self,
        timestamp: Timestamp,
        resting_side: Side,
        price: f64,
        quantity: f64,
    ) {
        // Binance has printed trades with a zero price and size, which say
        // nothing about the book: taking them at face value would clear
        // every level priced better, which is all of one side.
        if !(price > 0.0 && quantity > 0.0) {
            return;
        }
        let crossed = self.orders_traded_through(resting_side, price);
        // The taker took these levels on its way to the price it printed at,
        // as `LevelBook::apply_trade` records for the levels themselves, so
        // nothing real is left ahead of an order of ours on them. This holds
        // whether or not the trade had the quantity left to fill the order.
        for (_, local_order_id) in &crossed {
            if let Some(order) = self.live_orders.get_mut(local_order_id)
                && let Some(position) = order.level_queue.as_mut()
            {
                *position = LevelQueuePosition::cleared();
            }
        }
        let mut remaining = quantity;
        for (key, local_order_id) in crossed {
            if remaining <= QTY_EPSILON {
                break;
            }
            remaining -= self.fill_simulated_order(
                timestamp,
                &local_order_id,
                key.price(),
                remaining,
                FillLiquidity::Passive,
            );
        }

        let key = LevelKey::new(resting_side, price);
        // On a venue whose book can lead its trades, the part of the trade
        // the book already showed is in the levels and queues as a cancel.
        let shown = self.level_book.take_shown_drop(timestamp, key, quantity);
        let book_lead_ns = self.level_book.feed().book_lead_ns;
        let mut at_price = self
            .live_orders
            .iter()
            .filter(|(_, order)| LevelKey::new(order.side, order.price) == key)
            .map(|(local_order_id, order)| (order.sequence, local_order_id.clone()))
            .collect::<Vec<_>>();
        at_price.sort_by_key(|(sequence, _)| *sequence);
        // Each order's queue is real quantity only, so a trade that reaches
        // two of ours fills the earlier one first. What the trade filled
        // through above is not there to fill again.
        let mut filled = quantity - remaining;
        for (_, local_order_id) in at_price {
            let Some(reached) = self
                .live_orders
                .get_mut(&local_order_id)
                .and_then(|order| order.level_queue.as_mut())
                .map(|position| {
                    position.on_shown_trade(shown, timestamp, book_lead_ns)
                        + position.on_trade(quantity - shown)
                })
            else {
                continue;
            };
            filled += self.fill_simulated_order(
                timestamp,
                &local_order_id,
                price,
                reached.min(quantity) - filled,
                FillLiquidity::Passive,
            );
        }
        self.level_book
            .apply_trade(timestamp, resting_side, price, quantity - shown);
    }
}
