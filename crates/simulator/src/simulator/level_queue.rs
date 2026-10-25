//! Queue position on a venue that sends aggregate levels rather than orders.
//!
//! Such a venue never says which order left a level, so an order of ours
//! keeps an estimate of the real quantity ahead of it instead of a place
//! behind a named order. See "Level Venues" in the README.

use super::{CrossedRealLiquidity, LevelKey};
use crate::util::QTY_EPSILON;
use algo_mm_core::Side;
use algo_mm_engine::{BookSnapshot, SourceExchange};
use algo_mm_feed::FeedBookLevel;
use std::{collections::BTreeMap, ops::Bound};

/// How the simulator places an order of ours in a level's queue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum QueueModel {
    /// Behind the venue's last named order at the price.
    OrderByOrder,
    /// Behind the level's quantity, which shrinks by trades and by a share of
    /// each cancel.
    Levels,
}

impl QueueModel {
    /// The model for a venue's instrument, or `None` where neither fits. A
    /// level venue is enabled here once it is known to show its levels on
    /// every book message and to send a trade before the book message that
    /// shows it; see "Enabled Venues" in the README.
    pub(super) fn for_instrument(instrument: &algo_mm_core::InstrumentId) -> Option<Self> {
        match SourceExchange::from_instrument(instrument) {
            SourceExchange::Kuru
            | SourceExchange::Kuru2
            | SourceExchange::Perpl
            | SourceExchange::Drake
            | SourceExchange::Crystal => Some(Self::OrderByOrder),
            SourceExchange::HelloTrade => Some(Self::Levels),
            // Spot only: replay names a Binance perpetual with a `P` suffix,
            // and its trades reach us after the image that shows them too
            // often to enable. See "Enabled Venues" in the README.
            SourceExchange::Binance => {
                (!instrument.as_str().ends_with('P')).then_some(Self::Levels)
            }
            SourceExchange::Bybit
            | SourceExchange::Coinbase
            | SourceExchange::Hyperliquid
            | SourceExchange::Lighter
            | SourceExchange::Okx
            | SourceExchange::Other(_) => None,
        }
    }
}

/// The share of a level's canceled quantity that was ahead of an order of
/// ours with `ahead_share` of the level in front of it: `ahead_share ^
/// exponent`. Above 1 this is below `ahead_share` everywhere, so cancels
/// come more from the back of the queue, where the newest orders are.
pub(super) fn cancel_share_ahead(ahead_share: f64, exponent: f64) -> f64 {
    ahead_share.clamp(0.0, 1.0).powf(exponent)
}

/// Where an order of ours stands in its level's queue.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum LevelQueuePosition {
    /// The order rests beyond the deepest level the venue has shown since it
    /// joined, so nothing is known yet about the quantity ahead of it.
    OutOfView,
    InView {
        /// Real quantity ahead of the order.
        ahead: f64,
        /// The level's real quantity as last shown, less the trades at its
        /// price since. The next image's quantity below this is canceled.
        level_quantity: f64,
    },
}

impl LevelQueuePosition {
    /// An order joining the back of a level that shows `quantity`, or one out
    /// of view.
    pub(super) fn joining(quantity: Option<f64>) -> Self {
        match quantity {
            Some(quantity) => Self::InView {
                ahead: quantity,
                level_quantity: quantity,
            },
            None => Self::OutOfView,
        }
    }

    /// A trade of `quantity` at the order's price. It takes the quantity
    /// ahead first; returns how much of it reached the order.
    pub(super) fn on_trade(&mut self, quantity: f64) -> f64 {
        let Self::InView {
            ahead,
            level_quantity,
        } = self
        else {
            return 0.0;
        };
        let reached = (quantity - *ahead).max(0.0);
        *ahead = (*ahead - quantity).max(0.0);
        *level_quantity = (*level_quantity - quantity).max(0.0);
        reached
    }

    /// The level now shows `quantity`. A drop the trades since did not
    /// explain was canceled, and `cancel_share_ahead` of it was ahead of us,
    /// within what the queue allows: no more than was ahead, and at least
    /// what was more than the quantity behind. A rise is orders joining
    /// behind us.
    pub(super) fn on_level(&mut self, quantity: f64, exponent: f64) {
        let (ahead, level_quantity) = match *self {
            Self::OutOfView => {
                *self = Self::joining(Some(quantity));
                return;
            }
            Self::InView {
                ahead,
                level_quantity,
            } => (ahead, level_quantity),
        };
        let canceled = level_quantity - quantity;
        let mut ahead = ahead;
        if canceled > QTY_EPSILON {
            let behind = (level_quantity - ahead).max(0.0);
            let share = cancel_share_ahead(ahead / level_quantity, exponent);
            let most = canceled.min(ahead);
            // `canceled - behind` is `ahead - quantity`, which rounding can put
            // a hair above `ahead`.
            let least = (canceled - behind).clamp(0.0, most);
            ahead -= (share * canceled).clamp(least, most);
        }
        *self = Self::InView {
            ahead: ahead.clamp(0.0, quantity),
            level_quantity: quantity,
        };
    }

    #[cfg(test)]
    pub(crate) fn ahead(self) -> Option<f64> {
        match self {
            Self::OutOfView => None,
            Self::InView { ahead, .. } => Some(ahead),
        }
    }
}

/// The venue's levels as its last image showed them, and what our own
/// aggressive orders took from them since.
#[derive(Clone, Debug, Default)]
pub(super) struct LevelBook {
    quantities: BTreeMap<LevelKey, f64>,
    /// Each side's deepest price in the last image, or `None` for a side it
    /// showed empty. A price beyond it is out of view, not empty.
    deepest_bid: Option<f64>,
    deepest_ask: Option<f64>,
    /// Quantity our aggressive orders took from each level. The venue's
    /// images do not know about our orders, so it is taken off what they show
    /// until a level shrinks below it.
    aggressed: BTreeMap<LevelKey, f64>,
}

impl LevelBook {
    pub(super) fn apply_image(&mut self, snapshot: &BookSnapshot) {
        self.quantities.clear();
        self.deepest_bid = insert_side(&mut self.quantities, Side::Buy, &snapshot.bids);
        self.deepest_ask = insert_side(&mut self.quantities, Side::Sell, &snapshot.asks);
        let quantities = &self.quantities;
        self.aggressed.retain(|key, aggressed| {
            *aggressed = aggressed.min(quantities.get(key).copied().unwrap_or(0.0));
            *aggressed > QTY_EPSILON
        });
    }

    /// A trade on `resting_side` at `price`. It took the levels priced better
    /// than it and `quantity` of its own, which the next image will show, so
    /// they are gone until then: a new order of ours joins behind what is left,
    /// and a post-only order is not rejected against liquidity already traded.
    pub(super) fn apply_trade(&mut self, resting_side: Side, price: f64, quantity: f64) {
        let better = match resting_side {
            Side::Buy => (Bound::Excluded(price), Bound::Unbounded),
            Side::Sell => (Bound::Unbounded, Bound::Excluded(price)),
        };
        let traded_through = self
            .quantities
            .range(LevelKey::range(resting_side, better))
            .map(|(key, _)| *key)
            .collect::<Vec<_>>();
        for key in traded_through {
            self.quantities.remove(&key);
        }
        let key = LevelKey::new(resting_side, price);
        if let Some(level) = self.quantities.get_mut(&key) {
            *level -= quantity;
            if *level <= QTY_EPSILON {
                self.quantities.remove(&key);
            }
        }
    }

    /// The level's real quantity, zero for an empty level in view, or `None`
    /// for a price beyond the deepest level the last image showed.
    pub(super) fn visible_quantity(&self, key: LevelKey) -> Option<f64> {
        if let Some(quantity) = self.quantities.get(&key) {
            return Some(*quantity);
        }
        let price = key.price();
        let in_view = match key.side() {
            Side::Buy => self.deepest_bid.is_none_or(|deepest| price > deepest),
            Side::Sell => self.deepest_ask.is_none_or(|deepest| price < deepest),
        };
        in_view.then_some(0.0)
    }

    /// The best level `taker_side` at `limit_price` crosses that still has
    /// quantity our orders have not taken, and that quantity.
    pub(super) fn next_crossed_level(
        &self,
        taker_side: Side,
        limit_price: f64,
    ) -> Option<(LevelKey, f64)> {
        self.crossed_levels(taker_side, limit_price)
            .map(|(key, quantity)| (key, quantity - self.aggressed_at(key)))
            .find(|(_, available)| *available > QTY_EPSILON)
    }

    pub(super) fn crossed_liquidity(
        &self,
        taker_side: Side,
        limit_price: f64,
    ) -> Option<CrossedRealLiquidity> {
        let mut simulated_only = false;
        for (key, quantity) in self.crossed_levels(taker_side, limit_price) {
            if quantity - self.aggressed_at(key) > QTY_EPSILON {
                return Some(CrossedRealLiquidity::MarketData);
            }
            simulated_only |= quantity > QTY_EPSILON;
        }
        simulated_only.then_some(CrossedRealLiquidity::SimulatedOnly)
    }

    pub(super) fn aggress(&mut self, key: LevelKey, quantity: f64) {
        *self.aggressed.entry(key).or_default() += quantity;
    }

    fn aggressed_at(&self, key: LevelKey) -> f64 {
        self.aggressed.get(&key).copied().unwrap_or(0.0)
    }

    /// The resting levels `taker_side` at `limit_price` crosses, best first.
    fn crossed_levels(
        &self,
        taker_side: Side,
        limit_price: f64,
    ) -> Box<dyn Iterator<Item = (LevelKey, f64)> + '_> {
        let levels = |side, prices| {
            self.quantities
                .range(LevelKey::range(side, prices))
                .map(|(key, quantity)| (*key, *quantity))
        };
        match taker_side {
            Side::Buy => Box::new(levels(
                Side::Sell,
                (Bound::Unbounded, Bound::Included(limit_price)),
            )),
            Side::Sell => {
                Box::new(levels(Side::Buy, (Bound::Included(limit_price), Bound::Unbounded)).rev())
            }
        }
    }
}

/// Insert one side's levels; returns its deepest price.
fn insert_side(
    quantities: &mut BTreeMap<LevelKey, f64>,
    side: Side,
    levels: &[FeedBookLevel],
) -> Option<f64> {
    let mut deepest: Option<f64> = None;
    for level in levels {
        let quantity = level.quantity();
        if quantity > QTY_EPSILON {
            quantities.insert(LevelKey::new(side, level.price), quantity);
        }
        deepest = Some(match (side, deepest) {
            (_, None) => level.price,
            (Side::Buy, Some(deepest)) => deepest.min(level.price),
            (Side::Sell, Some(deepest)) => deepest.max(level.price),
        });
    }
    deepest
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXPONENT: f64 = 2.0;

    fn in_view(ahead: f64, level_quantity: f64) -> LevelQueuePosition {
        LevelQueuePosition::InView {
            ahead,
            level_quantity,
        }
    }

    #[test]
    fn cancel_share_ahead_is_sublinear_above_exponent_one() {
        assert!((cancel_share_ahead(0.1, 2.0) - 0.01).abs() < 1e-12);
        assert!((cancel_share_ahead(0.5, 2.0) - 0.25).abs() < 1e-12);
        assert!((cancel_share_ahead(0.9, 2.0) - 0.81).abs() < 1e-12);
        assert!((cancel_share_ahead(0.3, 1.0) - 0.3).abs() < 1e-12);
        assert_eq!(cancel_share_ahead(1.5, 2.0), 1.0);
    }

    /// Nothing has joined behind a new order, so every cancel was ahead of
    /// it, whatever the exponent says.
    #[test]
    fn a_cancel_with_nothing_behind_is_all_ahead() {
        let mut position = LevelQueuePosition::joining(Some(100.0));
        position.on_level(90.0, EXPONENT);
        assert_eq!(position, in_view(90.0, 90.0));
    }

    #[test]
    fn a_cancel_splits_by_the_share_ahead() {
        let mut position = LevelQueuePosition::joining(Some(100.0));
        position.on_level(150.0, EXPONENT);
        assert_eq!(position, in_view(100.0, 150.0));
        // 100 of 150 ahead: (2/3)^2 = 4/9 of the 30 canceled was ahead.
        position.on_level(120.0, EXPONENT);
        let ahead = position.ahead().unwrap();
        assert!((ahead - (100.0 - 30.0 * 4.0 / 9.0)).abs() < 1e-9, "{ahead}");
    }

    /// A cancel larger than the quantity behind took the rest from ahead.
    #[test]
    fn a_cancel_larger_than_the_quantity_behind_takes_the_rest_from_ahead() {
        let mut position = in_view(100.0, 110.0);
        position.on_level(50.0, EXPONENT);
        assert_eq!(position, in_view(50.0, 50.0));
    }

    /// The image after a trade shows the trade too; only the rest is a cancel.
    #[test]
    fn a_trade_is_not_counted_again_as_a_cancel() {
        let mut position = in_view(40.0, 100.0);
        assert_eq!(position.on_trade(10.0), 0.0);
        assert_eq!(position, in_view(30.0, 90.0));
        position.on_level(90.0, EXPONENT);
        assert_eq!(position, in_view(30.0, 90.0));
    }

    #[test]
    fn a_trade_past_the_quantity_ahead_reaches_the_order() {
        let mut position = in_view(3.0, 10.0);
        assert_eq!(position.on_trade(5.0), 2.0);
        assert_eq!(position, in_view(0.0, 5.0));
    }

    /// `level - (level - ahead)` rounds above `ahead` here; the bounds on the
    /// share canceled ahead must still hold.
    #[test]
    fn an_emptied_level_survives_rounding_in_the_quantity_behind() {
        let mut position = in_view(7e-5, 0.0020300000000000006);
        position.on_level(0.0, EXPONENT);
        assert_eq!(position, in_view(0.0, 0.0));
    }

    #[test]
    fn an_emptied_level_puts_the_order_at_the_front() {
        let mut position = in_view(40.0, 100.0);
        position.on_level(0.0, EXPONENT);
        assert_eq!(position, in_view(0.0, 0.0));
    }

    #[test]
    fn an_order_out_of_view_joins_the_back_once_its_level_is_shown() {
        let mut position = LevelQueuePosition::joining(None);
        assert_eq!(position.on_trade(5.0), 0.0);
        position.on_level(20.0, EXPONENT);
        assert_eq!(position, in_view(20.0, 20.0));
    }

    fn image(bids: &[(f64, f64)], asks: &[(f64, f64)]) -> BookSnapshot {
        let levels = |levels: &[(f64, f64)]| {
            levels
                .iter()
                .map(|(price, quantity)| FeedBookLevel::aggregate(*price, *quantity))
                .collect::<Vec<_>>()
        };
        BookSnapshot::new(0, "HELLOTRADE.BTCUSDCP", levels(bids), levels(asks))
    }

    #[test]
    fn a_price_past_the_deepest_level_is_out_of_view() {
        let mut book = LevelBook::default();
        book.apply_image(&image(&[(100.0, 1.0), (98.0, 2.0)], &[(101.0, 3.0)]));
        let bid = |price| book.visible_quantity(LevelKey::new(Side::Buy, price));
        let ask = |price| book.visible_quantity(LevelKey::new(Side::Sell, price));
        assert_eq!(bid(100.0), Some(1.0));
        assert_eq!(bid(99.0), Some(0.0));
        assert_eq!(bid(100.5), Some(0.0));
        assert_eq!(bid(97.0), None);
        assert_eq!(ask(101.0), Some(3.0));
        assert_eq!(ask(102.0), None);
    }

    #[test]
    fn aggressed_quantity_stays_taken_until_the_level_shrinks_below_it() {
        let mut book = LevelBook::default();
        book.apply_image(&image(&[], &[(101.0, 3.0), (102.0, 5.0)]));
        book.aggress(LevelKey::new(Side::Sell, 101.0), 3.0);
        assert_eq!(
            book.next_crossed_level(Side::Buy, 102.0),
            Some((LevelKey::new(Side::Sell, 102.0), 5.0))
        );
        assert_eq!(
            book.crossed_liquidity(Side::Buy, 101.0),
            Some(CrossedRealLiquidity::SimulatedOnly)
        );
        // The venue's level shrank to 1: only that much of ours is left to
        // take off it, and none of it is available.
        book.apply_image(&image(&[], &[(101.0, 1.0)]));
        assert_eq!(book.next_crossed_level(Side::Buy, 101.0), None);
        // It grew back: the new quantity is real.
        book.apply_image(&image(&[], &[(101.0, 4.0)]));
        assert_eq!(
            book.next_crossed_level(Side::Buy, 101.0),
            Some((LevelKey::new(Side::Sell, 101.0), 3.0))
        );
    }

    #[test]
    fn a_trade_takes_the_levels_it_printed_through_until_the_next_image() {
        let mut book = LevelBook::default();
        book.apply_image(&image(
            &[(99.0, 1.0)],
            &[(101.0, 0.5), (102.0, 2.0), (103.0, 4.0)],
        ));
        book.apply_trade(Side::Sell, 102.0, 0.5);
        let ask = |book: &LevelBook, price| book.visible_quantity(LevelKey::new(Side::Sell, price));
        assert_eq!(ask(&book, 101.0), Some(0.0));
        assert_eq!(ask(&book, 102.0), Some(1.5));
        assert_eq!(ask(&book, 103.0), Some(4.0));
        assert_eq!(book.crossed_liquidity(Side::Buy, 101.5), None);
        book.apply_trade(Side::Sell, 102.0, 1.5);
        assert_eq!(ask(&book, 102.0), Some(0.0));
        book.apply_image(&image(&[(99.0, 1.0)], &[(101.0, 0.5)]));
        assert_eq!(ask(&book, 101.0), Some(0.5));
    }

    #[test]
    fn a_seller_crosses_the_highest_bid_first() {
        let mut book = LevelBook::default();
        book.apply_image(&image(&[(100.0, 1.0), (99.0, 2.0)], &[]));
        assert_eq!(
            book.next_crossed_level(Side::Sell, 99.0),
            Some((LevelKey::new(Side::Buy, 100.0), 1.0))
        );
        assert_eq!(book.crossed_liquidity(Side::Sell, 100.5), None);
    }
}
