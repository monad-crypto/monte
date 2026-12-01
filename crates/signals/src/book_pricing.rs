use algo_mm_core::{InstrumentId, Side};
use algo_mm_feed::{CurveRange, CurveTable, Feed, FeedBookLevel};
use std::collections::VecDeque;

#[derive(Clone, Debug, Default)]
pub(crate) struct BookPricingCache {
    instrument: Option<InstrumentId>,
    bid: Option<BookSidePricing>,
    ask: Option<BookSidePricing>,
}

impl BookPricingCache {
    /// Forgets every cached level, keeping the space they took: the cache is
    /// cleared on every book change and refilled by the next price read. It
    /// keeps the instrument the levels were for: the next read is almost
    /// always of the same feed, and finding it unchanged spares cloning its
    /// ID again, on every book change.
    pub(crate) fn clear(&mut self) {
        self.clear_sides();
    }

    fn clear_sides(&mut self) {
        for side in [&mut self.bid, &mut self.ask].into_iter().flatten() {
            side.levels.clear();
            side.next_level_index = 0;
        }
    }

    pub(crate) fn price_for_size(
        &mut self,
        feed: &Feed,
        side: Side,
        target_qty: f64,
        invalid_if_out_of_size: bool,
        max_depth_bps: Option<f64>,
    ) -> Option<f64> {
        self.ensure_feed(feed);
        let (pricing, feed_levels, curves) = self.side_pricing(feed, side);
        pricing.price_for_size(
            feed_levels,
            curves,
            side,
            target_qty,
            invalid_if_out_of_size,
            max_depth_bps,
        )
    }

    pub(crate) fn price_for_notional(
        &mut self,
        feed: &Feed,
        side: Side,
        target_notional: f64,
        invalid_if_out_of_size: bool,
        max_depth_bps: Option<f64>,
    ) -> Option<f64> {
        self.ensure_feed(feed);
        let (pricing, feed_levels, curves) = self.side_pricing(feed, side);
        pricing.price_for_notional(
            feed_levels,
            curves,
            side,
            target_notional,
            invalid_if_out_of_size,
            max_depth_bps,
        )
    }

    fn side_pricing<'a>(
        &mut self,
        feed: &'a Feed,
        side: Side,
    ) -> (
        &mut BookSidePricing,
        &'a VecDeque<FeedBookLevel>,
        &'a CurveTable,
    ) {
        match side {
            Side::Buy => (
                self.bid.get_or_insert_with(BookSidePricing::default),
                feed.buy_book().levels(),
                feed.buy_book().curves(),
            ),
            Side::Sell => (
                self.ask.get_or_insert_with(BookSidePricing::default),
                feed.sell_book().levels(),
                feed.sell_book().curves(),
            ),
        }
    }

    pub(crate) fn resting_quantity(
        &mut self,
        feed: &Feed,
        side: Side,
        levels: usize,
    ) -> Option<f64> {
        self.ensure_feed(feed);
        let feed_levels = match side {
            Side::Buy => feed.buy_book().levels(),
            Side::Sell => feed.sell_book().levels(),
        };
        resting_quantity(feed_levels, levels)
    }

    pub(crate) fn price_for_resting_quantity(
        &mut self,
        feed: &Feed,
        resting_side: Side,
        levels: usize,
        max_size: Option<f64>,
        max_depth_bps: f64,
    ) -> Option<f64> {
        self.ensure_feed(feed);
        let (resting_levels, resting_curves) = match resting_side {
            Side::Buy => (feed.buy_book().levels(), feed.buy_book().curves()),
            Side::Sell => (feed.sell_book().levels(), feed.sell_book().curves()),
        };
        let (target_qty, reference_price) = resting_quantity_and_average_price(
            resting_levels,
            resting_curves,
            resting_side,
            levels,
            max_size,
        )?;
        let depth_multiplier = max_depth_bps / 10_000.0;
        match resting_side {
            Side::Buy => {
                let fallback_price = reference_price * (1.0 + depth_multiplier);
                capped_price_for_size(
                    feed.sell_book().levels(),
                    feed.sell_book().curves(),
                    Side::Sell,
                    target_qty,
                    fallback_price,
                )
            }
            Side::Sell => {
                let fallback_price = reference_price * (1.0 - depth_multiplier);
                capped_price_for_size(
                    feed.buy_book().levels(),
                    feed.buy_book().curves(),
                    Side::Buy,
                    target_qty,
                    fallback_price,
                )
            }
        }
    }

    fn ensure_feed(&mut self, feed: &Feed) {
        if self.instrument.as_ref() != Some(feed.instrument()) {
            self.instrument = Some(feed.instrument().clone());
            self.clear_sides();
        }
    }
}

#[derive(Clone, Debug, Default)]
struct BookSidePricing {
    levels: Vec<BookPricingLevel>,
    next_level_index: usize,
}

impl BookSidePricing {
    fn price_for_size(
        &mut self,
        feed_levels: &VecDeque<FeedBookLevel>,
        curves: &CurveTable,
        side: Side,
        target_qty: f64,
        invalid_if_out_of_size: bool,
        max_depth_bps: Option<f64>,
    ) -> Option<f64> {
        let limit_price = depth_limit_price(feed_levels, side, max_depth_bps);
        self.extend_until(feed_levels, curves, side, |level| {
            level.cumulative_qty >= target_qty
                || limit_price.is_some_and(|limit| is_beyond_depth(side, level.price, limit))
        });
        let levels = self.levels_within(side, limit_price);
        let index = levels.partition_point(|level| level.cumulative_qty < target_qty);
        if let Some(level) = levels.get(index) {
            let prior = index
                .checked_sub(1)
                .and_then(|prior_index| levels.get(prior_index));
            let prior_qty = prior.map(|level| level.cumulative_qty).unwrap_or(0.0);
            let prior_notional = prior.map(|level| level.cumulative_notional).unwrap_or(0.0);
            let remaining = target_qty - prior_qty;
            return Some((prior_notional + level.notional_for(side, remaining)) / target_qty);
        }

        if invalid_if_out_of_size {
            None
        } else {
            let shortfall_price = self.shortfall_price(levels.len(), limit_price);
            levels.last().map(|level| {
                let remaining = target_qty - level.cumulative_qty;
                let remaining_price = shortfall_price.unwrap_or(level.price);
                (level.cumulative_notional + remaining * remaining_price) / target_qty
            })
        }
    }

    fn price_for_notional(
        &mut self,
        feed_levels: &VecDeque<FeedBookLevel>,
        curves: &CurveTable,
        side: Side,
        target_notional: f64,
        invalid_if_out_of_size: bool,
        max_depth_bps: Option<f64>,
    ) -> Option<f64> {
        let limit_price = depth_limit_price(feed_levels, side, max_depth_bps);
        self.extend_until(feed_levels, curves, side, |level| {
            level.cumulative_notional >= target_notional
                || limit_price.is_some_and(|limit| is_beyond_depth(side, level.price, limit))
        });
        let levels = self.levels_within(side, limit_price);
        let index = levels.partition_point(|level| level.cumulative_notional < target_notional);
        if let Some(level) = levels.get(index) {
            let prior = index
                .checked_sub(1)
                .and_then(|prior_index| levels.get(prior_index));
            let prior_qty = prior.map(|level| level.cumulative_qty).unwrap_or(0.0);
            let prior_notional = prior.map(|level| level.cumulative_notional).unwrap_or(0.0);
            let remaining_notional = target_notional - prior_notional;
            let filled_qty = prior_qty + level.quantity_for(side, remaining_notional);
            return Some(target_notional / filled_qty);
        }

        if invalid_if_out_of_size {
            None
        } else {
            let shortfall_price = self.shortfall_price(levels.len(), limit_price);
            levels.last().map(|level| {
                let remaining_notional = target_notional - level.cumulative_notional;
                let remaining_price = shortfall_price.unwrap_or(level.price);
                target_notional / (level.cumulative_qty + remaining_notional / remaining_price)
            })
        }
    }

    /// Price for depth missing from a walk that used `within_len` levels. The
    /// limit applies only when it excluded a level; a book that simply ends
    /// inside the limit is priced at its last level, as without a limit.
    fn shortfall_price(&self, within_len: usize, limit_price: Option<f64>) -> Option<f64> {
        limit_price.filter(|_| within_len < self.levels.len())
    }

    /// Cached levels priced at or inside `limit_price`. The cache is shared by
    /// signals with different limits, so it can hold levels beyond this one.
    fn levels_within(&self, side: Side, limit_price: Option<f64>) -> &[BookPricingLevel] {
        let Some(limit) = limit_price else {
            return &self.levels;
        };
        let len = self
            .levels
            .partition_point(|level| !is_beyond_depth(side, level.price, limit));
        &self.levels[..len]
    }

    fn extend_until(
        &mut self,
        feed_levels: &VecDeque<FeedBookLevel>,
        curves: &CurveTable,
        side: Side,
        mut done: impl FnMut(&BookPricingLevel) -> bool,
    ) {
        while self.levels.last().map_or(true, |level| !done(level))
            && self.next_level_index < feed_levels.len()
        {
            let feed_level = &feed_levels[self.next_level_index];
            let prior = self.levels.last().copied().unwrap_or_default();
            let quantity = feed_level.quantity();
            let curve = curves.get(feed_level.price);
            self.levels.push(BookPricingLevel {
                price: feed_level.price,
                quantity,
                curve,
                cumulative_qty: prior.cumulative_qty + quantity,
                cumulative_notional: prior.cumulative_notional
                    + level_notional(feed_level, curves, side, quantity),
            });
            self.next_level_index += 1;
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct BookPricingLevel {
    price: f64,
    quantity: f64,
    curve: Option<CurveRange>,
    cumulative_qty: f64,
    cumulative_notional: f64,
}

impl BookPricingLevel {
    /// What the first `quantity` of this level costs on `side`.
    fn notional_for(&self, side: Side, quantity: f64) -> f64 {
        match self.curve {
            Some(curve) => curve.notional_for_quantity(side, self.price, self.quantity, quantity),
            None => quantity * self.price,
        }
    }

    /// How much of this level `notional` takes on `side`.
    fn quantity_for(&self, side: Side, notional: f64) -> f64 {
        match self.curve {
            Some(curve) => curve.quantity_for_notional(side, self.price, self.quantity, notional),
            None => notional / self.price,
        }
    }
}

/// What the first `quantity` of `level` costs on `side`: along its curve
/// range (from `curves`) for a level drawn from an AMM pool, at its price for
/// any other.
fn level_notional(level: &FeedBookLevel, curves: &CurveTable, side: Side, quantity: f64) -> f64 {
    match curves.get(level.price) {
        Some(curve) => curve.notional_for_quantity(side, level.price, level.quantity(), quantity),
        None => quantity * level.price,
    }
}

fn resting_quantity(feed_levels: &VecDeque<FeedBookLevel>, levels: usize) -> Option<f64> {
    if levels == 0 || feed_levels.len() < levels {
        return None;
    }
    let quantity = feed_levels
        .iter()
        .take(levels)
        .map(FeedBookLevel::quantity)
        .sum::<f64>();
    (quantity > 0.0).then_some(quantity)
}

fn resting_quantity_and_average_price(
    feed_levels: &VecDeque<FeedBookLevel>,
    curves: &CurveTable,
    side: Side,
    levels: usize,
    max_size: Option<f64>,
) -> Option<(f64, f64)> {
    if levels == 0 || feed_levels.len() < levels {
        return None;
    }
    let (quantity, notional) =
        feed_levels
            .iter()
            .take(levels)
            .fold((0.0, 0.0), |(quantity, notional), level| {
                let level_quantity = level.quantity();
                (
                    quantity + level_quantity,
                    notional + level_notional(level, curves, side, level_quantity),
                )
            });
    if quantity <= 0.0 {
        return None;
    }
    let target_qty = max_size.map_or(quantity, |max_size| quantity.min(max_size));
    (target_qty > 0.0).then_some((target_qty, notional / quantity))
}

fn capped_price_for_size(
    feed_levels: &VecDeque<FeedBookLevel>,
    curves: &CurveTable,
    side: Side,
    target_qty: f64,
    fallback_price: f64,
) -> Option<f64> {
    if target_qty <= 0.0 {
        return None;
    }

    let mut filled_qty = 0.0;
    let mut filled_notional = 0.0;
    for level in feed_levels {
        // `fallback_price` comes from an average resting price, not the tick
        // grid, so compare strictly rather than with the depth-limit slack.
        let beyond_fallback = match side {
            Side::Buy => level.price < fallback_price,
            Side::Sell => level.price > fallback_price,
        };
        if beyond_fallback {
            break;
        }
        let remaining_qty = target_qty - filled_qty;
        if remaining_qty <= 0.0 {
            break;
        }
        let level_qty = level.quantity();
        let fill_qty = remaining_qty.min(level_qty);
        filled_qty += fill_qty;
        filled_notional += level_notional(level, curves, side, fill_qty);
    }

    if filled_qty < target_qty {
        filled_notional += (target_qty - filled_qty) * fallback_price;
    }

    Some(filled_notional / target_qty)
}

/// Relative slack on depth-limit comparisons. A level on the tick grid exactly
/// at the limit can sit a rounding error outside the computed limit (best bid
/// 0.02 at 25 bps gives 0.019950000000000002), which would drop it. The limit
/// takes a few roundings to compute, so a few ulps absorb them; any real tick
/// is far wider relative to price, so no level past the limit is let in.
const DEPTH_LIMIT_TOLERANCE: f64 = 4.0 * f64::EPSILON;

/// Worst price a walk may use: `max_depth_bps` away from the best level.
pub(crate) fn depth_limit_price(
    feed_levels: &VecDeque<FeedBookLevel>,
    side: Side,
    max_depth_bps: Option<f64>,
) -> Option<f64> {
    let depth_multiplier = max_depth_bps? / 10_000.0;
    let best_price = feed_levels.front()?.price;
    Some(match side {
        Side::Buy => best_price * (1.0 - depth_multiplier),
        Side::Sell => best_price * (1.0 + depth_multiplier),
    })
}

/// Whether `price` lies past `limit`. A level at the limit, within
/// `DEPTH_LIMIT_TOLERANCE`, is inside.
pub(crate) fn is_beyond_depth(side: Side, price: f64, limit: f64) -> bool {
    match side {
        Side::Buy => price < limit * (1.0 - DEPTH_LIMIT_TOLERANCE),
        Side::Sell => price > limit * (1.0 + DEPTH_LIMIT_TOLERANCE),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use algo_mm_feed::{BookCurves, LevelCurve};

    /// An ask from 100 to 101 before a 0.3% fee holding what L = 1,000
    /// trades over it, then a flat ask behind it.
    fn curve_book() -> (Feed, CurveRange, f64, f64) {
        let curve = CurveRange::new(100.0, 101.0);
        let quantity = 1_000.0 * (1.0 / 10.0 - 1.0 / 101f64.sqrt());
        let price = 101.0 / 0.997;
        let feed = Feed::from_levels(
            "UNIV4.143.TEST_3000",
            vec![FeedBookLevel::aggregate(99.0, 1.0)],
            vec![
                FeedBookLevel::aggregate(price, quantity),
                FeedBookLevel::aggregate(102.0, 10.0),
            ],
        )
        .with_curves(Some(&BookCurves {
            bids: Vec::new(),
            asks: vec![LevelCurve { price, curve }],
        }));
        (feed, curve, price, quantity)
    }

    /// Part of a curve level is priced along its curve, not at its far edge.
    #[test]
    fn a_curve_level_is_priced_along_its_curve() {
        let (feed, curve, price, quantity) = curve_book();
        let mut cache = BookPricingCache::default();
        let half = quantity / 2.0;
        let average = cache
            .price_for_size(&feed, Side::Sell, half, true, None)
            .unwrap();
        let exact = curve.notional_for_quantity(Side::Sell, price, quantity, half) / half;
        assert!((average - exact).abs() < 1e-12);
        assert!(average < price);
        // By notional too: what that half costs buys that half.
        cache.clear();
        let by_notional = cache
            .price_for_notional(&feed, Side::Sell, exact * half, true, None)
            .unwrap();
        assert!((by_notional - exact).abs() < 1e-9);
    }

    /// Past a curve level, the next level is priced as before, after the
    /// curve level's exact cost.
    #[test]
    fn levels_behind_a_curve_level_add_at_their_price() {
        let (feed, curve, price, quantity) = curve_book();
        let mut cache = BookPricingCache::default();
        let average = cache
            .price_for_size(&feed, Side::Sell, quantity + 1.0, true, None)
            .unwrap();
        let whole = curve.notional_for_quantity(Side::Sell, price, quantity, quantity);
        assert!((average - (whole + 102.0) / (quantity + 1.0)).abs() < 1e-9);
    }

    /// A level without a range is priced at its price, as it always was.
    #[test]
    fn an_ordinary_level_is_priced_at_its_price() {
        let (feed, ..) = curve_book();
        let mut cache = BookPricingCache::default();
        assert_eq!(
            cache.price_for_size(&feed, Side::Buy, 0.5, true, None),
            Some(99.0)
        );
    }
}
