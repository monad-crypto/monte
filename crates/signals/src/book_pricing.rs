use algo_mm_core::{InstrumentId, Side};
use algo_mm_feed::{Feed, FeedBookLevel};
use std::collections::VecDeque;

#[derive(Clone, Debug, Default)]
pub(crate) struct BookPricingCache {
    instrument: Option<InstrumentId>,
    bid: Option<BookSidePricing>,
    ask: Option<BookSidePricing>,
}

impl BookPricingCache {
    /// Forgets every cached level, keeping the space they took: the cache is
    /// cleared on every book change and refilled by the next price read.
    pub(crate) fn clear(&mut self) {
        self.instrument = None;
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
        let (pricing, feed_levels) = self.side_pricing(feed, side);
        pricing.price_for_size(
            feed_levels,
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
        let (pricing, feed_levels) = self.side_pricing(feed, side);
        pricing.price_for_notional(
            feed_levels,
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
    ) -> (&mut BookSidePricing, &'a VecDeque<FeedBookLevel>) {
        match side {
            Side::Buy => (
                self.bid.get_or_insert_with(BookSidePricing::default),
                feed.buy_book().levels(),
            ),
            Side::Sell => (
                self.ask.get_or_insert_with(BookSidePricing::default),
                feed.sell_book().levels(),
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
        let resting_levels = match resting_side {
            Side::Buy => feed.buy_book().levels(),
            Side::Sell => feed.sell_book().levels(),
        };
        let (target_qty, reference_price) =
            resting_quantity_and_average_price(resting_levels, levels, max_size)?;
        let depth_multiplier = max_depth_bps / 10_000.0;
        match resting_side {
            Side::Buy => {
                let fallback_price = reference_price * (1.0 + depth_multiplier);
                capped_price_for_size(
                    feed.sell_book().levels(),
                    Side::Sell,
                    target_qty,
                    fallback_price,
                )
            }
            Side::Sell => {
                let fallback_price = reference_price * (1.0 - depth_multiplier);
                capped_price_for_size(
                    feed.buy_book().levels(),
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
        side: Side,
        target_qty: f64,
        invalid_if_out_of_size: bool,
        max_depth_bps: Option<f64>,
    ) -> Option<f64> {
        let limit_price = depth_limit_price(feed_levels, side, max_depth_bps);
        self.extend_until(feed_levels, |level| {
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
            return Some((prior_notional + remaining * level.price) / target_qty);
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
        side: Side,
        target_notional: f64,
        invalid_if_out_of_size: bool,
        max_depth_bps: Option<f64>,
    ) -> Option<f64> {
        let limit_price = depth_limit_price(feed_levels, side, max_depth_bps);
        self.extend_until(feed_levels, |level| {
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
            let filled_qty = prior_qty + remaining_notional / level.price;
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
        mut done: impl FnMut(&BookPricingLevel) -> bool,
    ) {
        while self.levels.last().map_or(true, |level| !done(level))
            && self.next_level_index < feed_levels.len()
        {
            let feed_level = &feed_levels[self.next_level_index];
            let prior = self.levels.last().copied().unwrap_or_default();
            let quantity = feed_level.quantity();
            self.levels.push(BookPricingLevel {
                price: feed_level.price,
                cumulative_qty: prior.cumulative_qty + quantity,
                cumulative_notional: prior.cumulative_notional + feed_level.price * quantity,
            });
            self.next_level_index += 1;
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct BookPricingLevel {
    price: f64,
    cumulative_qty: f64,
    cumulative_notional: f64,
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
                    notional + level.price * level_quantity,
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
        if is_beyond_depth(side, level.price, fallback_price) {
            break;
        }
        let remaining_qty = target_qty - filled_qty;
        if remaining_qty <= 0.0 {
            break;
        }
        let level_qty = level.quantity();
        let fill_qty = remaining_qty.min(level_qty);
        filled_qty += fill_qty;
        filled_notional += fill_qty * level.price;
    }

    if filled_qty < target_qty {
        filled_notional += (target_qty - filled_qty) * fallback_price;
    }

    Some(filled_notional / target_qty)
}

/// Worst price a walk may use: `max_depth_bps` away from the best level.
fn depth_limit_price(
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

fn is_beyond_depth(side: Side, price: f64, fallback_price: f64) -> bool {
    match side {
        Side::Buy => price < fallback_price,
        Side::Sell => price > fallback_price,
    }
}
