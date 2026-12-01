//! `BookDepth` signal.
//!
//! Parameters:
//! - `instrument`: feed instrument to observe.
//! - `side`: `bid` or `ask`.
//! - `max_depth_bps`: non-negative limit, in basis points from the best price
//!   on `side`.
//! - `unit`: `quantity` or `notional`.
//!
//! Behavior:
//! - Subscribes to book updates for `instrument`.
//! - Emits the total resting quantity, or `price * quantity` for `notional`,
//!   on aggregate levels of `side` priced within `max_depth_bps` of that
//!   side's best price, the best level included. A level exactly at the limit
//!   counts, as in the book walks of `PriceForNotional` and `PriceForSize`.
//! - Measures from the side's own best price rather than the midpoint, so the
//!   spread does not change how much of the book counts.
//! - Invalid when `side` is empty.

use algo_mm_config::SignalConfig;
use algo_mm_core::{InstrumentId, Side, SignalId};
use algo_mm_feed::{Feed, FeedBookUpdate, FeedMultiLevelBookUpdate};

use crate::{
    BuildError, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
    book_pricing::{depth_limit_price, is_beyond_depth},
    required_f64_param, required_id, required_string_param,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BookDepthUnit {
    Quantity,
    Notional,
}

#[derive(Clone, Debug)]
struct BookDepthSignal {
    id: SignalId,
    book_update_subscriptions: Vec<InstrumentId>,
    side: Side,
    unit: BookDepthUnit,
    max_depth_bps: f64,
    value: SignalValue,
    is_valid: bool,
    dependencies: Vec<SignalId>,
}

impl Signal for BookDepthSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn book_update_subscriptions(&self) -> &[InstrumentId] {
        &self.book_update_subscriptions
    }

    fn on_book_update(&mut self, _ctx: &SignalContext, event: &FeedBookUpdate) -> SignalUpdate {
        let next = self.depth(&event.feed);
        self.set_number_and_validity(next)
    }

    fn on_multi_level_book_update(
        &mut self,
        _ctx: &SignalContext,
        event: &FeedMultiLevelBookUpdate,
    ) -> SignalUpdate {
        let next = self.depth(&event.feed);
        self.set_number_and_validity(next)
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl BookDepthSignal {
    /// Walks only the levels inside the limit, so a deep book costs no more
    /// than the few levels near the touch.
    fn depth(&self, feed: &Feed) -> Option<f64> {
        let levels = match self.side {
            Side::Buy => feed.buy_book().levels(),
            Side::Sell => feed.sell_book().levels(),
        };
        // The same limit, and rounding slack, as the PriceForSize and
        // PriceForNotional walks. None only when the side is empty.
        let limit = depth_limit_price(levels, self.side, Some(self.max_depth_bps))?;
        Some(
            levels
                .iter()
                .take_while(|level| !is_beyond_depth(self.side, level.price, limit))
                .map(|level| match self.unit {
                    BookDepthUnit::Quantity => level.quantity(),
                    BookDepthUnit::Notional => level.price * level.quantity(),
                })
                .sum(),
        )
    }
}

impl MutableSignalState for BookDepthSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_book_depth_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    let invalid = |field: &str, message: String| BuildError::InvalidField {
        signal: config.id.clone(),
        field: field.to_owned(),
        message,
    };
    let side = match required_string_param(config, "side")?.as_str() {
        "bid" => Side::Buy,
        "ask" => Side::Sell,
        other => return Err(invalid("side", format!("must be bid or ask, got {other}"))),
    };
    let unit = match required_string_param(config, "unit")?.as_str() {
        "quantity" => BookDepthUnit::Quantity,
        "notional" => BookDepthUnit::Notional,
        other => {
            return Err(invalid(
                "unit",
                format!("must be quantity or notional, got {other}"),
            ));
        }
    };
    let max_depth_bps = required_f64_param(config, "max_depth_bps")?;
    if !max_depth_bps.is_finite() || max_depth_bps < 0.0 {
        return Err(invalid(
            "max_depth_bps",
            "must be finite and non-negative".to_owned(),
        ));
    }

    Ok(Box::new(BookDepthSignal {
        id: required_id(config)?,
        book_update_subscriptions: vec![required_string_param(config, "instrument")?.into()],
        side,
        unit,
        max_depth_bps,
        value: SignalValue::default(),
        is_valid: false,
        dependencies: Vec::new(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        SignalGraph, SignalRegistry,
        test_support::{
            apply_book_from_levels, assert_notification, assert_signal_number_close, signal_config,
        },
    };
    use serde_json::Value;

    fn depth_config(id: &str, side: &str, max_depth_bps: f64, unit: &str) -> SignalConfig {
        signal_config(
            id,
            "BookDepth",
            vec![
                ("instrument", Value::String("EX.A".to_owned())),
                ("side", Value::String(side.to_owned())),
                ("max_depth_bps", Value::from(max_depth_bps)),
                ("unit", Value::String(unit.to_owned())),
            ],
        )
    }

    fn graph(configs: &[SignalConfig]) -> SignalGraph {
        SignalGraph::from_configs(configs, &SignalRegistry::with_builtins()).unwrap()
    }

    #[test]
    fn book_depth_sums_levels_within_the_limit_of_each_side() {
        let mut runtime = graph(&[
            depth_config("BookDepth:bid", "bid", 100.0, "quantity"),
            depth_config("BookDepth:ask", "ask", 100.0, "quantity"),
            depth_config("BookDepth:bid_notional", "bid", 100.0, "notional"),
            depth_config("BookDepth:ask_top", "ask", 0.0, "quantity"),
        ]);

        // 100 bps from the best price is 99 on the bid and 101.505 on the ask.
        // The bid level at the limit counts; 98.9 and 101.6 do not.
        let updates = apply_book_from_levels(
            &mut runtime,
            "EX.A",
            vec![(100.0, 1.0), (99.5, 2.0), (99.0, 3.0), (98.9, 50.0)],
            vec![(100.5, 4.0), (101.0, 5.0), (101.6, 60.0)],
        );

        assert_notification(&updates, "BookDepth:bid", true, true);
        assert_signal_number_close(&runtime, "BookDepth:bid", 6.0);
        assert_signal_number_close(&runtime, "BookDepth:ask", 9.0);
        assert_signal_number_close(
            &runtime,
            "BookDepth:bid_notional",
            100.0 + 99.5 * 2.0 + 99.0 * 3.0,
        );
        assert_signal_number_close(&runtime, "BookDepth:ask_top", 4.0);
    }

    #[test]
    fn book_depth_counts_a_level_at_the_limit_despite_rounding() {
        let mut runtime = graph(&[
            depth_config("BookDepth:bid", "bid", 25.0, "quantity"),
            depth_config("BookDepth:ask", "ask", 25.0, "quantity"),
        ]);

        // Each level after the best sits exactly 25 bps from it, but the
        // computed limits round past it: 0.02 * (1 - 0.0025) is
        // 0.019950000000000002 and 0.012 * (1 + 0.0025) is
        // 0.012029999999999999. The last level on each side is a tick outside.
        apply_book_from_levels(
            &mut runtime,
            "EX.A",
            vec![(0.02, 1.0), (0.01995, 2.0), (0.01994, 40.0)],
            vec![(0.012, 4.0), (0.01203, 5.0), (0.01204, 50.0)],
        );

        assert_signal_number_close(&runtime, "BookDepth:bid", 3.0);
        assert_signal_number_close(&runtime, "BookDepth:ask", 9.0);
    }

    #[test]
    fn book_depth_excludes_a_level_one_fine_tick_past_the_limit() {
        let mut runtime = graph(&[
            depth_config("BookDepth:bid", "bid", 0.0, "quantity"),
            depth_config("BookDepth:ask", "ask", 0.0, "quantity"),
        ]);

        // A 1e-4 tick on a price near 1e6 is 1e-10 of the price: far wider
        // than float rounding, so the rounding slack must not let it in.
        apply_book_from_levels(
            &mut runtime,
            "EX.A",
            vec![(1_000_000.0, 1.0), (999_999.9999, 2.0)],
            vec![(1_000_000.0001, 4.0), (1_000_000.0002, 5.0)],
        );

        assert_signal_number_close(&runtime, "BookDepth:bid", 1.0);
        assert_signal_number_close(&runtime, "BookDepth:ask", 4.0);
    }

    #[test]
    fn book_depth_measures_from_its_own_side_not_the_midpoint() {
        let mut runtime = graph(&[depth_config("BookDepth:ask", "ask", 100.0, "quantity")]);

        // A wide spread: the ask limit is 1% above the best ask, not the mid.
        apply_book_from_levels(
            &mut runtime,
            "EX.A",
            vec![(50.0, 1.0)],
            vec![(200.0, 1.0), (201.5, 2.0), (203.0, 4.0)],
        );

        assert_signal_number_close(&runtime, "BookDepth:ask", 3.0);
    }

    #[test]
    fn book_depth_is_invalid_while_its_side_is_empty() {
        let mut runtime = graph(&[
            depth_config("BookDepth:bid", "bid", 25.0, "quantity"),
            depth_config("BookDepth:ask", "ask", 25.0, "quantity"),
        ]);

        apply_book_from_levels(&mut runtime, "EX.A", vec![(9.0, 5.0)], vec![]);
        assert!(runtime.is_valid(&SignalId::from("BookDepth:bid")));
        assert!(!runtime.is_valid(&SignalId::from("BookDepth:ask")));

        let updates = apply_book_from_levels(&mut runtime, "EX.A", vec![], vec![(10.0, 2.0)]);
        assert_notification(&updates, "BookDepth:bid", false, true);
        assert!(!runtime.is_valid(&SignalId::from("BookDepth:bid")));
        assert_signal_number_close(&runtime, "BookDepth:ask", 2.0);
    }

    #[test]
    fn book_depth_rejects_bad_config() {
        let registry = SignalRegistry::with_builtins();
        for config in [
            depth_config("BookDepth:x", "mid", 25.0, "quantity"),
            depth_config("BookDepth:x", "bid", -1.0, "quantity"),
            depth_config("BookDepth:x", "bid", 25.0, "shares"),
        ] {
            assert!(SignalGraph::from_configs(&[config], &registry).is_err());
        }
    }
}
