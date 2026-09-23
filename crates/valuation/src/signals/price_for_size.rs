//! `PriceForSize` signal.
//!
//! Parameters:
//! - `instrument`: feed instrument to observe.
//! - `target_qty`: positive quantity to walk through aggregate book depth.
//! - `metric`: `mean`, `bid`, or `ask`. Defaults to `mean` for older configs.
//! - `invalid_if_out_of_size`: if `true`, insufficient displayed depth makes
//!   the signal invalid. Defaults to `true`.
//! - `max_depth_bps`: optional non-negative limit, in basis points from the
//!   best level on the walked side. Omitted walks the whole displayed book.
//!
//! Behavior:
//! - Subscribes to book updates for `instrument`.
//! - `mean` walks bid depth to price a sale of `target_qty`, walks ask depth to
//!   price a purchase of `target_qty`, and emits the average of those two VWAP
//!   prices. It is invalid unless both sides have enough displayed quantity.
//! - `bid` walks only bid depth and emits the average fill price to sell
//!   `target_qty`.
//! - `ask` walks only ask depth and emits the average fill price to buy
//!   `target_qty`.
//! - When `invalid_if_out_of_size` is `false`, the outermost available level on
//!   a non-empty side is treated as having all remaining size.
//! - With `max_depth_bps`, levels priced beyond the limit are ignored, so stray
//!   far-away orders cannot drag the average. Depth missing inside the limit
//!   makes the signal invalid, or with `invalid_if_out_of_size = false` is
//!   priced at the limit price, matching `PriceForRestingQuantity`.

use algo_mm_config::SignalConfig;
use algo_mm_core::{InstrumentId, Side, SignalId};
use algo_mm_feed::{Feed, FeedBookUpdate, FeedMultiLevelBookUpdate};

use crate::{
    BuildError, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
    optional_bool_param, optional_f64_param, required_f64_param, required_id,
    required_string_param,
};

#[derive(Clone, Debug)]
struct PriceForSizeSignal {
    id: SignalId,
    book_update_subscriptions: Vec<InstrumentId>,
    target_qty: f64,
    metric: PriceForSizeMetric,
    invalid_if_out_of_size: bool,
    max_depth_bps: Option<f64>,
    value: SignalValue,
    is_valid: bool,
    dependencies: Vec<SignalId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PriceForSizeMetric {
    Bid,
    Ask,
    Mean,
}

impl Signal for PriceForSizeSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn book_update_subscriptions(&self) -> &[InstrumentId] {
        &self.book_update_subscriptions
    }

    fn on_book_update(&mut self, ctx: &SignalContext, event: &FeedBookUpdate) -> SignalUpdate {
        self.update_from_book(ctx, &event.feed)
    }

    fn on_multi_level_book_update(
        &mut self,
        ctx: &SignalContext,
        event: &FeedMultiLevelBookUpdate,
    ) -> SignalUpdate {
        self.update_from_book(ctx, &event.feed)
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl PriceForSizeSignal {
    fn update_from_book(&mut self, ctx: &SignalContext, feed: &Feed) -> SignalUpdate {
        let bid_price = || {
            ctx.price_for_size(
                feed,
                Side::Buy,
                self.target_qty,
                self.invalid_if_out_of_size,
                self.max_depth_bps,
            )
        };
        let ask_price = || {
            ctx.price_for_size(
                feed,
                Side::Sell,
                self.target_qty,
                self.invalid_if_out_of_size,
                self.max_depth_bps,
            )
        };
        self.set_number_and_validity(match self.metric {
            PriceForSizeMetric::Bid => bid_price(),
            PriceForSizeMetric::Ask => ask_price(),
            PriceForSizeMetric::Mean => match (bid_price(), ask_price()) {
                (Some(bid), Some(ask)) => Some((bid + ask) / 2.0),
                _ => None,
            },
        })
    }
}

impl MutableSignalState for PriceForSizeSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_price_for_size_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    let target_qty = required_f64_param(config, "target_qty")?;
    if target_qty <= 0.0 {
        return Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: "target_qty".to_owned(),
            message: "must be positive".to_owned(),
        });
    }
    let metric = price_for_size_metric(config)?;
    let invalid_if_out_of_size = optional_bool_param(config, "invalid_if_out_of_size", true)?;
    let max_depth_bps = optional_f64_param(config, "max_depth_bps")?;
    if max_depth_bps.is_some_and(|value| value < 0.0) {
        return Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: "max_depth_bps".to_owned(),
            message: "must be non-negative".to_owned(),
        });
    }

    Ok(Box::new(PriceForSizeSignal {
        id: required_id(config)?,
        book_update_subscriptions: vec![required_string_param(config, "instrument")?.into()],
        target_qty,
        metric,
        invalid_if_out_of_size,
        max_depth_bps,
        value: SignalValue::default(),
        is_valid: false,
        dependencies: Vec::new(),
    }))
}

fn price_for_size_metric(config: &SignalConfig) -> Result<PriceForSizeMetric, BuildError> {
    let Some(value) = config.params.get("metric") else {
        return Ok(PriceForSizeMetric::Mean);
    };
    let Some(metric) = value.as_str() else {
        return Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: "metric".to_owned(),
            message: "must be a string".to_owned(),
        });
    };
    match metric {
        "bid" => Ok(PriceForSizeMetric::Bid),
        "ask" => Ok(PriceForSizeMetric::Ask),
        "mean" => Ok(PriceForSizeMetric::Mean),
        _ => Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: "metric".to_owned(),
            message: "must be 'bid', 'ask', or 'mean'".to_owned(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        SignalRegistry, ValuationRuntime,
        test_support::{apply_book_from_levels, assert_signal_number_close, signal_config},
    };
    use serde_json::Value;

    #[test]
    fn price_for_size_averages_bid_and_ask_fill_prices() {
        let mut runtime = ValuationRuntime::from_configs(
            &[signal_config(
                "PriceForSize:depth",
                "PriceForSize",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("target_qty", Value::from(7)),
                ],
            )],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        apply_book_from_levels(
            &mut runtime,
            "EX.A",
            vec![(9.0, 5.0), (8.0, 2.0)],
            vec![(10.0, 2.0), (12.0, 5.0)],
        );

        assert_signal_number_close(&runtime, "PriceForSize:depth", 141.0 / 14.0);
        assert!(runtime.is_valid(&SignalId::from("PriceForSize:depth")));
    }

    #[test]
    fn price_for_size_metric_selects_bid_ask_or_mean_fill_price() {
        let mut runtime = ValuationRuntime::from_configs(
            &[
                signal_config(
                    "PriceForSize:bid",
                    "PriceForSize",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_qty", Value::from(7)),
                        ("metric", Value::String("bid".to_owned())),
                    ],
                ),
                signal_config(
                    "PriceForSize:ask",
                    "PriceForSize",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_qty", Value::from(7)),
                        ("metric", Value::String("ask".to_owned())),
                    ],
                ),
                signal_config(
                    "PriceForSize:mean",
                    "PriceForSize",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_qty", Value::from(7)),
                        ("metric", Value::String("mean".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        apply_book_from_levels(
            &mut runtime,
            "EX.A",
            vec![(9.0, 5.0), (8.0, 2.0)],
            vec![(10.0, 5.0), (11.0, 2.0)],
        );

        assert_signal_number_close(&runtime, "PriceForSize:bid", 61.0 / 7.0);
        assert_signal_number_close(&runtime, "PriceForSize:ask", 72.0 / 7.0);
        assert_signal_number_close(&runtime, "PriceForSize:mean", 133.0 / 14.0);
    }

    #[test]
    fn price_for_size_single_side_metrics_only_require_the_selected_side() {
        let mut runtime = ValuationRuntime::from_configs(
            &[
                signal_config(
                    "PriceForSize:bid",
                    "PriceForSize",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_qty", Value::from(7)),
                        ("metric", Value::String("bid".to_owned())),
                    ],
                ),
                signal_config(
                    "PriceForSize:ask",
                    "PriceForSize",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_qty", Value::from(7)),
                        ("metric", Value::String("ask".to_owned())),
                    ],
                ),
                signal_config(
                    "PriceForSize:mean",
                    "PriceForSize",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_qty", Value::from(7)),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        apply_book_from_levels(
            &mut runtime,
            "EX.A",
            vec![(9.0, 5.0), (8.0, 2.0)],
            vec![(10.0, 1.0)],
        );

        assert!(runtime.is_valid(&SignalId::from("PriceForSize:bid")));
        assert!(!runtime.is_valid(&SignalId::from("PriceForSize:ask")));
        assert!(!runtime.is_valid(&SignalId::from("PriceForSize:mean")));
    }

    #[test]
    fn price_for_size_can_use_outermost_price_when_out_of_size_is_allowed() {
        let mut runtime = ValuationRuntime::from_configs(
            &[
                signal_config(
                    "PriceForSize:bid",
                    "PriceForSize",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_qty", Value::from(100)),
                        ("metric", Value::String("bid".to_owned())),
                        ("invalid_if_out_of_size", Value::Bool(false)),
                    ],
                ),
                signal_config(
                    "PriceForSize:ask",
                    "PriceForSize",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_qty", Value::from(100)),
                        ("metric", Value::String("ask".to_owned())),
                        ("invalid_if_out_of_size", Value::Bool(false)),
                    ],
                ),
                signal_config(
                    "PriceForSize:mean",
                    "PriceForSize",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_qty", Value::from(100)),
                        ("invalid_if_out_of_size", Value::Bool(false)),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        apply_book_from_levels(
            &mut runtime,
            "EX.A",
            vec![(9.0, 5.0), (8.0, 2.0)],
            vec![(10.0, 1.0)],
        );

        assert_signal_number_close(&runtime, "PriceForSize:bid", 8.05);
        assert_signal_number_close(&runtime, "PriceForSize:ask", 10.0);
        assert_signal_number_close(&runtime, "PriceForSize:mean", 9.025);
        assert!(runtime.is_valid(&SignalId::from("PriceForSize:bid")));
        assert!(runtime.is_valid(&SignalId::from("PriceForSize:ask")));
        assert!(runtime.is_valid(&SignalId::from("PriceForSize:mean")));
    }

    #[test]
    fn price_for_size_rejects_unknown_metric() {
        let error = ValuationRuntime::from_configs(
            &[signal_config(
                "PriceForSize:depth",
                "PriceForSize",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("target_qty", Value::from(7)),
                    ("metric", Value::String("mid".to_owned())),
                ],
            )],
            &SignalRegistry::with_builtins(),
        )
        .unwrap_err();

        assert_eq!(
            error,
            BuildError::InvalidField {
                signal: Some(SignalId::from("PriceForSize:depth")),
                field: "metric".to_owned(),
                message: "must be 'bid', 'ask', or 'mean'".to_owned(),
            }
        );
    }

    #[test]
    fn price_for_size_rejects_non_bool_out_of_size_param() {
        let error = ValuationRuntime::from_configs(
            &[signal_config(
                "PriceForSize:depth",
                "PriceForSize",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("target_qty", Value::from(7)),
                    ("invalid_if_out_of_size", Value::String("false".to_owned())),
                ],
            )],
            &SignalRegistry::with_builtins(),
        )
        .unwrap_err();

        assert_eq!(
            error,
            BuildError::InvalidField {
                signal: Some(SignalId::from("PriceForSize:depth")),
                field: "invalid_if_out_of_size".to_owned(),
                message: "must be a boolean".to_owned(),
            }
        );
    }

    #[test]
    fn price_for_size_max_depth_bps_ignores_far_levels() {
        // 0.5 units of real bids at 100 plus a stray 5-unit bid at 0.02.
        let mut runtime = ValuationRuntime::from_configs(
            &[
                signal_config(
                    "PriceForSize:unbounded",
                    "PriceForSize",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_qty", Value::from(1)),
                        ("metric", Value::String("bid".to_owned())),
                    ],
                ),
                signal_config(
                    "PriceForSize:limited",
                    "PriceForSize",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_qty", Value::from(1)),
                        ("metric", Value::String("bid".to_owned())),
                        ("invalid_if_out_of_size", Value::Bool(false)),
                        ("max_depth_bps", Value::from(50)),
                    ],
                ),
                signal_config(
                    "PriceForSize:limited_strict",
                    "PriceForSize",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_qty", Value::from(1)),
                        ("metric", Value::String("bid".to_owned())),
                        ("max_depth_bps", Value::from(50)),
                    ],
                ),
                signal_config(
                    "PriceForSize:limited_in_size",
                    "PriceForSize",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_qty", Value::from(0.4)),
                        ("metric", Value::String("bid".to_owned())),
                        ("max_depth_bps", Value::from(50)),
                    ],
                ),
                signal_config(
                    "PriceForSize:limited_short_book",
                    "PriceForSize",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("target_qty", Value::from(20)),
                        ("metric", Value::String("ask".to_owned())),
                        ("invalid_if_out_of_size", Value::Bool(false)),
                        ("max_depth_bps", Value::from(50)),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        apply_book_from_levels(
            &mut runtime,
            "EX.A",
            vec![(100.0, 0.5), (0.02, 5.0)],
            vec![(101.0, 10.0)],
        );

        // The stray bid counts as depth, so the unbounded walk stays valid.
        assert_signal_number_close(&runtime, "PriceForSize:unbounded", 50.0 + 0.5 * 0.02);
        assert!(runtime.is_valid(&SignalId::from("PriceForSize:unbounded")));
        assert_signal_number_close(&runtime, "PriceForSize:limited", 50.0 + 0.5 * 99.5);
        assert!(!runtime.is_valid(&SignalId::from("PriceForSize:limited_strict")));
        assert_signal_number_close(&runtime, "PriceForSize:limited_in_size", 100.0);
        // The ask book ends inside the limit, so the shortfall uses its last level.
        assert_signal_number_close(&runtime, "PriceForSize:limited_short_book", 101.0);
    }

    #[test]
    fn price_for_size_rejects_negative_max_depth_bps() {
        let error = ValuationRuntime::from_configs(
            &[signal_config(
                "PriceForSize:depth",
                "PriceForSize",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("target_qty", Value::from(7)),
                    ("metric", Value::String("bid".to_owned())),
                    ("max_depth_bps", Value::from(-1)),
                ],
            )],
            &SignalRegistry::with_builtins(),
        )
        .unwrap_err();

        assert_eq!(
            error,
            BuildError::InvalidField {
                signal: Some(SignalId::from("PriceForSize:depth")),
                field: "max_depth_bps".to_owned(),
                message: "must be non-negative".to_owned(),
            }
        );
    }
}
