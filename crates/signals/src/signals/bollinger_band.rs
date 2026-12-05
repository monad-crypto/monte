//! `BollingerBand` signal.
//!
//! Parameters:
//! - `input`: signal id whose numeric value is sampled.
//! - `clock`: signal id controlling when sampling occurs.
//! - `length`: signal id whose numeric value controls smoothing length.
//! - `num_std`: signal id whose non-negative numeric value sets the band
//!   half-width in standard deviations.
//! - `output`: one of `middle`, `upper`, `lower`, or `percent_b`.
//!
//! Behavior:
//! - Samples `input` exactly when `EMA` with the same `input`, `clock`, and
//!   `length` would, using the same `alpha = 2.0 / (max(length, 2.0) + 1.0)`,
//!   so `middle` equals that `EMA`.
//! - Tracks the exponentially weighted variance with the incremental update
//!   `diff = input - previous_mean`,
//!   `variance = (1 - alpha) * (variance + alpha * diff^2)`, which avoids the
//!   cancellation of `EMA(input^2) - EMA(input)^2`. The mean uses `EMA`'s own
//!   arithmetic, so `middle` matches it bit for bit. The first sample sets the
//!   mean to the input and the variance to zero.
//! - `upper` and `lower` are `middle ± num_std * sqrt(variance)`.
//!   `percent_b` is `(input - lower) / (upper - lower)` for the last sampled
//!   input, invalid while the band has zero width.
//! - A clocked update while `input` or `length` is invalid or non-finite
//!   invalidates the output and drops the state, so the next valid sample
//!   starts over, as `EMA` does.
//! - `num_std` is read whenever the output is recomputed; `middle` ignores it.
//!   An invalid, non-finite, or negative `num_std` invalidates the other
//!   outputs without touching the state.

use algo_mm_config::SignalConfig;
use algo_mm_core::SignalId;

use crate::{
    BuildError, Dependency, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
    required_id, required_signal_id_param, required_string_param,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BollingerBandOutput {
    Middle,
    Upper,
    Lower,
    PercentB,
}

#[derive(Clone, Copy, Debug)]
struct BandState {
    mean: f64,
    variance: f64,
    last_input: f64,
}

#[derive(Clone, Debug)]
struct BollingerBandSignal {
    id: SignalId,
    input: Dependency,
    clock: Dependency,
    length: Dependency,
    num_std: Dependency,
    output: BollingerBandOutput,
    dependencies: Vec<SignalId>,
    last_propagation_id: Option<u64>,
    state: Option<BandState>,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for BollingerBandSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn resolve_dependencies(&mut self, ctx: &SignalContext) {
        self.input.resolve(ctx);
        self.clock.resolve(ctx);
        self.length.resolve(ctx);
        self.num_std.resolve(ctx);
    }

    fn on_signal_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.update_once_per_propagation(ctx)
    }

    fn on_signal_valid_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.update_once_per_propagation(ctx)
    }

    fn on_after_packet_signal_changed(&mut self, ctx: &SignalContext) -> SignalUpdate {
        // Never take a new sample during after-packet impulse cleanup; only
        // refresh the published output in case `num_std` changed.
        self.publish(ctx)
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl BollingerBandSignal {
    fn update_once_per_propagation(&mut self, ctx: &SignalContext) -> SignalUpdate {
        let propagation_id = ctx.propagation_id();
        if self.last_propagation_id == Some(propagation_id) {
            return SignalUpdate::none();
        }
        self.last_propagation_id = Some(propagation_id);
        if self.clock_active(ctx) {
            return self.sample(ctx);
        }
        // Only `num_std` can change the output between samples.
        self.publish(ctx)
    }

    fn sample(&mut self, ctx: &SignalContext) -> SignalUpdate {
        let (Some(input), Some(length)) = (
            ctx.valid_finite_number(&self.input),
            ctx.valid_finite_number(&self.length),
        ) else {
            self.state = None;
            return self.set_number_and_validity(None);
        };

        let next_state = match self.state {
            Some(previous) => {
                let alpha = 2.0 / (length.max(2.0) + 1.0);
                let diff = input - previous.mean;
                BandState {
                    mean: alpha * input + (1.0 - alpha) * previous.mean,
                    variance: (1.0 - alpha) * (previous.variance + alpha * diff * diff),
                    last_input: input,
                }
            }
            None => BandState {
                mean: input,
                variance: 0.0,
                last_input: input,
            },
        };
        if !next_state.mean.is_finite() || !next_state.variance.is_finite() {
            self.state = None;
            return self.set_number_and_validity(None);
        }
        self.state = Some(next_state);
        self.publish(ctx)
    }

    fn publish(&mut self, ctx: &SignalContext) -> SignalUpdate {
        let next = self.state.and_then(|state| self.output_value(ctx, state));
        self.set_number_and_validity(next)
    }

    fn output_value(&self, ctx: &SignalContext, state: BandState) -> Option<f64> {
        let half_width = || {
            let num_std = ctx
                .valid_finite_number(&self.num_std)
                .filter(|value| *value >= 0.0)?;
            Some(num_std * state.variance.max(0.0).sqrt())
        };
        let value = match self.output {
            BollingerBandOutput::Middle => state.mean,
            BollingerBandOutput::Upper => state.mean + half_width()?,
            BollingerBandOutput::Lower => state.mean - half_width()?,
            BollingerBandOutput::PercentB => {
                let half_width = half_width()?;
                if half_width <= 0.0 {
                    return None;
                }
                (state.last_input - (state.mean - half_width)) / (2.0 * half_width)
            }
        };
        Some(value).filter(|value| value.is_finite())
    }

    fn clock_active(&self, ctx: &SignalContext) -> bool {
        ctx.valid_finite_number(&self.clock)
            .is_some_and(|value| value != 0.0)
    }
}

impl MutableSignalState for BollingerBandSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_bollinger_band_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    let output = match required_string_param(config, "output")?.as_str() {
        "middle" => BollingerBandOutput::Middle,
        "upper" => BollingerBandOutput::Upper,
        "lower" => BollingerBandOutput::Lower,
        "percent_b" => BollingerBandOutput::PercentB,
        other => {
            return Err(BuildError::InvalidField {
                signal: config.id.clone(),
                field: "output".to_owned(),
                message: format!("must be middle, upper, lower, or percent_b, got {other}"),
            });
        }
    };
    let input = required_signal_id_param(config, "input")?;
    let clock = required_signal_id_param(config, "clock")?;
    let length = required_signal_id_param(config, "length")?;
    let num_std = required_signal_id_param(config, "num_std")?;
    let dependencies = vec![
        input.clone(),
        clock.clone(),
        length.clone(),
        num_std.clone(),
    ];

    Ok(Box::new(BollingerBandSignal {
        id: required_id(config)?,
        input: Dependency::new(input),
        clock: Dependency::new(clock),
        length: Dependency::new(length),
        num_std: Dependency::new(num_std),
        output,
        dependencies,
        last_propagation_id: None,
        state: None,
        value: SignalValue::default(),
        is_valid: false,
    }))
}

#[cfg(test)]
mod tests {
    use crate::{
        BuildError, SignalGraph, SignalRegistry,
        test_support::{apply_book, assert_signal_number_close, signal_config},
    };
    use algo_mm_core::Side;
    use algo_mm_core::SignalId;
    use algo_mm_feed::{Feed, FeedTradeUpdate, TradeUpdate};
    use serde_json::Value;

    const OUTPUTS: [&str; 4] = ["middle", "upper", "lower", "percent_b"];

    fn band_id(output: &str) -> String {
        format!("BollingerBand:{output}")
    }

    fn band_config(output: &str, input: &str, clock: &str) -> algo_mm_config::SignalConfig {
        signal_config(
            &band_id(output),
            "BollingerBand",
            vec![
                ("input", Value::String(input.to_owned())),
                ("clock", Value::String(clock.to_owned())),
                ("length", Value::String("Constant:length".to_owned())),
                ("num_std", Value::String("Constant:num_std".to_owned())),
                ("output", Value::String(output.to_owned())),
            ],
        )
    }

    /// Bands over the midpoint of `EX.A`, clocked by `Constant:clock`, next to
    /// an `EMA` with the same input, clock, and length.
    fn midpoint_runtime(clock: f64, length: f64, num_std: f64) -> SignalGraph {
        let mut configs = vec![
            signal_config(
                "Midpoint:a",
                "Midpoint",
                vec![("instrument", Value::String("EX.A".to_owned()))],
            ),
            signal_config(
                "Constant:clock",
                "Constant",
                vec![("value", Value::from(clock))],
            ),
            signal_config(
                "Constant:length",
                "Constant",
                vec![("value", Value::from(length))],
            ),
            signal_config(
                "Constant:num_std",
                "Constant",
                vec![("value", Value::from(num_std))],
            ),
            signal_config(
                "EMA:a",
                "EMA",
                vec![
                    ("input", Value::String("Midpoint:a".to_owned())),
                    ("clock", Value::String("Constant:clock".to_owned())),
                    ("length", Value::String("Constant:length".to_owned())),
                ],
            ),
        ];
        configs.extend(
            OUTPUTS
                .iter()
                .map(|output| band_config(output, "Midpoint:a", "Constant:clock")),
        );
        SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap()
    }

    fn assert_bands(runtime: &SignalGraph, middle: f64, half_width: f64, percent_b: Option<f64>) {
        assert_signal_number_close(runtime, &band_id("middle"), middle);
        assert_signal_number_close(runtime, &band_id("upper"), middle + half_width);
        assert_signal_number_close(runtime, &band_id("lower"), middle - half_width);
        match percent_b {
            Some(expected) => assert_signal_number_close(runtime, &band_id("percent_b"), expected),
            None => assert!(!runtime.is_valid(&SignalId::from(band_id("percent_b")))),
        }
    }

    #[test]
    fn bands_follow_exponentially_weighted_mean_and_variance() {
        // length 3 -> alpha 0.5.
        let mut runtime = midpoint_runtime(1.0, 3.0, 2.0);

        // First sample: mean 11, variance 0, so percent_b is undefined.
        apply_book(&mut runtime, "EX.A", 10.0, 12.0);
        assert_bands(&runtime, 11.0, 0.0, None);

        // diff 4 -> mean 13, variance 0.5 * (0 + 0.5 * 16) = 4, std 2.
        apply_book(&mut runtime, "EX.A", 14.0, 16.0);
        assert_bands(&runtime, 13.0, 4.0, Some((15.0 - 9.0) / 8.0));

        // diff -6 -> mean 10, variance 0.5 * (4 + 0.5 * 36) = 11.
        apply_book(&mut runtime, "EX.A", 6.0, 8.0);
        let half_width = 2.0 * 11.0_f64.sqrt();
        assert_bands(
            &runtime,
            10.0,
            half_width,
            Some((7.0 - (10.0 - half_width)) / (2.0 * half_width)),
        );
    }

    #[test]
    fn middle_matches_ema() {
        let mut runtime = midpoint_runtime(1.0, 5.0, 2.0);
        for (bid, ask) in [(10.0, 12.0), (11.0, 13.0), (9.0, 10.0), (15.0, 16.0)] {
            apply_book(&mut runtime, "EX.A", bid, ask);
            assert_eq!(
                runtime.signal_value(&SignalId::from(band_id("middle"))),
                runtime.signal_value(&SignalId::from("EMA:a"))
            );
        }
    }

    #[test]
    fn does_not_sample_while_clock_is_zero() {
        let mut runtime = midpoint_runtime(0.0, 3.0, 2.0);

        apply_book(&mut runtime, "EX.A", 10.0, 12.0);

        for output in OUTPUTS {
            assert!(!runtime.is_valid(&SignalId::from(band_id(output))));
        }
    }

    #[test]
    fn zero_num_std_collapses_the_band() {
        let mut runtime = midpoint_runtime(1.0, 3.0, 0.0);

        apply_book(&mut runtime, "EX.A", 10.0, 12.0);
        apply_book(&mut runtime, "EX.A", 14.0, 16.0);

        assert_bands(&runtime, 13.0, 0.0, None);
    }

    #[test]
    fn negative_num_std_invalidates_all_but_middle() {
        let mut runtime = midpoint_runtime(1.0, 3.0, -1.0);

        apply_book(&mut runtime, "EX.A", 10.0, 12.0);
        apply_book(&mut runtime, "EX.A", 14.0, 16.0);

        assert_signal_number_close(&runtime, &band_id("middle"), 13.0);
        for output in ["upper", "lower", "percent_b"] {
            assert!(!runtime.is_valid(&SignalId::from(band_id(output))));
        }
    }

    #[test]
    fn samples_once_per_trade_and_holds_through_impulse_cleanup() {
        let configs = vec![
            signal_config(
                "TradeAttrImpulse:price",
                "TradeAttrImpulse",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("attr", Value::String("price".to_owned())),
                ],
            ),
            signal_config(
                "TradeAttrImpulse:quantity",
                "TradeAttrImpulse",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("attr", Value::String("quantity".to_owned())),
                ],
            ),
            signal_config(
                "Expression:clock",
                "Expression",
                vec![
                    ("expression", Value::String("s0 != 0".to_owned())),
                    (
                        "signals",
                        Value::Array(vec![Value::String("TradeAttrImpulse:quantity".to_owned())]),
                    ),
                ],
            ),
            signal_config(
                "Constant:length",
                "Constant",
                vec![("value", Value::from(3.0))],
            ),
            signal_config(
                "Constant:num_std",
                "Constant",
                vec![("value", Value::from(2.0))],
            ),
            band_config("middle", "TradeAttrImpulse:price", "Expression:clock"),
            band_config("upper", "TradeAttrImpulse:price", "Expression:clock"),
            band_config("lower", "TradeAttrImpulse:price", "Expression:clock"),
            band_config("percent_b", "TradeAttrImpulse:price", "Expression:clock"),
        ];
        let mut runtime =
            SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap();

        apply_trade(&mut runtime, 1, 10.0);
        runtime.on_after_packet();
        assert_bands(&runtime, 10.0, 0.0, None);

        // Same arithmetic as the midpoint test: mean 12, variance 4, std 2.
        apply_trade(&mut runtime, 2, 14.0);
        assert_bands(&runtime, 12.0, 4.0, Some((14.0 - 8.0) / 8.0));

        // Cleanup zeroes the price impulse and the clock; the band holds.
        runtime.on_after_packet();
        assert_bands(&runtime, 12.0, 4.0, Some((14.0 - 8.0) / 8.0));
    }

    #[test]
    fn validity_only_clock_tick_samples_bollinger_band() {
        let mut configs = vec![
            signal_config(
                "Midpoint:a",
                "Midpoint",
                vec![("instrument", Value::String("EX.B".to_owned()))],
            ),
            signal_config(
                "TradeAttrImpulse:qty",
                "TradeAttrImpulse",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("attr", Value::String("quantity".to_owned())),
                ],
            ),
            signal_config(
                "Constant:one",
                "Constant",
                vec![("value", Value::from(1.0))],
            ),
            signal_config("Invalid:off", "Invalid", vec![]),
            signal_config(
                "Cond:clock",
                "Cond",
                vec![
                    (
                        "condition",
                        Value::String("TradeAttrImpulse:qty".to_owned()),
                    ),
                    ("signal_if_true", Value::String("Constant:one".to_owned())),
                    ("signal_if_false", Value::String("Invalid:off".to_owned())),
                ],
            ),
            signal_config(
                "Constant:length",
                "Constant",
                vec![("value", Value::from(3.0))],
            ),
            signal_config(
                "Constant:num_std",
                "Constant",
                vec![("value", Value::from(2.0))],
            ),
        ];
        configs.extend(
            OUTPUTS
                .iter()
                .map(|output| band_config(output, "Midpoint:a", "Cond:clock")),
        );
        let mut runtime =
            SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap();

        apply_book(&mut runtime, "EX.B", 10.0, 12.0);
        runtime.on_after_packet();
        apply_trade(&mut runtime, 1, 100.0);
        runtime.on_after_packet();
        assert_bands(&runtime, 11.0, 0.0, None);

        // Next trade flips Cond:clock invalid -> valid with the same value (1.0).
        apply_book(&mut runtime, "EX.B", 14.0, 16.0);
        runtime.on_after_packet();
        apply_trade(&mut runtime, 2, 100.0);
        runtime.on_after_packet();
        assert_bands(&runtime, 13.0, 4.0, Some((15.0 - 9.0) / 8.0));
    }

    #[test]
    fn variance_overflow_invalidates_and_resets_state() {
        let mut runtime = midpoint_runtime(1.0, 3.0, 2.0);

        // First sample at 1e200 is finite.
        apply_book(&mut runtime, "EX.A", 1e200, 1e200);
        assert!(runtime.is_valid(&SignalId::from(band_id("middle"))));

        // Second sample at 2e200 has diff = 1e200 -> diff * diff overflows to inf.
        // All outputs including middle must invalidate and clear state.
        apply_book(&mut runtime, "EX.A", 2e200, 2e200);
        for output in OUTPUTS {
            assert!(
                !runtime.is_valid(&SignalId::from(band_id(output))),
                "{output} should be invalid after variance overflow"
            );
        }

        // Next finite sample restarts cleanly with zero variance.
        apply_book(&mut runtime, "EX.A", 10.0, 12.0);
        assert_bands(&runtime, 11.0, 0.0, None);
    }

    #[test]
    fn after_packet_impulse_reset_does_not_double_sample_with_persistent_clock() {
        let mut configs = vec![
            signal_config(
                "TradeAttrImpulse:price",
                "TradeAttrImpulse",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("attr", Value::String("price".to_owned())),
                ],
            ),
            signal_config(
                "Constant:clock",
                "Constant",
                vec![("value", Value::from(1.0))],
            ),
            signal_config(
                "Constant:length",
                "Constant",
                vec![("value", Value::from(3.0))],
            ),
            signal_config(
                "Constant:num_std",
                "Constant",
                vec![("value", Value::from(2.0))],
            ),
        ];
        configs.extend(
            OUTPUTS
                .iter()
                .map(|output| band_config(output, "TradeAttrImpulse:price", "Constant:clock")),
        );
        let mut runtime =
            SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap();

        apply_trade(&mut runtime, 1, 100.0);
        let middle_before = runtime.signal_value(&SignalId::from(band_id("middle")));
        let upper_before = runtime.signal_value(&SignalId::from(band_id("upper")));

        runtime.on_after_packet();
        assert_eq!(
            runtime.signal_value(&SignalId::from(band_id("middle"))),
            middle_before
        );
        assert_eq!(
            runtime.signal_value(&SignalId::from(band_id("upper"))),
            upper_before
        );
    }

    #[test]
    fn rejects_unknown_output() {
        let configs = vec![
            signal_config("Constant:x", "Constant", vec![("value", Value::from(1.0))]),
            signal_config(
                "BollingerBand:bad",
                "BollingerBand",
                vec![
                    ("input", Value::String("Constant:x".to_owned())),
                    ("clock", Value::String("Constant:x".to_owned())),
                    ("length", Value::String("Constant:x".to_owned())),
                    ("num_std", Value::String("Constant:x".to_owned())),
                    ("output", Value::String("width".to_owned())),
                ],
            ),
        ];
        let error = SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins())
            .err()
            .expect("unknown output should fail to build");
        assert!(
            matches!(&error, BuildError::InvalidField { field, .. } if field == "output"),
            "unexpected error: {error:?}"
        );
    }

    fn apply_trade(runtime: &mut SignalGraph, timestamp_ns: u64, price: f64) {
        let mut feed = Feed::new("EX.A");
        runtime.apply_feed_subscriptions(&mut feed);
        runtime.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            TradeUpdate::new(timestamp_ns, Side::Buy, price, 1.0),
        ));
    }
}
