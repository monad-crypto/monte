//! `VolumeClockedEMA` signal.
//!
//! Parameters:
//! - `input`: signal id whose numeric value is sampled.
//! - `weight`: signal id whose non-negative numeric value is the volume
//!   increment for this update.
//! - `half_life`: signal id whose positive numeric value controls the volume
//!   half-life in the same units as `weight`.
//! - `bias_corrected`: optional bool, default `false`.
//!
//! Behavior:
//! - Depends on `input`, `weight`, and `half_life`.
//! - Updates only when `weight` is valid, finite, and positive.
//! - Uses `alpha = 1.0 - 2.0^(-weight / half_life)`.
//! - By default, the first valid positive-weight input initializes the EMA to
//!   the input, and later updates emit `alpha * input + (1.0 - alpha) *
//!   previous`.
//! - With `bias_corrected`, the EMA instead starts from zero and is divided by
//!   the same EMA of a constant 1, so every input keeps its own `alpha` weight
//!   rather than the first standing in for all earlier volume. The first update
//!   still emits the input, and once far more than `half_life` volume has
//!   traded the two forms agree.
//! - Invalidation resets the state; the next update starts over.
//! - A large update has the same effect as many smaller same-price updates
//!   whose weights sum to the same volume.

use algo_mm_config::SignalConfig;
use algo_mm_core::SignalId;

use crate::{
    BuildError, Dependency, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
    optional_bool_param, required_id, required_signal_id_param,
};

#[derive(Clone, Debug)]
struct VolumeClockedEmaSignal {
    id: SignalId,
    input: Dependency,
    weight: Dependency,
    half_life: Dependency,
    bias_corrected: bool,
    /// Zero-started EMAs of `input` and of a constant 1, used only when
    /// `bias_corrected`.
    input_sum: f64,
    weight_sum: f64,
    dependencies: Vec<SignalId>,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for VolumeClockedEmaSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn resolve_dependencies(&mut self, ctx: &SignalContext) {
        self.input.resolve(ctx);
        self.weight.resolve(ctx);
        self.half_life.resolve(ctx);
    }

    fn on_signal_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.update_if_volume_clocked(ctx)
    }

    fn on_signal_valid_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.update_if_volume_clocked(ctx)
    }

    fn on_after_packet_signal_changed(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.update_if_volume_clocked(ctx)
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl VolumeClockedEmaSignal {
    fn update_if_volume_clocked(&mut self, ctx: &SignalContext) -> SignalUpdate {
        let Some(weight) = ctx.valid_finite_number(&self.weight) else {
            return SignalUpdate::none();
        };
        if weight < 0.0 {
            return self.set_number_and_validity(None);
        }
        if weight == 0.0 {
            return SignalUpdate::none();
        }

        let Some(input) = ctx.valid_finite_number(&self.input) else {
            return self.set_number_and_validity(None);
        };
        let Some(half_life) = ctx
            .valid_finite_number(&self.half_life)
            .filter(|value| *value > 0.0)
        else {
            return self.set_number_and_validity(None);
        };

        let alpha = volume_alpha(weight, half_life);
        let next = if self.bias_corrected {
            if !self.is_valid {
                self.input_sum = 0.0;
                self.weight_sum = 0.0;
            }
            self.input_sum = alpha * input + (1.0 - alpha) * self.input_sum;
            self.weight_sum = alpha + (1.0 - alpha) * self.weight_sum;
            self.input_sum / self.weight_sum
        } else if self.is_valid {
            let Some(previous) = self.value.as_f64() else {
                return self.set_number_and_validity(None);
            };
            alpha * input + (1.0 - alpha) * previous
        } else {
            input
        };

        if !next.is_finite() {
            return self.set_number_and_validity(None);
        }
        self.set_number_and_validity(Some(next))
    }
}

impl MutableSignalState for VolumeClockedEmaSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_volume_clocked_ema_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    let input = required_signal_id_param(config, "input")?;
    let weight = required_signal_id_param(config, "weight")?;
    let half_life = required_signal_id_param(config, "half_life")?;
    let bias_corrected = optional_bool_param(config, "bias_corrected", false)?;
    let dependencies = vec![input.clone(), weight.clone(), half_life.clone()];

    Ok(Box::new(VolumeClockedEmaSignal {
        id: required_id(config)?,
        input: Dependency::new(input),
        weight: Dependency::new(weight),
        half_life: Dependency::new(half_life),
        bias_corrected,
        input_sum: 0.0,
        weight_sum: 0.0,
        dependencies,
        value: SignalValue::default(),
        is_valid: false,
    }))
}

fn volume_alpha(weight: f64, half_life: f64) -> f64 {
    -(-std::f64::consts::LN_2 * weight / half_life).exp_m1()
}

#[cfg(test)]
mod tests {
    use crate::{
        SignalGraph, SignalRegistry,
        test_support::{assert_signal_number_close, signal_config},
    };
    use algo_mm_core::{Side, SignalId};
    use algo_mm_feed::{Feed, FeedTradeUpdate, TradeUpdate};
    use serde_json::Value;

    #[test]
    fn large_update_matches_many_small_updates_with_same_total_volume() {
        let mut single = volume_clocked_runtime(10.0);
        let mut split = volume_clocked_runtime(10.0);

        apply_trade(&mut single, 1, 10.0, 1.0);
        single.on_after_packet();
        apply_trade(&mut split, 1, 10.0, 1.0);
        split.on_after_packet();

        apply_trade(&mut single, 2, 20.0, 100.0);
        for timestamp_ns in 2..102 {
            apply_trade(&mut split, timestamp_ns, 20.0, 1.0);
            split.on_after_packet();
        }

        let expected = 20.0 - 10.0 * 2.0_f64.powf(-10.0);
        assert_signal_number_close(&single, "VolumeClockedEMA:trade_price", expected);
        assert_signal_number_close(&split, "VolumeClockedEMA:trade_price", expected);
    }

    #[test]
    fn accepts_decimal_volume_units() {
        let mut runtime = volume_clocked_runtime(2.0);

        apply_trade(&mut runtime, 1, 10.0, 1.0);
        runtime.on_after_packet();
        apply_trade(&mut runtime, 2, 20.0, 0.5);

        let alpha = 1.0 - 2.0_f64.powf(-0.25);
        assert_signal_number_close(
            &runtime,
            "VolumeClockedEMA:trade_price",
            alpha * 20.0 + (1.0 - alpha) * 10.0,
        );
    }

    #[test]
    fn bias_corrected_weights_the_first_input_by_its_own_volume() {
        let mut seeded = volume_clocked_runtime(10.0);
        let mut corrected = bias_corrected_runtime(10.0);

        for runtime in [&mut seeded, &mut corrected] {
            apply_trade(runtime, 1, 1.0, 1.0);
            runtime.on_after_packet();
        }
        // Both emit the first input.
        assert_signal_number_close(&seeded, "VolumeClockedEMA:trade_price", 1.0);
        assert_signal_number_close(&corrected, "VolumeClockedEMA:trade_price", 1.0);

        for runtime in [&mut seeded, &mut corrected] {
            apply_trade(runtime, 2, -1.0, 10.0);
            runtime.on_after_packet();
        }
        let first = 1.0 - 2.0_f64.powf(-0.1);
        let second = 1.0 - 2.0_f64.powf(-1.0);
        // The seeded form gives the first input all the weight the second did
        // not take; the corrected form gives it only its own alpha.
        assert_signal_number_close(
            &seeded,
            "VolumeClockedEMA:trade_price",
            -second + (1.0 - second),
        );
        assert_signal_number_close(
            &corrected,
            "VolumeClockedEMA:trade_price",
            (-second + (1.0 - second) * first) / (second + (1.0 - second) * first),
        );
    }

    #[test]
    fn bias_corrected_large_update_matches_many_small_updates() {
        let mut single = bias_corrected_runtime(10.0);
        let mut split = bias_corrected_runtime(10.0);

        apply_trade(&mut single, 1, 10.0, 1.0);
        single.on_after_packet();
        apply_trade(&mut split, 1, 10.0, 1.0);
        split.on_after_packet();

        apply_trade(&mut single, 2, 20.0, 30.0);
        for timestamp_ns in 2..32 {
            apply_trade(&mut split, timestamp_ns, 20.0, 1.0);
            split.on_after_packet();
        }

        let first = 1.0 - 2.0_f64.powf(-0.1);
        let decay = 2.0_f64.powf(-3.0);
        let expected =
            (20.0 * (1.0 - decay) + 10.0 * first * decay) / ((1.0 - decay) + first * decay);
        assert_signal_number_close(&single, "VolumeClockedEMA:trade_price", expected);
        assert_signal_number_close(&split, "VolumeClockedEMA:trade_price", expected);
    }

    #[test]
    fn negative_weight_invalidates_signal() {
        let runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "Constant:input",
                    "Constant",
                    vec![("value", Value::from(10.0))],
                ),
                signal_config(
                    "Constant:weight",
                    "Constant",
                    vec![("value", Value::from(-1.0))],
                ),
                signal_config(
                    "Constant:half_life",
                    "Constant",
                    vec![("value", Value::from(10.0))],
                ),
                signal_config(
                    "VolumeClockedEMA:a",
                    "VolumeClockedEMA",
                    vec![
                        ("input", Value::String("Constant:input".to_owned())),
                        ("weight", Value::String("Constant:weight".to_owned())),
                        ("half_life", Value::String("Constant:half_life".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        assert!(!runtime.is_valid(&SignalId::from("VolumeClockedEMA:a")));
    }

    fn volume_clocked_runtime(half_life: f64) -> SignalGraph {
        volume_clocked_runtime_with(half_life, false)
    }

    fn bias_corrected_runtime(half_life: f64) -> SignalGraph {
        volume_clocked_runtime_with(half_life, true)
    }

    fn volume_clocked_runtime_with(half_life: f64, bias_corrected: bool) -> SignalGraph {
        let mut ema_params = vec![
            ("input", Value::String("TradeAttrImpulse:price".to_owned())),
            (
                "weight",
                Value::String("TradeAttrImpulse:quantity".to_owned()),
            ),
            ("half_life", Value::String("Constant:half_life".to_owned())),
        ];
        if bias_corrected {
            ema_params.push(("bias_corrected", Value::Bool(true)));
        }
        SignalGraph::from_configs(
            &[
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
                    "Constant:half_life",
                    "Constant",
                    vec![("value", Value::from(half_life))],
                ),
                signal_config(
                    "VolumeClockedEMA:trade_price",
                    "VolumeClockedEMA",
                    ema_params,
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap()
    }

    fn apply_trade(runtime: &mut SignalGraph, timestamp_ns: u64, price: f64, size: f64) {
        let mut feed = Feed::new("EX.A");
        runtime.apply_feed_subscriptions(&mut feed);
        runtime.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            TradeUpdate::new(timestamp_ns, Side::Buy, price, size),
        ));
    }
}
