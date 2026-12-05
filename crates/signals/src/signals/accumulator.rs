//! `Accumulator` signal.
//!
//! Parameters:
//! - `input_signal`: numeric signal to add into the rolling accumulator.
//! - `snap_signal`: numeric signal that controls whether to add `input_signal`.
//! - `reset_signal`: optional numeric signal that controls whether to reset the
//!   accumulator to zero.
//!
//! Behavior:
//! - Starts valid at `0.0`.
//! - During the pre-reset end-of-packet phase, if `reset_signal` is present and
//!   nonzero, resets the rolling value to `0.0`.
//! - Otherwise, if `snap_signal` is nonzero, adds `input_signal` to the rolling
//!   value.
//! - Treats missing, invalid, or non-numeric required signal values as invalid.

use algo_mm_config::SignalConfig;
use algo_mm_core::SignalId;
use serde_json::Value;

use crate::{
    BuildError, Dependency, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
    required_id, required_signal_id_param,
};

#[derive(Clone, Debug)]
struct AccumulatorSignal {
    id: SignalId,
    input_signal: Dependency,
    snap_signal: Dependency,
    reset_signal: Option<Dependency>,
    dependencies: Vec<SignalId>,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for AccumulatorSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn before_end_of_packet_subscribed(&self) -> bool {
        true
    }

    fn resolve_dependencies(&mut self, ctx: &SignalContext) {
        self.input_signal.resolve(ctx);
        self.snap_signal.resolve(ctx);
        if let Some(reset_signal) = &mut self.reset_signal {
            reset_signal.resolve(ctx);
        }
    }

    fn on_before_end_of_packet(&mut self, ctx: &SignalContext) -> SignalUpdate {
        let reset = match &self.reset_signal {
            Some(signal) => match nonzero(ctx, signal) {
                Some(value) => value,
                None => return self.set_number_and_validity(None),
            },
            None => false,
        };
        if reset {
            return self.set_number_and_validity(Some(0.0));
        }

        let Some(snap) = nonzero(ctx, &self.snap_signal) else {
            return self.set_number_and_validity(None);
        };
        let mut next = self.value.as_f64().unwrap_or(0.0);
        if snap {
            let Some(input) = ctx.valid_finite_number(&self.input_signal) else {
                return self.set_number_and_validity(None);
            };
            next += input;
        }
        if !next.is_finite() {
            return self.set_number_and_validity(None);
        }
        self.set_number_and_validity(Some(next))
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl MutableSignalState for AccumulatorSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_accumulator_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    let input_signal = required_signal_id_param(config, "input_signal")?;
    let snap_signal = required_signal_id_param(config, "snap_signal")?;
    let reset_signal = optional_signal_id_param(config, "reset_signal")?;
    let mut dependencies = vec![input_signal.clone(), snap_signal.clone()];
    if let Some(reset_signal) = &reset_signal {
        dependencies.push(reset_signal.clone());
    }

    Ok(Box::new(AccumulatorSignal {
        id: required_id(config)?,
        input_signal: Dependency::new(input_signal),
        snap_signal: Dependency::new(snap_signal),
        reset_signal: reset_signal.map(Dependency::new),
        dependencies,
        value: SignalValue::default(),
        is_valid: true,
    }))
}

fn optional_signal_id_param(
    config: &SignalConfig,
    field: &str,
) -> Result<Option<SignalId>, BuildError> {
    match config.params.get(field) {
        Some(Value::String(value)) => Ok(Some(SignalId::from(value.as_str()))),
        Some(Value::Null) | None => Ok(None),
        Some(_) => Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: field.to_owned(),
            message: "must be a signal id string or null".to_owned(),
        }),
    }
}

fn nonzero(ctx: &SignalContext, dependency: &Dependency) -> Option<bool> {
    ctx.valid_finite_number(dependency)
        .map(|value| value != 0.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        SignalGraph, SignalRegistry,
        test_support::{assert_notification, assert_signal_number_close, signal_config},
    };
    use algo_mm_feed::{Feed, FeedTradeUpdate, TradeUpdate};
    use serde_json::Value;

    #[test]
    fn accumulates_input_when_snap_is_nonzero_before_end_of_packet_reset() {
        let mut runtime = sample_runtime(7.0, 1.0, None);

        assert_signal_number_close(&runtime, "Accumulator:x", 0.0);

        let updates = runtime.on_before_end_of_packet();

        assert_notification(&updates, "Accumulator:x", true, false);
        assert_signal_number_close(&runtime, "Accumulator:x", 7.0);

        let updates = runtime.on_before_end_of_packet();

        assert_notification(&updates, "Accumulator:x", true, false);
        assert_signal_number_close(&runtime, "Accumulator:x", 14.0);
    }

    #[test]
    fn does_not_accumulate_when_snap_is_zero() {
        let mut runtime = sample_runtime(7.0, 0.0, None);

        let updates = runtime.on_before_end_of_packet();

        assert!(updates.is_empty());
        assert_signal_number_close(&runtime, "Accumulator:x", 0.0);
    }

    #[test]
    fn reset_signal_resets_to_zero() {
        let mut runtime = SignalGraph::from_configs(
            &[
                constant("Constant:input", 7.0),
                constant("Constant:snap", 1.0),
                signal_config(
                    "TradeAttrImpulse:reset",
                    "TradeAttrImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("signed_quantity".to_owned())),
                    ],
                ),
                signal_config(
                    "Accumulator:x",
                    "Accumulator",
                    vec![
                        ("input_signal", Value::String("Constant:input".to_owned())),
                        ("snap_signal", Value::String("Constant:snap".to_owned())),
                        (
                            "reset_signal",
                            Value::String("TradeAttrImpulse:reset".to_owned()),
                        ),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        runtime.on_before_end_of_packet();
        assert_signal_number_close(&runtime, "Accumulator:x", 7.0);

        let mut feed = Feed::new("EX.A");
        runtime.apply_feed_subscriptions(&mut feed);
        runtime.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            TradeUpdate::new(1, algo_mm_core::Side::Buy, 1.0, 1.0),
        ));
        let updates = runtime.on_before_end_of_packet();

        assert_notification(&updates, "Accumulator:x", true, false);
        assert_signal_number_close(&runtime, "Accumulator:x", 0.0);
    }

    #[test]
    fn reset_signal_can_be_null_or_missing() {
        SignalGraph::from_configs(
            &[
                constant("Constant:input", 1.0),
                constant("Constant:snap", 1.0),
                signal_config(
                    "Accumulator:null_reset",
                    "Accumulator",
                    vec![
                        ("input_signal", Value::String("Constant:input".to_owned())),
                        ("snap_signal", Value::String("Constant:snap".to_owned())),
                        ("reset_signal", Value::Null),
                    ],
                ),
                signal_config(
                    "Accumulator:missing_reset",
                    "Accumulator",
                    vec![
                        ("input_signal", Value::String("Constant:input".to_owned())),
                        ("snap_signal", Value::String("Constant:snap".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
    }

    #[test]
    fn updates_downstream_dependencies_from_before_end_of_packet() {
        let mut runtime = SignalGraph::from_configs(
            &[
                constant("Constant:input", 7.0),
                constant("Constant:snap", 1.0),
                signal_config(
                    "Accumulator:x",
                    "Accumulator",
                    vec![
                        ("input_signal", Value::String("Constant:input".to_owned())),
                        ("snap_signal", Value::String("Constant:snap".to_owned())),
                    ],
                ),
                signal_config(
                    "LinearCombination:dependent",
                    "LinearCombination",
                    vec![
                        ("weights", Value::Array(vec![Value::from(2.0)])),
                        (
                            "signals",
                            Value::Array(vec![Value::String("Accumulator:x".to_owned())]),
                        ),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        let updates = runtime.on_before_end_of_packet();

        assert_notification(&updates, "Accumulator:x", true, false);
        assert_notification(&updates, "LinearCombination:dependent", true, false);
        assert_signal_number_close(&runtime, "LinearCombination:dependent", 14.0);
    }

    #[test]
    fn rejects_unknown_snap_dependency() {
        let err = SignalGraph::from_configs(
            &[
                constant("Constant:input", 1.0),
                signal_config(
                    "Accumulator:x",
                    "Accumulator",
                    vec![
                        ("input_signal", Value::String("Constant:input".to_owned())),
                        ("snap_signal", Value::String("Constant:missing".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap_err();

        assert!(format!("{err}").contains("unknown"));
    }

    #[test]
    fn overflow_invalidates_accumulator_instead_of_emitting_infinity() {
        let mut runtime = sample_runtime(1e308, 1.0, None);

        runtime.on_before_end_of_packet();
        assert!(runtime.is_valid(&SignalId::from("Accumulator:x")));
        assert_signal_number_close(&runtime, "Accumulator:x", 1e308);

        // Adding 1e308 again overflows f64 to +inf -> must invalidate cleanly.
        runtime.on_before_end_of_packet();
        assert!(!runtime.is_valid(&SignalId::from("Accumulator:x")));
    }

    #[test]
    fn nan_snap_or_reset_invalidates_accumulator() {
        #[derive(Clone, Debug)]
        struct FixedSignal {
            id: SignalId,
            value: f64,
        }

        impl Signal for FixedSignal {
            fn id(&self) -> &SignalId {
                &self.id
            }

            fn dependencies(&self) -> &[SignalId] {
                &[]
            }

            fn value(&self) -> SignalValue {
                SignalValue::Number(self.value)
            }

            fn is_valid(&self) -> bool {
                true
            }
        }

        let mut registry = SignalRegistry::with_builtins();
        registry.register("TestNaN", |config| {
            Ok(Box::new(FixedSignal {
                id: required_id(config)?,
                value: f64::NAN,
            }))
        });

        let mut runtime = SignalGraph::from_configs(
            &[
                constant("Constant:input", 7.0),
                signal_config("TestNaN:snap", "TestNaN", vec![]),
                signal_config(
                    "Accumulator:nan_snap",
                    "Accumulator",
                    vec![
                        ("input_signal", Value::String("Constant:input".to_owned())),
                        ("snap_signal", Value::String("TestNaN:snap".to_owned())),
                    ],
                ),
                constant("Constant:snap", 1.0),
                signal_config("TestNaN:reset", "TestNaN", vec![]),
                signal_config(
                    "Accumulator:nan_reset",
                    "Accumulator",
                    vec![
                        ("input_signal", Value::String("Constant:input".to_owned())),
                        ("snap_signal", Value::String("Constant:snap".to_owned())),
                        ("reset_signal", Value::String("TestNaN:reset".to_owned())),
                    ],
                ),
            ],
            &registry,
        )
        .unwrap();

        runtime.on_before_end_of_packet();
        assert!(!runtime.is_valid(&SignalId::from("Accumulator:nan_snap")));
        assert!(!runtime.is_valid(&SignalId::from("Accumulator:nan_reset")));
    }

    fn sample_runtime(input: f64, snap: f64, reset: Option<f64>) -> SignalGraph {
        let mut accumulator_params = vec![
            ("input_signal", Value::String("Constant:input".to_owned())),
            ("snap_signal", Value::String("Constant:snap".to_owned())),
        ];
        if reset.is_some() {
            accumulator_params.push(("reset_signal", Value::String("Constant:reset".to_owned())));
        }

        SignalGraph::from_configs(
            &[
                constant("Constant:input", input),
                constant("Constant:snap", snap),
                constant("Constant:reset", reset.unwrap_or(0.0)),
                signal_config("Accumulator:x", "Accumulator", accumulator_params),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap()
    }

    fn constant(id: &str, value: f64) -> SignalConfig {
        signal_config(id, "Constant", vec![("value", Value::from(value))])
    }
}
