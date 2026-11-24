//! `Cond` signal.
//!
//! Parameters:
//! - `condition`: signal id whose numeric value is compared to zero.
//! - `signal_if_true`: signal id to emit when `condition != 0.0`.
//! - `signal_if_false`: signal id to emit when `condition == 0.0`.
//!
//! Behavior:
//! - Depends on `condition`, `signal_if_true`, and `signal_if_false`.
//! - Recomputes whenever any dependency value or validity changes.
//! - Emits `signal_if_true` when `condition` is nonzero, otherwise emits
//!   `signal_if_false`.
//! - Is valid only when `condition` and the selected branch are valid.
//! - Recomputes during after-packet cleanup when any dependency changes during
//!   that phase.

use algo_mm_config::SignalConfig;
use algo_mm_core::SignalId;

use crate::{
    BuildError, Dependency, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
    required_id, required_signal_id_param,
};

#[derive(Clone, Debug)]
struct CondSignal {
    id: SignalId,
    condition: Dependency,
    signal_if_true: Dependency,
    signal_if_false: Dependency,
    dependencies: Vec<SignalId>,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for CondSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn resolve_dependencies(&mut self, ctx: &SignalContext) {
        self.condition.resolve(ctx);
        self.signal_if_true.resolve(ctx);
        self.signal_if_false.resolve(ctx);
    }

    fn on_signal_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.recompute(ctx)
    }

    fn on_signal_valid_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.recompute(ctx)
    }

    fn on_after_packet_signal_changed(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.recompute(ctx)
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl CondSignal {
    fn recompute(&mut self, ctx: &SignalContext) -> SignalUpdate {
        let Some(condition) = ctx.valid_number(&self.condition) else {
            return self.set_number_and_validity(None);
        };
        let selected = if condition != 0.0 {
            &self.signal_if_true
        } else {
            &self.signal_if_false
        };
        self.set_number_and_validity(ctx.valid_number(selected))
    }
}

impl MutableSignalState for CondSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_cond_signal(config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
    let condition = required_signal_id_param(config, "condition")?;
    let signal_if_true = required_signal_id_param(config, "signal_if_true")?;
    let signal_if_false = required_signal_id_param(config, "signal_if_false")?;
    let dependencies = vec![
        condition.clone(),
        signal_if_true.clone(),
        signal_if_false.clone(),
    ];

    Ok(Box::new(CondSignal {
        id: required_id(config)?,
        condition: Dependency::new(condition),
        signal_if_true: Dependency::new(signal_if_true),
        signal_if_false: Dependency::new(signal_if_false),
        dependencies,
        value: SignalValue::default(),
        is_valid: false,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        SignalGraph, SignalRegistry,
        test_support::{assert_notification, signal_config},
    };
    use algo_mm_core::Side;
    use algo_mm_feed::{Feed, FeedTradeUpdate, TradeUpdate};
    use serde_json::Value;

    #[test]
    fn cond_selects_branch_from_nonzero_condition() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "TradeAttrImpulse:signed_quantity",
                    "TradeAttrImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("signed_quantity".to_owned())),
                    ],
                ),
                signal_config(
                    "Constant:true",
                    "Constant",
                    vec![("value", Value::from(1.0))],
                ),
                signal_config(
                    "Constant:false",
                    "Constant",
                    vec![("value", Value::from(0.0))],
                ),
                signal_config(
                    "Cond:is_trade",
                    "Cond",
                    vec![
                        (
                            "condition",
                            Value::String("TradeAttrImpulse:signed_quantity".to_owned()),
                        ),
                        ("signal_if_true", Value::String("Constant:true".to_owned())),
                        (
                            "signal_if_false",
                            Value::String("Constant:false".to_owned()),
                        ),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        assert!(runtime.is_valid(&SignalId::from("Cond:is_trade")));
        assert_eq!(
            runtime.signal_value(&SignalId::from("Cond:is_trade")),
            Some(SignalValue::Number(0.0))
        );

        let mut feed = Feed::new("EX.A");
        runtime.apply_feed_subscriptions(&mut feed);
        let updates = runtime.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            TradeUpdate::new(1, Side::Buy, 10.25, 7.5),
        ));

        assert_notification(&updates, "Cond:is_trade", true, false);
        assert_eq!(
            runtime.signal_value(&SignalId::from("Cond:is_trade")),
            Some(SignalValue::Number(1.0))
        );

        let updates = runtime.on_after_packet();

        assert_notification(&updates, "Cond:is_trade", true, false);
        assert_eq!(
            runtime.signal_value(&SignalId::from("Cond:is_trade")),
            Some(SignalValue::Number(0.0))
        );
    }

    #[test]
    fn cond_validity_follows_selected_branch() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "TradeAttrImpulse:signed_quantity",
                    "TradeAttrImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("signed_quantity".to_owned())),
                    ],
                ),
                signal_config(
                    "Constant:selected",
                    "Constant",
                    vec![("value", Value::from(7.0))],
                ),
                signal_config("Invalid:none", "Invalid", vec![]),
                signal_config(
                    "Cond:maybe_selected",
                    "Cond",
                    vec![
                        (
                            "condition",
                            Value::String("TradeAttrImpulse:signed_quantity".to_owned()),
                        ),
                        (
                            "signal_if_true",
                            Value::String("Constant:selected".to_owned()),
                        ),
                        ("signal_if_false", Value::String("Invalid:none".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        assert!(!runtime.is_valid(&SignalId::from("Cond:maybe_selected")));

        let mut feed = Feed::new("EX.A");
        runtime.apply_feed_subscriptions(&mut feed);
        let updates = runtime.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            TradeUpdate::new(1, Side::Buy, 10.25, 7.5),
        ));

        assert_notification(&updates, "Cond:maybe_selected", true, true);
        assert!(runtime.is_valid(&SignalId::from("Cond:maybe_selected")));
        assert_eq!(
            runtime.signal_value(&SignalId::from("Cond:maybe_selected")),
            Some(SignalValue::Number(7.0))
        );

        let updates = runtime.on_after_packet();

        assert_notification(&updates, "Cond:maybe_selected", false, true);
        assert!(!runtime.is_valid(&SignalId::from("Cond:maybe_selected")));
        assert_eq!(
            runtime.signal_value(&SignalId::from("Cond:maybe_selected")),
            Some(SignalValue::Number(7.0))
        );
    }
}
