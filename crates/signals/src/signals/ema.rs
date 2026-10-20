//! `EMA` signal.
//!
//! Parameters:
//! - `input`: signal id whose numeric value is sampled.
//! - `clock`: signal id controlling when sampling occurs.
//! - `length`: signal id whose numeric value controls smoothing length.
//!
//! Behavior:
//! - Depends on `input`, `clock`, and `length`.
//! - Updates only when `clock` is valid and nonzero.
//! - Uses `length = max(length, 2.0)` and `alpha = 2.0 / (length + 1.0)`.
//! - The first valid clocked input initializes the EMA to the input value.
//! - On later clocked inputs, emits `alpha * input + (1.0 - alpha) * previous`.
//! - Keeps the previous EMA value on packets where `clock` is zero or invalid.
//! - Becomes invalid if a clocked update occurs while `input` or `length` is
//!   invalid or non-finite.

use algo_mm_config::SignalConfig;
use algo_mm_core::SignalId;

use crate::{
    BuildError, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue, required_id,
    required_signal_id_param,
};

#[derive(Clone, Debug)]
struct EmaSignal {
    id: SignalId,
    input: SignalId,
    clock: SignalId,
    length: SignalId,
    dependencies: Vec<SignalId>,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for EmaSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn on_signal_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.update_if_clocked(ctx)
    }

    fn on_signal_valid_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        if !self.clock_active(ctx) {
            return SignalUpdate::none();
        }
        if !self.dependencies_usable(ctx) {
            return self.set_number_and_validity(None);
        }
        if !self.is_valid {
            return self.update_if_clocked(ctx);
        }
        SignalUpdate::none()
    }

    fn on_after_packet_signal_changed(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.update_if_clocked(ctx)
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl EmaSignal {
    fn update_if_clocked(&mut self, ctx: &SignalContext) -> SignalUpdate {
        if !self.clock_active(ctx) {
            return SignalUpdate::none();
        }

        let Some(input) = ctx.number(&self.input).filter(|value| value.is_finite()) else {
            return self.set_number_and_validity(None);
        };
        if !ctx.is_valid(&self.input) {
            return self.set_number_and_validity(None);
        }

        let Some(length) = ctx.number(&self.length).filter(|value| value.is_finite()) else {
            return self.set_number_and_validity(None);
        };
        if !ctx.is_valid(&self.length) {
            return self.set_number_and_validity(None);
        }

        let next = if self.is_valid {
            let Some(previous) = self.value.as_f64() else {
                return self.set_number_and_validity(None);
            };
            let length = length.max(2.0);
            let alpha = 2.0 / (length + 1.0);
            alpha * input + (1.0 - alpha) * previous
        } else {
            input
        };
        self.set_number_and_validity(Some(next))
    }

    fn clock_active(&self, ctx: &SignalContext) -> bool {
        ctx.is_valid(&self.clock)
            && ctx
                .number(&self.clock)
                .filter(|value| value.is_finite())
                .map(|value| value != 0.0)
                .unwrap_or(false)
    }

    fn dependencies_usable(&self, ctx: &SignalContext) -> bool {
        ctx.is_valid(&self.input)
            && ctx
                .number(&self.input)
                .map(|value| value.is_finite())
                .unwrap_or(false)
            && ctx.is_valid(&self.length)
            && ctx
                .number(&self.length)
                .map(|value| value.is_finite())
                .unwrap_or(false)
    }
}

impl MutableSignalState for EmaSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_ema_signal(config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
    let input = required_signal_id_param(config, "input")?;
    let clock = required_signal_id_param(config, "clock")?;
    let length = required_signal_id_param(config, "length")?;
    let dependencies = vec![input.clone(), clock.clone(), length.clone()];

    Ok(Box::new(EmaSignal {
        id: required_id(config)?,
        input,
        clock,
        length,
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
        test_support::{apply_book, signal_config},
    };
    use serde_json::Value;

    #[test]
    fn ema_updates_when_clock_is_nonzero() {
        let mut runtime = ema_runtime(1.0, 3.0);

        apply_book(&mut runtime, "EX.A", 10.0, 12.0);
        assert_eq!(
            runtime.signal_value(&SignalId::from("EMA:a")),
            Some(SignalValue::Number(11.0))
        );
        assert!(runtime.is_valid(&SignalId::from("EMA:a")));

        apply_book(&mut runtime, "EX.A", 14.0, 16.0);
        assert_eq!(
            runtime.signal_value(&SignalId::from("EMA:a")),
            Some(SignalValue::Number(13.0))
        );
    }

    #[test]
    fn ema_clamps_length_to_two() {
        let mut runtime = ema_runtime(1.0, 1.0);

        apply_book(&mut runtime, "EX.A", 10.0, 12.0);
        apply_book(&mut runtime, "EX.A", 14.0, 16.0);

        let Some(SignalValue::Number(value)) = runtime.signal_value(&SignalId::from("EMA:a"))
        else {
            panic!("EMA should have a numeric value");
        };
        assert!((value - 13.666_666_666_666_666).abs() < 1e-12);
    }

    #[test]
    fn ema_does_not_update_when_clock_is_zero() {
        let mut runtime = ema_runtime(0.0, 3.0);

        apply_book(&mut runtime, "EX.A", 10.0, 12.0);

        assert!(!runtime.is_valid(&SignalId::from("EMA:a")));
    }

    fn ema_runtime(clock: f64, length: f64) -> SignalGraph {
        let configs = [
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
                "EMA:a",
                "EMA",
                vec![
                    ("input", Value::String("Midpoint:a".to_owned())),
                    ("clock", Value::String("Constant:clock".to_owned())),
                    ("length", Value::String("Constant:length".to_owned())),
                ],
            ),
        ];
        SignalGraph::from_configs(&configs, &SignalRegistry::with_builtins()).unwrap()
    }
}
