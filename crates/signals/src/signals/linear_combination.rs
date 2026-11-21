//! `LinearCombination` signal.
//!
//! Parameters:
//! - `weights`: numeric weights.
//! - `signals`: signal ids to combine, in the same order as `weights`.
//!
//! Behavior:
//! - Recomputes whenever one of the dependent signal values or validities
//!   changes.
//! - Recomputes during the after-packet cleanup phase when any dependency
//!   changed during that phase.
//! - Emits `sum(weights[i] * signals[i])` while every dependency is valid.
//! - Becomes invalid when any dependency is invalid.

use algo_mm_config::SignalConfig;
use algo_mm_core::SignalId;

use crate::{
    BuildError, Dependency, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
    required_f64_array_param, required_id, required_signal_id_array_param,
};

#[derive(Clone, Debug)]
struct LinearCombinationSignal {
    id: SignalId,
    weights: Vec<f64>,
    inputs: Vec<Dependency>,
    dependencies: Vec<SignalId>,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for LinearCombinationSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn resolve_dependencies(&mut self, ctx: &SignalContext) {
        for input in &mut self.inputs {
            input.resolve(ctx);
        }
    }

    fn on_signal_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.recompute(ctx)
    }

    fn on_signal_valid_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        if !self.all_dependencies_valid(ctx) {
            return self.set_number_and_validity(None);
        }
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

impl LinearCombinationSignal {
    fn all_dependencies_valid(&self, ctx: &SignalContext) -> bool {
        self.inputs
            .iter()
            .all(|input| ctx.dependency_is_valid(input))
    }

    fn recompute(&mut self, ctx: &SignalContext) -> SignalUpdate {
        let mut total = 0.0;
        for (weight, input) in self.weights.iter().zip(&self.inputs) {
            let Some(value) = ctx.valid_number(input) else {
                return self.set_number_and_validity(None);
            };
            total += weight * value;
        }
        self.set_number_and_validity(Some(total))
    }
}

impl MutableSignalState for LinearCombinationSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_linear_combination_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    let weights = required_f64_array_param(config, "weights")?;
    let dependencies = required_signal_id_array_param(config, "signals")?;
    if weights.len() != dependencies.len() {
        return Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: "weights".to_owned(),
            message: "weights and signals must have the same length".to_owned(),
        });
    }

    Ok(Box::new(LinearCombinationSignal {
        id: required_id(config)?,
        weights,
        inputs: dependencies.iter().cloned().map(Dependency::new).collect(),
        dependencies,
        value: SignalValue::default(),
        is_valid: false,
    }))
}
