//! `Constant` signal.
//!
//! Parameters:
//! - `value`: numeric value to emit.
//!
//! Behavior:
//! - Always emits `value`.
//! - Starts valid and remains valid.
//! - Has no dependencies or feed subscriptions.

use algo_mm_config::SignalConfig;
use algo_mm_core::SignalId;

use crate::{
    BuildError, Signal, SignalContext, SignalUpdate, SignalValue, required_f64_param, required_id,
};

#[derive(Clone, Debug)]
struct ConstantSignal {
    id: SignalId,
    value: SignalValue,
}

impl Signal for ConstantSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &[]
    }

    fn on_signal_update(&mut self, _ctx: &SignalContext) -> SignalUpdate {
        SignalUpdate::none()
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        true
    }
}

pub(crate) fn build_constant_signal(config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
    Ok(Box::new(ConstantSignal {
        id: required_id(config)?,
        value: SignalValue::Number(required_f64_param(config, "value")?),
    }))
}
