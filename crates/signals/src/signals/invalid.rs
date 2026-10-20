//! `Invalid` signal.
//!
//! Parameters: none.
//!
//! Behavior:
//! - Always invalid.
//! - Has no dependencies or feed subscriptions.
//! - Useful as a `Cond` branch when the selected output should become invalid.

use algo_mm_config::SignalConfig;
use algo_mm_core::SignalId;

use crate::{BuildError, Signal, SignalValue, required_id};

#[derive(Clone, Debug)]
struct InvalidSignal {
    id: SignalId,
    value: SignalValue,
}

impl Signal for InvalidSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &[]
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        false
    }
}

pub(crate) fn build_invalid_signal(config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
    Ok(Box::new(InvalidSignal {
        id: required_id(config)?,
        value: SignalValue::default(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{SignalGraph, SignalRegistry, test_support::signal_config};

    #[test]
    fn invalid_is_never_valid() {
        let runtime = SignalGraph::from_configs(
            &[signal_config("Invalid:none", "Invalid", vec![])],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        assert!(!runtime.is_valid(&SignalId::from("Invalid:none")));
        assert_eq!(
            runtime.signal_value(&SignalId::from("Invalid:none")),
            Some(SignalValue::Number(0.0))
        );
    }
}
