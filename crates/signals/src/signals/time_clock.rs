//! `TimeClock` signal.
//!
//! Parameters:
//! - `interval_seconds`: positive clock interval in seconds.
//!
//! Behavior:
//! - Emits `1.0` when the runtime receives a time-clock event whose timestamp
//!   lands on the configured interval grid.
//! - Starts valid at `0.0`.
//! - Resets to `0.0` when the runtime runs time-clock cleanup.

use algo_mm_config::SignalConfig;
use algo_mm_core::SignalId;

use crate::{
    BuildError, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
    required_f64_param, required_id,
};

#[derive(Clone, Debug)]
struct TimeClockSignal {
    id: SignalId,
    interval_ns: u64,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for TimeClockSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &[]
    }

    fn time_clock_subscribed(&self) -> bool {
        true
    }

    fn on_time_clock(&mut self, _ctx: &SignalContext, timestamp_ns: u64) -> SignalUpdate {
        if timestamp_ns % self.interval_ns == 0 {
            self.set_number_and_validity(Some(1.0))
        } else {
            SignalUpdate::none()
        }
    }

    fn on_time_clock_cleanup(&mut self, _ctx: &SignalContext) -> SignalUpdate {
        self.set_number_and_validity(Some(0.0))
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl MutableSignalState for TimeClockSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_time_clock_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    let interval_seconds = required_f64_param(config, "interval_seconds")?;
    if !interval_seconds.is_finite() || interval_seconds <= 0.0 {
        return Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: "interval_seconds".to_owned(),
            message: "must be positive and finite".to_owned(),
        });
    }
    let interval_ns = (interval_seconds * 1_000_000_000.0).round();
    if !interval_ns.is_finite() || interval_ns < 1.0 || interval_ns > u64::MAX as f64 {
        return Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: "interval_seconds".to_owned(),
            message: "must map to a positive u64 nanosecond interval".to_owned(),
        });
    }

    Ok(Box::new(TimeClockSignal {
        id: required_id(config)?,
        interval_ns: interval_ns as u64,
        value: SignalValue::Number(0.0),
        is_valid: true,
    }))
}

#[cfg(test)]
mod tests {
    use crate::{
        SignalGraph, SignalRegistry,
        test_support::{assert_notification, assert_signal_number_close, signal_config},
    };
    use serde_json::Value;

    #[test]
    fn time_clock_fires_on_matching_interval_and_cleans_up() {
        let mut runtime = SignalGraph::from_configs(
            &[signal_config(
                "TimeClock:100ms",
                "TimeClock",
                vec![("interval_seconds", Value::from(0.1))],
            )],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        assert_signal_number_close(&runtime, "TimeClock:100ms", 0.0);

        let updates = runtime.on_time_clock(100_000_000);
        assert_notification(&updates, "TimeClock:100ms", true, false);
        assert_signal_number_close(&runtime, "TimeClock:100ms", 1.0);

        let updates = runtime.on_time_clock_cleanup();
        assert_notification(&updates, "TimeClock:100ms", true, false);
        assert_signal_number_close(&runtime, "TimeClock:100ms", 0.0);
    }

    #[test]
    fn time_clock_ignores_non_matching_timestamps() {
        let mut runtime = SignalGraph::from_configs(
            &[signal_config(
                "TimeClock:100ms",
                "TimeClock",
                vec![("interval_seconds", Value::from(0.1))],
            )],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        assert!(runtime.on_time_clock(150_000_000).is_empty());
        assert_signal_number_close(&runtime, "TimeClock:100ms", 0.0);
    }
}
