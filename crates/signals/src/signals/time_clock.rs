//! `TimeClock` signal.
//!
//! Parameters:
//! - `interval_seconds`: positive clock interval in seconds.
//!
//! Behavior:
//! - Emits `1.0` on each tick of the time clock with its interval; the graph
//!   routes it no other tick.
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

    fn time_clock_interval_ns(&self) -> Option<u64> {
        Some(self.interval_ns)
    }

    fn on_time_clock(&mut self, _ctx: &SignalContext) -> SignalUpdate {
        self.set_number_and_validity(Some(1.0))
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
    Ok(Box::new(TimeClockSignal {
        id: required_id(config)?,
        interval_ns: time_clock_interval_ns(config)?,
        value: SignalValue::Number(0.0),
        is_valid: true,
    }))
}

/// A `TimeClock` config's `interval_seconds` in nanoseconds. The event loop
/// schedules clocks from this same function, so a tick's interval always
/// matches the signal it is routed to exactly.
pub fn time_clock_interval_ns(config: &SignalConfig) -> Result<u64, BuildError> {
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
    Ok(interval_ns as u64)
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

        let updates = runtime.on_time_clock(100_000_000, &[100_000_000]);
        assert_notification(&updates, "TimeClock:100ms", true, false);
        assert_signal_number_close(&runtime, "TimeClock:100ms", 1.0);

        let updates = runtime.on_time_clock_cleanup();
        assert_notification(&updates, "TimeClock:100ms", true, false);
        assert_signal_number_close(&runtime, "TimeClock:100ms", 0.0);
    }

    /// Each tick reaches only the clocks whose interval fired on it, whatever
    /// its timestamp: at 0.3 s only the 300 ms clock pulses, at 0.6 s both.
    #[test]
    fn time_clock_pulses_only_on_ticks_of_its_own_interval() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "TimeClock:200ms",
                    "TimeClock",
                    vec![("interval_seconds", Value::from(0.2))],
                ),
                signal_config(
                    "TimeClock:300ms",
                    "TimeClock",
                    vec![("interval_seconds", Value::from(0.3))],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        let updates = runtime.on_time_clock(300_000_123, &[300_000_000]);
        assert_eq!(updates.len(), 1);
        assert_notification(&updates, "TimeClock:300ms", true, false);
        assert_signal_number_close(&runtime, "TimeClock:200ms", 0.0);
        runtime.on_time_clock_cleanup();

        let updates = runtime.on_time_clock(600_000_456, &[200_000_000, 300_000_000]);
        assert_notification(&updates, "TimeClock:200ms", true, false);
        assert_notification(&updates, "TimeClock:300ms", true, false);
        runtime.on_time_clock_cleanup();

        assert!(
            runtime
                .on_time_clock(700_000_000, &[100_000_000])
                .is_empty()
        );
        assert_signal_number_close(&runtime, "TimeClock:200ms", 0.0);
        assert_signal_number_close(&runtime, "TimeClock:300ms", 0.0);
    }
}
