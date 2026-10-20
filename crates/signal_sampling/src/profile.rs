#[cfg(feature = "profiling")]
use algo_mm_valuation::TimedCounter;
#[cfg(feature = "profiling")]
use std::env;
#[cfg(feature = "profiling")]
use std::fmt::Write as _;
#[cfg(feature = "profiling")]
use std::time::Duration;

#[cfg(feature = "profiling")]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct SignalSamplingProfile {
    enabled: bool,
    pub(crate) replay_load_total: TimedCounter,
    pub(crate) packet_apply: TimedCounter,
    pub(crate) market_data_update: TimedCounter,
    pub(crate) sampling_update: TimedCounter,
    pub(crate) before_end_packet: TimedCounter,
    pub(crate) sampling_before_end_packet: TimedCounter,
    pub(crate) end_of_packet: TimedCounter,
    pub(crate) after_packet: TimedCounter,
    pub(crate) sampling_after_packet: TimedCounter,
    pub(crate) clock_samples: TimedCounter,
    pub(crate) time_lookaheads: TimedCounter,
    pub(crate) event_clock_lookaheads: TimedCounter,
    pub(crate) signal_lookaheads: TimedCounter,
    pub(crate) sampler_cycle: TimedCounter,
    pub(crate) sampler_end_of_packet: TimedCounter,
    pub(crate) append_rows: TimedCounter,
    pub(crate) row_signal_snapshots: TimedCounter,
    pub(crate) lookahead_instantiate: TimedCounter,
    pub(crate) csv_total: TimedCounter,
    pub(crate) csv_rows: TimedCounter,
    pub(crate) packets_loaded: u64,
    pub(crate) updates_loaded: u64,
    pub(crate) cycles_seen: u64,
    pub(crate) rows_emitted: u64,
    pub(crate) lookahead_instances_created: u64,
}

#[cfg(feature = "profiling")]
impl SignalSamplingProfile {
    pub(crate) fn enabled(&self) -> bool {
        self.enabled
    }

    pub(crate) fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
    }

    pub(crate) fn summary(&self) -> String {
        let mut output = String::new();
        writeln!(&mut output, "signal_sampling:").expect("write to string");
        writeln!(&mut output, "  packets_loaded: {}", self.packets_loaded)
            .expect("write to string");
        writeln!(&mut output, "  updates_loaded: {}", self.updates_loaded)
            .expect("write to string");
        writeln!(&mut output, "  cycles_seen: {}", self.cycles_seen).expect("write to string");
        writeln!(&mut output, "  rows_emitted: {}", self.rows_emitted).expect("write to string");
        writeln!(
            &mut output,
            "  lookahead_instances_created: {}",
            self.lookahead_instances_created
        )
        .expect("write to string");
        write_profile_counter_line(&mut output, "replay_load_total", &self.replay_load_total);
        write_profile_counter_line(&mut output, "packet_apply", &self.packet_apply);
        write_profile_counter_line(&mut output, "market_data_update", &self.market_data_update);
        write_profile_counter_line(&mut output, "sampling_update", &self.sampling_update);
        write_profile_counter_line(&mut output, "before_end_packet", &self.before_end_packet);
        write_profile_counter_line(
            &mut output,
            "sampling_before_end_packet",
            &self.sampling_before_end_packet,
        );
        write_profile_counter_line(&mut output, "end_of_packet", &self.end_of_packet);
        write_profile_counter_line(&mut output, "after_packet", &self.after_packet);
        write_profile_counter_line(
            &mut output,
            "sampling_after_packet",
            &self.sampling_after_packet,
        );
        write_profile_counter_line(&mut output, "clock_samples", &self.clock_samples);
        write_profile_counter_line(&mut output, "time_lookaheads", &self.time_lookaheads);
        write_profile_counter_line(
            &mut output,
            "event_clock_lookaheads",
            &self.event_clock_lookaheads,
        );
        write_profile_counter_line(&mut output, "signal_lookaheads", &self.signal_lookaheads);
        write_profile_counter_line(&mut output, "sampler_cycle", &self.sampler_cycle);
        write_profile_counter_line(
            &mut output,
            "sampler_end_of_packet",
            &self.sampler_end_of_packet,
        );
        write_profile_counter_line(&mut output, "append_rows", &self.append_rows);
        write_profile_counter_line(
            &mut output,
            "row_signal_snapshots",
            &self.row_signal_snapshots,
        );
        write_profile_counter_line(
            &mut output,
            "lookahead_instantiate",
            &self.lookahead_instantiate,
        );
        write_profile_counter_line(&mut output, "csv_total", &self.csv_total);
        write_profile_counter_line(&mut output, "csv_rows", &self.csv_rows);
        output
    }
}
#[cfg(feature = "profiling")]
pub(crate) fn profiling_enabled_from_env() -> bool {
    let Some(value) = env::var_os("ALGO_MM_PROFILE") else {
        return false;
    };
    let value = value.to_string_lossy();
    !matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "" | "0" | "false" | "off" | "no"
    )
}

#[cfg(feature = "profiling")]
fn write_profile_counter_line(output: &mut String, label: &str, counter: &TimedCounter) {
    writeln!(
        output,
        "  {label}: count={} total={} avg={}",
        counter.count,
        format_profile_duration(counter.total),
        counter
            .average_ns()
            .map(format_profile_ns)
            .unwrap_or_else(|| "n/a".to_owned())
    )
    .expect("write to string");
}

#[cfg(feature = "profiling")]
fn format_profile_duration(duration: Duration) -> String {
    format!("{:.3}ms", duration.as_secs_f64() * 1_000.0)
}

#[cfg(feature = "profiling")]
fn format_profile_ns(ns: u128) -> String {
    if ns >= 1_000_000 {
        format!("{:.3}ms", ns as f64 / 1_000_000.0)
    } else if ns >= 1_000 {
        format!("{:.3}us", ns as f64 / 1_000.0)
    } else {
        format!("{ns}ns")
    }
}
