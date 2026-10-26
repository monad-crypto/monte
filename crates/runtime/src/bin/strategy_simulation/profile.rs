#[cfg(feature = "profiling")]
use algo_mm_signals::TimedCounter;
#[cfg(feature = "profiling")]
use std::fmt::Write as _;
#[cfg(feature = "profiling")]
use std::time::{Duration, Instant};

#[cfg(feature = "profiling")]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct SimulationProfile {
    enabled: bool,
    pub(crate) total: TimedCounter,
    pub(crate) strategy_build: TimedCounter,
    pub(crate) replay_load_total: TimedCounter,
    pub(crate) event_loop: TimedCounter,
    pub(crate) final_venue_poll: TimedCounter,
    pub(crate) csv_write: TimedCounter,
    pub(crate) summary_validation: TimedCounter,
    pub(crate) summary_generation: TimedCounter,
    pub(crate) packets_loaded: u64,
    pub(crate) updates_loaded: u64,
    pub(crate) packets_seen: u64,
    pub(crate) packets_in_window: u64,
    pub(crate) action_records: u64,
    pub(crate) responses: u64,
    pub(crate) state_records: u64,
}

#[cfg(feature = "profiling")]
impl SimulationProfile {
    pub(crate) fn enabled(&self) -> bool {
        self.enabled
    }

    pub(crate) fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
    }

    pub(crate) fn summary(&self) -> String {
        let mut output = String::new();
        writeln!(&mut output, "simulation:").expect("write to string");
        writeln!(&mut output, "  packets_loaded: {}", self.packets_loaded)
            .expect("write to string");
        writeln!(&mut output, "  updates_loaded: {}", self.updates_loaded)
            .expect("write to string");
        writeln!(&mut output, "  packets_seen: {}", self.packets_seen).expect("write to string");
        writeln!(
            &mut output,
            "  packets_in_window: {}",
            self.packets_in_window
        )
        .expect("write to string");
        writeln!(&mut output, "  action_records: {}", self.action_records)
            .expect("write to string");
        writeln!(&mut output, "  responses: {}", self.responses).expect("write to string");
        writeln!(&mut output, "  state_records: {}", self.state_records).expect("write to string");
        write_profile_counter_line(&mut output, "total", &self.total);
        write_profile_counter_line(&mut output, "strategy_build", &self.strategy_build);
        write_profile_counter_line(&mut output, "replay_load_total", &self.replay_load_total);
        write_profile_counter_line(&mut output, "event_loop", &self.event_loop);
        write_profile_counter_line(&mut output, "final_venue_poll", &self.final_venue_poll);
        write_profile_counter_line(&mut output, "csv_write", &self.csv_write);
        write_profile_counter_line(&mut output, "summary_validation", &self.summary_validation);
        write_profile_counter_line(&mut output, "summary_generation", &self.summary_generation);
        output
    }
}

#[cfg(feature = "profiling")]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct SimulationHandlerProfile {
    enabled: bool,
    pub(crate) market_data_packets: TimedCounter,
    pub(crate) time_clock_ticks: TimedCounter,
    pub(crate) venue_on_market_data: TimedCounter,
    pub(crate) venue_advance: TimedCounter,
    pub(crate) venue_poll: TimedCounter,
    pub(crate) strategy_market_data: TimedCounter,
    pub(crate) strategy_time_clock: TimedCounter,
    pub(crate) record_strategy_cycle: TimedCounter,
    pub(crate) record_order_event_cycle: TimedCounter,
    pub(crate) order_event_cycles: u64,
    pub(crate) shared_signal_snapshots: TimedCounter,
    pub(crate) shared_books: TimedCounter,
    pub(crate) order_event_books: TimedCounter,
    pub(crate) empty_signal_tails: u64,
}

#[cfg(feature = "profiling")]
impl SimulationHandlerProfile {
    pub(crate) fn enabled(&self) -> bool {
        self.enabled
    }

    pub(crate) fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
    }

    pub(crate) fn summary(&self) -> String {
        let mut output = String::new();
        writeln!(&mut output, "simulation_handler:").expect("write to string");
        writeln!(
            &mut output,
            "  order_event_cycles: {}",
            self.order_event_cycles
        )
        .expect("write to string");
        writeln!(
            &mut output,
            "  empty_signal_tails: {}",
            self.empty_signal_tails
        )
        .expect("write to string");
        write_profile_counter_line(
            &mut output,
            "market_data_packets",
            &self.market_data_packets,
        );
        write_profile_counter_line(&mut output, "time_clock_ticks", &self.time_clock_ticks);
        write_profile_counter_line(
            &mut output,
            "venue_on_market_data",
            &self.venue_on_market_data,
        );
        write_profile_counter_line(&mut output, "venue_advance", &self.venue_advance);
        write_profile_counter_line(&mut output, "venue_poll", &self.venue_poll);
        write_profile_counter_line(
            &mut output,
            "strategy_market_data",
            &self.strategy_market_data,
        );
        write_profile_counter_line(
            &mut output,
            "strategy_time_clock",
            &self.strategy_time_clock,
        );
        write_profile_counter_line(
            &mut output,
            "record_strategy_cycle",
            &self.record_strategy_cycle,
        );
        write_profile_counter_line(
            &mut output,
            "record_order_event_cycle",
            &self.record_order_event_cycle,
        );
        write_profile_counter_line(
            &mut output,
            "shared_signal_snapshots",
            &self.shared_signal_snapshots,
        );
        write_profile_counter_line(&mut output, "shared_books", &self.shared_books);
        write_profile_counter_line(&mut output, "order_event_books", &self.order_event_books);
        output
    }
}

#[cfg(feature = "profiling")]
pub(crate) fn profile_start(enabled: bool) -> Option<Instant> {
    enabled.then(Instant::now)
}

#[cfg(feature = "profiling")]
pub(crate) fn record_profile_counter(counter: &mut TimedCounter, start: Option<Instant>) {
    if let Some(start) = start {
        counter.record(start.elapsed());
    }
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
