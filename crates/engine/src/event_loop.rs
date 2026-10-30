use crate::MarketDataPacket;
use algo_mm_config::SignalConfig;
use algo_mm_core::{SignalId, Timestamp};
use serde_json::Value as JsonValue;
use std::collections::BTreeSet;
use std::error::Error;
use std::fmt;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EventLoopClockConfig {
    time_clock_intervals: Vec<Timestamp>,
    timer_clocks: Vec<TimerClockConfig>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TimerClockConfig {
    pub token: usize,
    pub interval_ns: Timestamp,
    pub start_ns: Option<Timestamp>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClockTick {
    pub timestamp_ns: Timestamp,
    pub time_clock: bool,
    pub timer_tokens: Vec<usize>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EventLoopRunSummary {
    pub packets_seen: usize,
    pub packets_in_window: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EventLoopConfigError {
    InvalidRange {
        start_ns: Timestamp,
        end_ns: Timestamp,
    },
    InvalidTimeClock {
        signal: Option<SignalId>,
        message: String,
    },
    InvalidTimerClock {
        token: usize,
        interval_ns: Timestamp,
    },
}

impl fmt::Display for EventLoopConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidRange { start_ns, end_ns } => {
                write!(
                    f,
                    "event loop start_ns {start_ns} must be less than end_ns {end_ns}"
                )
            }
            Self::InvalidTimeClock { signal, message } => {
                if let Some(signal) = signal {
                    write!(f, "{signal} TimeClock interval_seconds {message}")
                } else {
                    write!(f, "TimeClock interval_seconds {message}")
                }
            }
            Self::InvalidTimerClock { token, interval_ns } => {
                write!(
                    f,
                    "timer clock {token} interval_ns must be positive, got {interval_ns}"
                )
            }
        }
    }
}

impl Error for EventLoopConfigError {}

pub trait EventLoopHandler {
    type Error;

    fn on_clock_tick(&mut self, tick: ClockTick) -> Result<(), Self::Error>;

    fn on_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<(), Self::Error>;
}

#[derive(Clone, Debug)]
pub struct VenueEventLoop {
    start_ns: Timestamp,
    end_ns: Timestamp,
    live_start_pending: bool,
    clock_blueprints: EventLoopClockConfig,
    clocks: Vec<ScheduledClock>,
}

#[derive(Clone, Debug)]
struct ScheduledClock {
    kind: ScheduledClockKind,
    interval_ns: Timestamp,
    next_timestamp_ns: Timestamp,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ScheduledClockKind {
    TimeClock,
    Timer(usize),
}

impl EventLoopClockConfig {
    pub fn from_signal_configs(signals: &[SignalConfig]) -> Result<Self, EventLoopConfigError> {
        let mut intervals = BTreeSet::new();
        for signal in signals {
            if signal.signal_type.as_deref() != Some("TimeClock") {
                continue;
            }
            intervals.insert(time_clock_interval_ns(signal)?);
        }
        Ok(Self {
            time_clock_intervals: intervals.into_iter().collect(),
            timer_clocks: Vec::new(),
        })
    }

    pub fn with_timer_clock(
        mut self,
        token: usize,
        interval_ns: Timestamp,
        start_ns: Option<Timestamp>,
    ) -> Result<Self, EventLoopConfigError> {
        if interval_ns == 0 {
            return Err(EventLoopConfigError::InvalidTimerClock { token, interval_ns });
        }
        self.timer_clocks.push(TimerClockConfig {
            token,
            interval_ns,
            start_ns,
        });
        Ok(self)
    }

    pub fn time_clock_intervals(&self) -> &[Timestamp] {
        &self.time_clock_intervals
    }

    pub fn timer_clocks(&self) -> &[TimerClockConfig] {
        &self.timer_clocks
    }
}

impl ClockTick {
    pub fn is_empty(&self) -> bool {
        !self.time_clock && self.timer_tokens.is_empty()
    }
}

impl VenueEventLoop {
    pub fn new(
        start_ns: Timestamp,
        end_ns: Timestamp,
        clock_config: EventLoopClockConfig,
    ) -> Result<Self, EventLoopConfigError> {
        if start_ns >= end_ns {
            return Err(EventLoopConfigError::InvalidRange { start_ns, end_ns });
        }
        Ok(Self {
            start_ns,
            end_ns,
            live_start_pending: false,
            clocks: scheduled_clocks(&clock_config, start_ns),
            clock_blueprints: clock_config,
        })
    }

    pub fn live(clock_config: EventLoopClockConfig) -> Self {
        Self {
            start_ns: 0,
            end_ns: Timestamp::MAX,
            live_start_pending: true,
            clocks: Vec::new(),
            clock_blueprints: clock_config,
        }
    }

    pub fn start_ns(&self) -> Timestamp {
        self.start_ns
    }

    pub fn end_ns(&self) -> Timestamp {
        self.end_ns
    }

    pub fn run_replay<I, H>(
        &mut self,
        packets: I,
        handler: &mut H,
    ) -> Result<EventLoopRunSummary, H::Error>
    where
        I: IntoIterator<Item = MarketDataPacket>,
        H: EventLoopHandler,
    {
        let mut summary = EventLoopRunSummary::default();
        let mut iter = packets.into_iter().peekable();
        while let Some(packet) = iter.next() {
            let timestamp = packet.timestamp();
            if timestamp >= self.end_ns {
                break;
            }

            self.emit_clocks_before(timestamp, false, handler)?;
            summary.record_packet(timestamp, self.start_ns);
            handler.on_market_data_packet(packet)?;

            while iter
                .peek()
                .is_some_and(|next| next.timestamp() == timestamp)
            {
                let packet = iter.next().expect("peeked packet is present");
                summary.record_packet(timestamp, self.start_ns);
                handler.on_market_data_packet(packet)?;
            }
            self.emit_clocks_before(timestamp, true, handler)?;
        }

        self.emit_clocks_before(self.end_ns, false, handler)?;
        Ok(summary)
    }

    /// Applies a live packet, received at `received_ns`. The first one starts
    /// the clocks. It fires none: live clocks fire on the wall clock through
    /// `process_live_clock`, once no packet is waiting.
    pub fn process_live_packet<H>(
        &mut self,
        packet: MarketDataPacket,
        received_ns: Timestamp,
        handler: &mut H,
    ) -> Result<EventLoopRunSummary, H::Error>
    where
        H: EventLoopHandler,
    {
        self.ensure_live_started(received_ns);
        if received_ns >= self.end_ns {
            return Ok(EventLoopRunSummary::default());
        }

        let mut summary = EventLoopRunSummary::default();
        summary.record_packet(received_ns, self.start_ns);
        handler.on_market_data_packet(packet)?;
        Ok(summary)
    }

    /// When the next live clock tick is scheduled, or `None` before the first
    /// packet has started the clocks.
    pub fn next_live_clock_ns(&self) -> Option<Timestamp> {
        if self.live_start_pending {
            return None;
        }
        self.next_clock_timestamp_before(self.end_ns, false)
    }

    /// Fires the earliest live clock tick scheduled at or before `now_ns`, if
    /// any, and says whether it did. One tick per call, so the caller can take
    /// any packet that arrived in the meantime before the next.
    pub fn process_live_clock<H>(
        &mut self,
        now_ns: Timestamp,
        handler: &mut H,
    ) -> Result<bool, H::Error>
    where
        H: EventLoopHandler,
    {
        if self.live_start_pending {
            return Ok(false);
        }
        let Some(timestamp_ns) = self.next_clock_timestamp_before(now_ns, true) else {
            return Ok(false);
        };
        let tick = self.advance_clocks_at(timestamp_ns);
        if !tick.is_empty() {
            handler.on_clock_tick(tick)?;
        }
        Ok(true)
    }

    pub fn emit_clocks_before<H>(
        &mut self,
        cutoff_ns: Timestamp,
        include_cutoff: bool,
        handler: &mut H,
    ) -> Result<(), H::Error>
    where
        H: EventLoopHandler,
    {
        while let Some(timestamp_ns) = self.next_clock_timestamp_before(cutoff_ns, include_cutoff) {
            let tick = self.advance_clocks_at(timestamp_ns);
            if !tick.is_empty() {
                handler.on_clock_tick(tick)?;
            }
        }
        Ok(())
    }

    fn ensure_live_started(&mut self, timestamp_ns: Timestamp) {
        if !self.live_start_pending {
            return;
        }
        self.start_ns = timestamp_ns;
        self.clocks = scheduled_clocks(&self.clock_blueprints, timestamp_ns);
        self.live_start_pending = false;
    }

    fn next_clock_timestamp_before(
        &self,
        cutoff_ns: Timestamp,
        include_cutoff: bool,
    ) -> Option<Timestamp> {
        self.clocks
            .iter()
            .map(|clock| clock.next_timestamp_ns)
            .filter(|timestamp_ns| *timestamp_ns < self.end_ns)
            .filter(|timestamp_ns| {
                if include_cutoff {
                    *timestamp_ns <= cutoff_ns
                } else {
                    *timestamp_ns < cutoff_ns
                }
            })
            .min()
    }

    fn advance_clocks_at(&mut self, timestamp_ns: Timestamp) -> ClockTick {
        let mut time_clock = false;
        let mut timer_tokens = Vec::new();
        for clock in &mut self.clocks {
            if clock.next_timestamp_ns != timestamp_ns {
                continue;
            }
            match clock.kind {
                ScheduledClockKind::TimeClock => time_clock = true,
                ScheduledClockKind::Timer(token) => timer_tokens.push(token),
            }
            clock.next_timestamp_ns = clock.next_timestamp_ns.saturating_add(clock.interval_ns);
        }
        ClockTick {
            timestamp_ns,
            time_clock,
            timer_tokens,
        }
    }
}

impl EventLoopRunSummary {
    fn record_packet(&mut self, timestamp_ns: Timestamp, start_ns: Timestamp) {
        self.packets_seen += 1;
        if timestamp_ns >= start_ns {
            self.packets_in_window += 1;
        }
    }
}

fn scheduled_clocks(config: &EventLoopClockConfig, start_ns: Timestamp) -> Vec<ScheduledClock> {
    config
        .time_clock_intervals
        .iter()
        .map(|interval_ns| ScheduledClock {
            kind: ScheduledClockKind::TimeClock,
            interval_ns: *interval_ns,
            next_timestamp_ns: first_clock_tick_after(start_ns, *interval_ns),
        })
        .chain(config.timer_clocks.iter().map(|clock| ScheduledClock {
            kind: ScheduledClockKind::Timer(clock.token),
            interval_ns: clock.interval_ns,
            next_timestamp_ns: first_clock_tick_after(
                clock.start_ns.unwrap_or(start_ns),
                clock.interval_ns,
            ),
        }))
        .collect()
}

pub fn first_clock_tick_after(start_ns: Timestamp, interval_ns: Timestamp) -> Timestamp {
    let remainder = start_ns % interval_ns;
    if remainder == 0 {
        start_ns.saturating_add(interval_ns)
    } else {
        start_ns.saturating_add(interval_ns - remainder)
    }
}

fn time_clock_interval_ns(signal: &SignalConfig) -> Result<Timestamp, EventLoopConfigError> {
    let interval_seconds = signal
        .params
        .get("interval_seconds")
        .and_then(JsonValue::as_f64)
        .ok_or_else(|| EventLoopConfigError::InvalidTimeClock {
            signal: signal.id.clone(),
            message: "must be a positive number".to_owned(),
        })?;
    if !interval_seconds.is_finite() || interval_seconds <= 0.0 {
        return Err(EventLoopConfigError::InvalidTimeClock {
            signal: signal.id.clone(),
            message: "must be positive and finite".to_owned(),
        });
    }
    let interval_ns = (interval_seconds * 1_000_000_000.0).round();
    if !interval_ns.is_finite() || interval_ns < 1.0 || interval_ns > Timestamp::MAX as f64 {
        return Err(EventLoopConfigError::InvalidTimeClock {
            signal: signal.id.clone(),
            message: "must map to a positive timestamp interval".to_owned(),
        });
    }
    Ok(interval_ns as Timestamp)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MarketDataPacket, MarketDataUpdate};
    use algo_mm_config::SignalConfig;
    use algo_mm_core::Side;
    use algo_mm_feed::TradeUpdate;
    use serde_json::{Map, Value};

    #[derive(Default)]
    struct RecordingHandler {
        events: Vec<String>,
    }

    impl EventLoopHandler for RecordingHandler {
        type Error = std::convert::Infallible;

        fn on_clock_tick(&mut self, tick: ClockTick) -> Result<(), Self::Error> {
            self.events.push(format!(
                "clock:{}:{}:{:?}",
                tick.timestamp_ns, tick.time_clock, tick.timer_tokens
            ));
            Ok(())
        }

        fn on_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<(), Self::Error> {
            self.events.push(format!("packet:{}", packet.timestamp()));
            Ok(())
        }
    }

    #[test]
    fn first_clock_tick_is_strictly_after_start() {
        assert_eq!(first_clock_tick_after(1_000, 1_000), 2_000);
        assert_eq!(first_clock_tick_after(1_050, 100), 1_100);
    }

    #[test]
    fn replay_groups_equal_timestamp_packets_before_cutoff_clock_tick() {
        let config = EventLoopClockConfig::default()
            .with_timer_clock(7, 1_000, Some(0))
            .unwrap();
        let mut event_loop = VenueEventLoop::new(0, 4_000, config).unwrap();
        let packets = vec![
            trade_packet(1_000),
            trade_packet(1_000),
            trade_packet(2_000),
        ];
        let mut handler = RecordingHandler::default();

        event_loop.run_replay(packets, &mut handler).unwrap();

        assert_eq!(
            handler.events,
            vec![
                "packet:1000",
                "packet:1000",
                "clock:1000:false:[7]",
                "packet:2000",
                "clock:2000:false:[7]",
                "clock:3000:false:[7]",
            ]
        );
    }

    /// Live packets fire no clocks. The first starts them on the grid after
    /// its receive time, and each `process_live_clock` call fires the
    /// earliest tick due by then, one at a time.
    #[test]
    fn live_clocks_fire_on_the_wall_clock_one_tick_at_a_time() {
        let config = EventLoopClockConfig::default()
            .with_timer_clock(7, 1_000, None)
            .unwrap();
        let mut event_loop = VenueEventLoop::live(config);
        let mut handler = RecordingHandler::default();

        assert_eq!(event_loop.next_live_clock_ns(), None);
        assert!(!event_loop.process_live_clock(5_000, &mut handler).unwrap());

        event_loop
            .process_live_packet(trade_packet(50_000), 1_500, &mut handler)
            .unwrap();
        assert_eq!(event_loop.next_live_clock_ns(), Some(2_000));
        assert!(!event_loop.process_live_clock(1_999, &mut handler).unwrap());

        event_loop
            .process_live_packet(trade_packet(10_000), 3_500, &mut handler)
            .unwrap();
        assert!(event_loop.process_live_clock(3_500, &mut handler).unwrap());
        assert!(event_loop.process_live_clock(3_500, &mut handler).unwrap());
        assert!(!event_loop.process_live_clock(3_500, &mut handler).unwrap());
        assert_eq!(event_loop.next_live_clock_ns(), Some(4_000));

        assert_eq!(
            handler.events,
            vec![
                "packet:50000",
                "packet:10000",
                "clock:2000:false:[7]",
                "clock:3000:false:[7]",
            ]
        );
    }

    #[test]
    fn time_clock_intervals_are_parsed_and_deduplicated() {
        let signals = vec![
            time_clock_signal("TimeClock:a", 0.1),
            time_clock_signal("TimeClock:b", 0.1),
            time_clock_signal("TimeClock:c", 1.0),
        ];

        let config = EventLoopClockConfig::from_signal_configs(&signals).unwrap();

        assert_eq!(config.time_clock_intervals(), &[100_000_000, 1_000_000_000]);
    }

    fn trade_packet(timestamp_ns: Timestamp) -> MarketDataPacket {
        MarketDataPacket::new(vec![MarketDataUpdate::trade_update(
            "KURU.MONUSDC",
            TradeUpdate::new(timestamp_ns, Side::Buy, 10.0, 1.0),
        )])
    }

    fn time_clock_signal(id: &str, interval_seconds: f64) -> SignalConfig {
        let mut params = Map::new();
        params.insert("interval_seconds".to_owned(), Value::from(interval_seconds));
        SignalConfig {
            id: Some(SignalId::from(id)),
            signal_type: Some("TimeClock".to_owned()),
            params,
        }
    }
}
