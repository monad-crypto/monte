use algo_mm_core::Timestamp;
use algo_mm_engine::{
    ClockTick, EventLoopHandler, EventLoopRunSummary, MarketDataPacket, VenueEventLoop,
};
use anyhow::Result;

pub(crate) trait LookaheadReplayHandler {
    fn on_simulator_market_data_packet(
        &mut self,
        lookahead_ns: Timestamp,
        packet: &MarketDataPacket,
    );
    fn advance_simulator_to(&mut self, lookahead_ns: Timestamp, timestamp: Timestamp);
    fn poll_simulator_until(&mut self, context: &str, timestamp: Timestamp) -> Result<()>;
    fn on_public_clock_tick(&mut self, tick: ClockTick) -> Result<()>;
    fn on_public_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<()>;

    /// See `EventLoopHandler::next_deadline_ns`.
    fn next_deadline_ns(&self) -> Option<Timestamp> {
        None
    }

    fn on_public_deadline(&mut self, timestamp: Timestamp) -> Result<()> {
        let _ = timestamp;
        Ok(())
    }
}

pub(crate) struct SimulatorLookaheadCursor {
    groups: Vec<SimulatorLookaheadGroupCursor>,
}

struct SimulatorLookaheadGroupCursor {
    lookahead_ns: Timestamp,
    next_packet_index: usize,
}

impl SimulatorLookaheadCursor {
    pub(crate) fn new(mut lookahead_groups_ns: Vec<Timestamp>) -> Self {
        lookahead_groups_ns.sort_unstable();
        lookahead_groups_ns.dedup();
        Self {
            groups: lookahead_groups_ns
                .into_iter()
                .map(|lookahead_ns| SimulatorLookaheadGroupCursor {
                    lookahead_ns,
                    next_packet_index: 0,
                })
                .collect(),
        }
    }

    pub(crate) fn advance_simulator_to_public_time<H>(
        &mut self,
        packets: &[MarketDataPacket],
        public_timestamp: Timestamp,
        public_packet_limit: usize,
        handler: &mut H,
    ) -> Result<()>
    where
        H: LookaheadReplayHandler,
    {
        for group in &mut self.groups {
            let cutoff = public_timestamp.saturating_add(group.lookahead_ns);
            while group.next_packet_index < packets.len() {
                let packet = &packets[group.next_packet_index];
                if packet.timestamp() > cutoff {
                    break;
                }
                if packet.timestamp() == public_timestamp
                    && group.next_packet_index >= public_packet_limit
                {
                    break;
                }
                handler.on_simulator_market_data_packet(group.lookahead_ns, packet);
                group.next_packet_index += 1;
            }
            handler.advance_simulator_to(group.lookahead_ns, cutoff);
        }
        Ok(())
    }
}

pub(crate) fn run_replay_with_simulator_lookahead<H>(
    event_loop: &mut VenueEventLoop,
    packets: &[MarketDataPacket],
    cursor: &mut SimulatorLookaheadCursor,
    handler: &mut H,
) -> Result<EventLoopRunSummary>
where
    H: LookaheadReplayHandler,
{
    let mut adapter = SimulatorLookaheadAdapter {
        packets,
        cursor,
        handler,
        public_packet_index: 0,
    };
    event_loop.run_replay(packets.iter().cloned(), &mut adapter)
}

struct SimulatorLookaheadAdapter<'a, H> {
    packets: &'a [MarketDataPacket],
    cursor: &'a mut SimulatorLookaheadCursor,
    handler: &'a mut H,
    public_packet_index: usize,
}

impl<H> EventLoopHandler for SimulatorLookaheadAdapter<'_, H>
where
    H: LookaheadReplayHandler,
{
    type Error = anyhow::Error;

    fn on_clock_tick(&mut self, tick: ClockTick) -> Result<()> {
        if !tick.has_time_clock() {
            return self.handler.on_public_clock_tick(tick);
        }
        let timestamp = tick.timestamp_ns;
        self.cursor.advance_simulator_to_public_time(
            self.packets,
            timestamp,
            self.public_packet_index,
            self.handler,
        )?;
        self.handler
            .poll_simulator_until("before time clock", timestamp)?;
        self.handler.on_public_clock_tick(tick)?;
        self.cursor.advance_simulator_to_public_time(
            self.packets,
            timestamp,
            self.public_packet_index,
            self.handler,
        )?;
        self.handler
            .poll_simulator_until("after time clock", timestamp)
    }

    fn next_deadline_ns(&self) -> Option<Timestamp> {
        self.handler.next_deadline_ns()
    }

    /// Like a clock tick: the simulator catches up to the deadline before the
    /// strategy runs, and takes what it sent after.
    fn on_deadline(&mut self, timestamp: Timestamp) -> Result<()> {
        self.cursor.advance_simulator_to_public_time(
            self.packets,
            timestamp,
            self.public_packet_index,
            self.handler,
        )?;
        self.handler
            .poll_simulator_until("before deadline", timestamp)?;
        self.handler.on_public_deadline(timestamp)?;
        self.cursor.advance_simulator_to_public_time(
            self.packets,
            timestamp,
            self.public_packet_index,
            self.handler,
        )?;
        self.handler
            .poll_simulator_until("after deadline", timestamp)
    }

    fn on_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<()> {
        let timestamp = packet.timestamp();
        let public_packet_limit = self.public_packet_index.saturating_add(1);
        self.cursor.advance_simulator_to_public_time(
            self.packets,
            timestamp,
            public_packet_limit,
            self.handler,
        )?;
        self.handler
            .poll_simulator_until("before packet", timestamp)?;
        self.handler.on_public_market_data_packet(packet)?;
        self.public_packet_index = public_packet_limit;
        self.cursor.advance_simulator_to_public_time(
            self.packets,
            timestamp,
            self.public_packet_index,
            self.handler,
        )?;
        self.handler.poll_simulator_until("after packet", timestamp)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use algo_mm_core::Side;
    use algo_mm_engine::{EventLoopClockConfig, MarketDataUpdate};
    use algo_mm_feed::TradeUpdate;

    #[derive(Default)]
    struct RecordingHandler {
        events: Vec<String>,
    }

    impl LookaheadReplayHandler for RecordingHandler {
        fn on_simulator_market_data_packet(
            &mut self,
            lookahead_ns: Timestamp,
            packet: &MarketDataPacket,
        ) {
            self.events
                .push(format!("sim:{lookahead_ns}:{}", packet.timestamp()));
        }

        fn advance_simulator_to(&mut self, lookahead_ns: Timestamp, timestamp: Timestamp) {
            self.events
                .push(format!("advance:{lookahead_ns}:{timestamp}"));
        }

        fn poll_simulator_until(&mut self, context: &str, timestamp: Timestamp) -> Result<()> {
            self.events.push(format!("poll:{context}:{timestamp}"));
            Ok(())
        }

        fn on_public_clock_tick(&mut self, tick: ClockTick) -> Result<()> {
            self.events.push(format!("clock:{}", tick.timestamp_ns));
            Ok(())
        }

        fn on_public_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<()> {
            self.events.push(format!("public:{}", packet.timestamp()));
            Ok(())
        }
    }

    #[test]
    fn simulator_cursor_processes_future_packets_before_public_packet() {
        let packets = vec![trade_packet(100), trade_packet(140), trade_packet(180)];
        let mut event_loop = VenueEventLoop::new(0, 200, EventLoopClockConfig::default()).unwrap();
        let mut cursor = SimulatorLookaheadCursor::new(vec![40]);
        let mut handler = RecordingHandler::default();

        run_replay_with_simulator_lookahead(&mut event_loop, &packets, &mut cursor, &mut handler)
            .unwrap();

        assert_eq!(
            handler.events,
            vec![
                "sim:40:100",
                "sim:40:140",
                "advance:40:140",
                "poll:before packet:100",
                "public:100",
                "advance:40:140",
                "poll:after packet:100",
                "sim:40:180",
                "advance:40:180",
                "poll:before packet:140",
                "public:140",
                "advance:40:180",
                "poll:after packet:140",
                "advance:40:220",
                "poll:before packet:180",
                "public:180",
                "advance:40:220",
                "poll:after packet:180",
            ]
        );
    }

    #[test]
    fn simulator_cursor_keeps_independent_packet_positions_per_lookahead_group() {
        let packets = vec![trade_packet(100), trade_packet(140), trade_packet(180)];
        let mut cursor = SimulatorLookaheadCursor::new(vec![0, 40]);
        let mut handler = RecordingHandler::default();

        cursor
            .advance_simulator_to_public_time(&packets, 100, 1, &mut handler)
            .unwrap();
        cursor
            .advance_simulator_to_public_time(&packets, 140, 2, &mut handler)
            .unwrap();

        assert_eq!(
            handler.events,
            vec![
                "sim:0:100",
                "advance:0:100",
                "sim:40:100",
                "sim:40:140",
                "advance:40:140",
                "sim:0:140",
                "advance:0:140",
                "sim:40:180",
                "advance:40:180",
            ]
        );
    }

    #[test]
    fn simulator_cursor_preserves_public_order_for_equal_timestamp_packets() {
        let packets = vec![trade_packet(100), trade_packet(100), trade_packet(140)];
        let mut cursor = SimulatorLookaheadCursor::new(vec![0]);
        let mut handler = RecordingHandler::default();

        cursor
            .advance_simulator_to_public_time(&packets, 100, 1, &mut handler)
            .unwrap();
        cursor
            .advance_simulator_to_public_time(&packets, 100, 2, &mut handler)
            .unwrap();

        assert_eq!(
            handler.events,
            vec!["sim:0:100", "advance:0:100", "sim:0:100", "advance:0:100",]
        );
    }

    fn trade_packet(timestamp: Timestamp) -> MarketDataPacket {
        MarketDataPacket::new(vec![MarketDataUpdate::trade_update(
            "KURU1.MONUSDC",
            TradeUpdate::new(timestamp, Side::Buy, 100.0, 1.0),
        )])
    }
}
