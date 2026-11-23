//! Cycles for time-based transitions that come due with no packet or clock
//! tick to run one: a paused strategy whose PnL marks have stayed valid for the
//! resume delay, or, live, a feed whose hold for lost messages ran out. Each
//! runs one plain cycle at its deadline; the mode change or the feeds valid
//! again inside it evaluate every Actor.

use super::*;

impl StrategyEngine {
    /// When this strategy next needs a cycle with nothing else to run one, or
    /// `None`: the PnL-mark resume of a paused strategy, unless a deadline
    /// cycle already ran for it.
    pub fn next_deadline_ns(&self) -> Option<Timestamp> {
        self.strategy
            .state
            .pnl_mark_resume_deadline_ns()
            .filter(|&deadline_ns| self.last_deadline_ns != Some(deadline_ns))
    }

    /// Note that a deadline cycle at `timestamp` serves the deadline due by
    /// then, if any. One due later, such as a resume pending while a live
    /// feed's hold is released, stays pending.
    fn serve_deadline(&mut self, timestamp: Timestamp) {
        if let Some(deadline_ns) = self.next_deadline_ns()
            && deadline_ns <= timestamp
        {
            self.last_deadline_ns = Some(deadline_ns);
        }
    }

    /// One cycle at `timestamp`, with no packet or clock tick, for a deadline
    /// that came due. Advances `now_ns` to it first.
    pub fn on_deadline(
        &mut self,
        timestamp: Timestamp,
        trigger_type: ActionTriggerType,
    ) -> Result<StrategyEngineCycle, OrderManagerError> {
        let timestamp = self.market_data.cycle_timestamp(timestamp);
        self.serve_deadline(timestamp);
        let signal_notifications = self.market_data.set_now_ns(timestamp);
        let force_actor_evaluation = !self.strategy.state.launch_fair_value_initialized;
        self.collect_cycle(
            signal_notifications,
            timestamp,
            force_actor_evaluation,
            trigger_type,
        )
    }

    /// `on_deadline` for a strategy in a batch run, against the engine it
    /// shares with the others, which has already advanced `now_ns`.
    pub fn on_shared_deadline_cycle(
        &mut self,
        timestamp: Timestamp,
        trigger_type: ActionTriggerType,
        signal_notifications: &[SignalNotification],
        fair_values: &BTreeMap<SignalId, SignalSnapshot>,
        books: &BTreeMap<InstrumentId, BookEvent>,
        shared_market_data: &MarketDataEngine,
    ) -> Result<StrategyEngineCycle, OrderManagerError> {
        self.serve_deadline(timestamp);
        let force_actor_evaluation = !self.strategy.state.launch_fair_value_initialized;
        self.index_feeds_in(shared_market_data);
        let feeds_valid = self.feeds_valid_with(shared_market_data);
        self.collect_cycle_from(
            CycleNotifications::Omit(signal_notifications),
            timestamp,
            force_actor_evaluation,
            trigger_type,
            fair_values,
            CycleBooks::Shared {
                books,
                market_data: shared_market_data,
            },
            feeds_valid,
        )
    }
}

#[cfg(test)]
#[path = "engine_deadline_tests.rs"]
mod tests;
