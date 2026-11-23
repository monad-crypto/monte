//! Per-strategy PnL and markout history for the run each strategy is on, so
//! the page can chart it. Kept here rather than in the bot, which publishes
//! only its latest status: the viewer samples those statuses as they arrive.
//! A run that started before this viewer did has history only from when the
//! viewer first saw it.

use crate::state::ViewerStrategy;
use serde::Serialize;
use std::collections::{BTreeMap, VecDeque};

/// One point per this much of the bot's status time.
pub(crate) const HISTORY_SAMPLE_INTERVAL_NS: u64 = 5_000_000_000;

/// A day of points per strategy; older ones are dropped first.
pub(crate) const HISTORY_CAPACITY: usize = 24 * 60 * 60 / 5;

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct StrategyHistoryPoint {
    /// The bot's status timestamp.
    pub(crate) timestamp_ns: u64,
    pub(crate) pnl: Option<f64>,
    pub(crate) drawdown: Option<f64>,
    /// One per `horizons_seconds`, in its order; `None` where the status
    /// carried no markout for that horizon.
    pub(crate) markouts: Vec<Option<f64>>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub(crate) struct StrategyHistory {
    pub(crate) strategy_id: String,
    /// The run these points belong to; empty when there are none.
    pub(crate) session_id: String,
    pub(crate) sample_interval_ms: u64,
    /// The most points kept, so the page appending live statuses keeps no
    /// more than a reload would get.
    pub(crate) capacity: usize,
    pub(crate) horizons_seconds: Vec<u64>,
    pub(crate) points: Vec<StrategyHistoryPoint>,
}

#[derive(Default)]
pub(crate) struct StrategyHistories {
    by_strategy: BTreeMap<String, RunHistory>,
}

struct RunHistory {
    session_id: String,
    horizons_seconds: Vec<u64>,
    points: VecDeque<StrategyHistoryPoint>,
}

impl StrategyHistories {
    /// Sample a status the viewer applied. A new session starts the history
    /// over, since the chart is of one run.
    pub(crate) fn record(&mut self, strategy: &ViewerStrategy) {
        let run = self
            .by_strategy
            .entry(strategy.strategy_id.clone())
            .or_insert_with(|| RunHistory::new(strategy));
        if run.session_id != strategy.session_id {
            *run = RunHistory::new(strategy);
        }
        if run.points.back().is_some_and(|last| {
            strategy.timestamp_ns < last.timestamp_ns.saturating_add(HISTORY_SAMPLE_INTERVAL_NS)
        }) {
            return;
        }
        let point = StrategyHistoryPoint {
            timestamp_ns: strategy.timestamp_ns,
            pnl: strategy.pnl,
            drawdown: strategy.drawdown,
            markouts: run
                .horizons_seconds
                .iter()
                .map(|seconds| {
                    strategy
                        .markouts
                        .iter()
                        .find(|markout| markout.horizon_seconds == *seconds)
                        .map(|markout| markout.markout_quote)
                })
                .collect(),
        };
        run.points.push_back(point);
        if run.points.len() > HISTORY_CAPACITY {
            run.points.pop_front();
        }
    }

    pub(crate) fn history(&self, strategy_id: &str) -> StrategyHistory {
        let mut history = StrategyHistory {
            strategy_id: strategy_id.to_owned(),
            sample_interval_ms: HISTORY_SAMPLE_INTERVAL_NS / 1_000_000,
            capacity: HISTORY_CAPACITY,
            ..StrategyHistory::default()
        };
        if let Some(run) = self.by_strategy.get(strategy_id) {
            history.session_id = run.session_id.clone();
            history.horizons_seconds = run.horizons_seconds.clone();
            history.points = run.points.iter().cloned().collect();
        }
        history
    }
}

impl RunHistory {
    /// A run's horizons are fixed by the bot build, so its first status
    /// names them.
    fn new(strategy: &ViewerStrategy) -> Self {
        Self {
            session_id: strategy.session_id.clone(),
            horizons_seconds: strategy
                .markouts
                .iter()
                .map(|markout| markout.horizon_seconds)
                .collect(),
            points: VecDeque::new(),
        }
    }
}
