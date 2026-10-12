//! Live feed output: normalized updates on `md.<EXCHANGE>.<SYMBOL>.default`.
use super::MarketKey;
use crate::live_publish::{
    BestEffortNatsPublisher, LiveEnvelopeMeta, live_updates_from_market_data_updates,
    new_publisher_session_id,
};
use algo_mm_engine::MarketDataUpdate;
use chrono::Utc;
use std::collections::HashMap;

pub(crate) trait LiveSink {
    /// Publish one packet of `market`'s updates stamped `timestamp_ns`.
    fn publish(
        &mut self,
        exchange: &str,
        market_type: &str,
        market: &MarketKey,
        timestamp_ns: i64,
        updates: Vec<MarketDataUpdate>,
    );
}

/// Best-effort NATS publishing with per-market sequence numbers.
pub(crate) struct NatsLiveSink {
    publisher: BestEffortNatsPublisher,
    session: String,
    sequences: HashMap<String, i64>,
}

impl NatsLiveSink {
    /// `name` identifies the publisher, for example `crystal-market-data-writer`.
    pub(crate) fn from_env(name: &str, session_prefix: &str) -> Self {
        Self {
            publisher: BestEffortNatsPublisher::from_env(name),
            session: new_publisher_session_id(session_prefix),
            sequences: HashMap::new(),
        }
    }
}

impl LiveSink for NatsLiveSink {
    fn publish(
        &mut self,
        exchange: &str,
        market_type: &str,
        market: &MarketKey,
        timestamp_ns: i64,
        updates: Vec<MarketDataUpdate>,
    ) {
        let updates = live_updates_from_market_data_updates(updates);
        if updates.is_empty() {
            return;
        }
        let sequence = self.sequences.entry(market.symbol.clone()).or_insert(0);
        let received_ns = Utc::now().timestamp_nanos_opt().unwrap_or(timestamp_ns);
        let meta = LiveEnvelopeMeta::new(
            exchange,
            &market.symbol,
            *sequence,
            &self.session,
            timestamp_ns,
            received_ns,
        )
        .with_market_type(market_type);
        *sequence += 1;
        self.publisher.publish_envelope(meta, updates);
    }
}
