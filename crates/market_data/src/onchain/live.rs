//! Live stream output: normalized updates on `md.<EXCHANGE>.<SYMBOL>.<channel>`,
//! `default` for finalized blocks and `proposed` for the proposed channel (see
//! [`super::speculative`]).
use super::MarketKey;
use crate::live_publish::{
    BestEffortNatsPublisher, LiveEnvelopeMeta, live_updates_from_market_data_updates,
    new_publisher_session_id,
};
use algo_mm_engine::MarketDataUpdate;
use std::collections::HashMap;

pub(crate) trait LiveSink {
    /// Publish one packet of `market`'s updates from block time
    /// `timestamp_ns`, received at `received_ns`, which consumers run it on.
    fn publish(
        &mut self,
        exchange: &str,
        market_type: &str,
        market: &MarketKey,
        timestamp_ns: i64,
        received_ns: i64,
        updates: Vec<MarketDataUpdate>,
    );

    /// As [`Self::publish`], for updates block `block` produced, as opposed
    /// to a book snapshot. The proposed channel forwards these for blocks it
    /// did not see proposed.
    #[allow(clippy::too_many_arguments)]
    fn publish_block(
        &mut self,
        _block: u64,
        exchange: &str,
        market_type: &str,
        market: &MarketKey,
        timestamp_ns: i64,
        received_ns: i64,
        updates: Vec<MarketDataUpdate>,
    ) {
        self.publish(
            exchange,
            market_type,
            market,
            timestamp_ns,
            received_ns,
            updates,
        );
    }

    /// Start a new publisher session, numbering every market from zero
    /// again. A consumer re-seeds a feed from the first book snapshot of a new
    /// session, which is how the proposed channel replaces a book it got
    /// wrong.
    fn new_session(&mut self) {}
}

/// Best-effort NATS publishing with per-market sequence numbers.
pub(crate) struct NatsLiveSink {
    publisher: BestEffortNatsPublisher,
    session_prefix: String,
    channel: &'static str,
    session: String,
    sequences: HashMap<String, i64>,
}

impl NatsLiveSink {
    /// `name` identifies the publisher, for example `crystal-market-data-writer`.
    pub(crate) fn from_env(name: &str, session_prefix: &str, channel: &'static str) -> Self {
        Self {
            publisher: BestEffortNatsPublisher::from_env(name),
            session_prefix: session_prefix.to_owned(),
            channel,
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
        received_ns: i64,
        updates: Vec<MarketDataUpdate>,
    ) {
        let updates = live_updates_from_market_data_updates(updates);
        if updates.is_empty() {
            return;
        }
        let sequence = self.sequences.entry(market.symbol.clone()).or_insert(0);
        let mut meta = LiveEnvelopeMeta::new(
            exchange,
            &market.symbol,
            *sequence,
            &self.session,
            timestamp_ns,
            received_ns,
        )
        .with_market_type(market_type);
        meta.channel = self.channel.to_owned();
        *sequence += 1;
        self.publisher.publish_envelope(meta, updates);
    }

    fn new_session(&mut self) {
        self.session = new_publisher_session_id(&self.session_prefix);
        self.sequences.clear();
    }
}
