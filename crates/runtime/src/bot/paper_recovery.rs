//! Paper-only backlog recovery. Lost deltas never reach the simulator or signals.
use super::*;

#[derive(Default)]
pub(super) struct PaperRecovery {
    waiting: BTreeSet<InstrumentId>,
    draining: bool,
    cancels_drained: bool,
    discarded: u64,
    episodes: u64,
    last_stale_ns: u64,
}

impl<V: LiveVenue> LiveRuntime<V> {
    /// `Some` means discard this envelope, after processing any cancel cycles.
    /// Every feed stays invalid until a fresh full snapshot replaces its book.
    pub(super) fn paper_delivery_gate(
        &mut self,
        envelope: &ParsedEnvelope,
        now: u64,
    ) -> Result<Option<Vec<StrategyEngineCycle>>, CliError> {
        if !self.runner.venue.is_paper() {
            return Ok(None);
        }
        let max_age = self
            .runner
            .engine
            .strategy
            .portfolio_policy
            .as_ref()
            .map_or(2.0, |p| p.config.max_feed_age_seconds);
        let stale =
            paper_delivery_is_stale(envelope.meta.published_ts_ns.unwrap_or(0), now, max_age);
        if !stale && self.paper_recovery.waiting.is_empty() {
            return Ok(None);
        }
        let quiet_ns = (max_age * 1_000_000_000.0) as u64;
        let mut cycles = Vec::new();
        if stale {
            if self.paper_recovery.episodes == 0
                || now.saturating_sub(self.paper_recovery.last_stale_ns) > quiet_ns
            {
                self.paper_recovery.episodes += 1;
                self.paper_recovery.draining = true;
                self.paper_recovery.cancels_drained = false;
                self.paper_recovery.waiting = self
                    .runner
                    .engine
                    .market_data
                    .feeds
                    .keys()
                    .cloned()
                    .collect();
                for instrument in &self.paper_recovery.waiting {
                    self.runner
                        .engine
                        .market_data
                        .set_feed_gapped(instrument, true);
                    if let Some(tracked) = self.feed_sequences.feeds.get_mut(instrument) {
                        tracked.hold_until_ns = None;
                    }
                }
                let message = format!(
                    "paper delivery backlog exceeds {max_age}s; source={} sequence={:?} session={:?}; canceling orders, discarding untrusted data and awaiting fresh full snapshots for {} feeds; portfolio preserved",
                    envelope.meta.instrument,
                    envelope.meta.publisher_sequence,
                    envelope.meta.publisher_session_id,
                    self.paper_recovery.waiting.len()
                );
                eprintln!("{message}");
                self.strategy_log.warn(now, message);
                cycles.push(
                    self.runner
                        .cancel_all_for_invalid_feed(now, ActionTriggerType::FeedGap)
                        .map_err(|error| CliError::Live(format!("{error:?}")))?,
                );
                self.record_market_cycles(&cycles);
                self.status_dirty = true;
            }
            self.paper_recovery.last_stale_ns = now;
            self.paper_recovery.draining = true;
            self.paper_recovery.discarded += 1;
            self.publish_paper_recovery();
            return Ok(Some(cycles));
        }
        // Old and fresh publishers interleave during a single queued burst.
        // Do not repeatedly restart recovery or reseed until delivery has
        // stayed fresh for one complete freshness window.
        if now.saturating_sub(self.paper_recovery.last_stale_ns) < quiet_ns {
            self.paper_recovery.discarded += 1;
            self.publish_paper_recovery();
            return Ok(Some(cycles));
        }
        self.paper_recovery.draining = false;
        if !self.paper_recovery.cancels_drained && self.open_order_count() == 0 {
            self.paper_recovery.cancels_drained = true;
        }
        let instrument = &envelope.meta.instrument;
        if self.paper_recovery.waiting.contains(instrument) {
            let snapshot = envelope.packet.as_ref().is_some_and(|packet| {
                !paper_delivery_is_stale(packet.timestamp(), now, max_age)
                    && !is_unexpected_snapshot(packet, &self.runner.engine.market_data)
                    && packet
                        .updates()
                        .first()
                        .is_some_and(|update| update.as_book_snapshot().is_some())
            });
            if !self.paper_recovery.cancels_drained || !snapshot {
                self.paper_recovery.discarded += 1;
                self.publish_paper_recovery();
                return Ok(Some(cycles));
            }
            // Deliberate, validated full-book replacement after discarded deltas.
            // Begin sequence tracking here, never release this hold on a timer.
            self.feed_sequences.feeds.remove(instrument);
            self.feed_sequences.reseeding.insert(instrument.clone());
            self.runner
                .engine
                .market_data
                .set_feed_gapped(instrument, false);
            self.paper_recovery.waiting.remove(instrument);
            let message = format!(
                "paper feed {instrument} resynchronized from fresh full snapshot sequence={:?} session={:?} packet_ts={:?}; {} feeds still await snapshots",
                envelope.meta.publisher_sequence,
                envelope.meta.publisher_session_id,
                envelope.packet.as_ref().map(MarketDataPacket::timestamp),
                self.paper_recovery.waiting.len()
            );
            self.strategy_log.info(now, message);
            self.status_dirty = true;
        }
        self.publish_paper_recovery();
        Ok(None)
    }

    fn publish_paper_recovery(&mut self) {
        let recovery = &self.paper_recovery;
        if recovery.episodes > 0 {
            self.runner.venue.observe_recovery(
                recovery.waiting.len(),
                recovery.discarded,
                recovery.episodes,
                recovery.draining,
            );
        }
    }
}
