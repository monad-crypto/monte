//! Opt-in NATS delivery-backlog recovery for `--live-sim`.
//!
//! When incoming envelopes lag past the configured `max_feed_age_seconds`,
//! open simulated orders are canceled, every feed is marked gapped, untrusted
//! backlog messages are drained for one full quiet window, and each feed stays
//! gapped until a fresh full book snapshot replaces its book—preserving
//! simulated positions and PnL across the gap.

use super::*;

#[derive(Default)]
pub(in crate::bot) struct BacklogRecovery {
    waiting: BTreeSet<InstrumentId>,
    draining: bool,
    cancels_drained: bool,
    discarded: u64,
    episodes: u64,
    last_stale_ns: u64,
}

#[cfg(test)]
impl BacklogRecovery {
    pub(in crate::bot) fn waiting_count(&self) -> usize {
        self.waiting.len()
    }

    pub(in crate::bot) fn discarded(&self) -> u64 {
        self.discarded
    }

    pub(in crate::bot) fn episodes(&self) -> u64 {
        self.episodes
    }

    pub(in crate::bot) fn is_draining(&self) -> bool {
        self.draining
    }
}

pub(in crate::bot) fn delivery_is_stale(
    published_ns: u64,
    received_ns: u64,
    max_age_seconds: f64,
) -> bool {
    published_ns == 0
        || received_ns.saturating_sub(published_ns) as f64 > max_age_seconds * 1_000_000_000.0
}

impl<V: LiveVenue> LiveRuntime<V> {
    /// Gate an incoming envelope when backlog recovery is enabled for the venue.
    ///
    /// Returns `Ok(Some(cycles))` when the envelope was discarded (carrying any
    /// cancel cycles triggered on entering recovery), or `Ok(None)` when the
    /// envelope should proceed normally into [`Self::on_envelope`].
    pub(in crate::bot) fn backlog_delivery_gate(
        &mut self,
        envelope: &ParsedEnvelope,
        received_ns: u64,
    ) -> Result<Option<Vec<StrategyEngineCycle>>, CliError> {
        let Some(max_age) = self.runner.venue.backlog_max_feed_age_seconds() else {
            return Ok(None);
        };
        let now = self.runner.engine.market_data.set_live_now_ns(received_ns);
        let stale = delivery_is_stale(envelope.meta.published_ts_ns.unwrap_or(0), now, max_age);
        if !stale && self.backlog_recovery.waiting.is_empty() {
            return Ok(None);
        }

        let quiet_ns = (max_age * 1_000_000_000.0) as u64;
        let mut cycles = Vec::new();
        if stale {
            if self.backlog_recovery.episodes == 0
                || now.saturating_sub(self.backlog_recovery.last_stale_ns) > quiet_ns
            {
                self.backlog_recovery.episodes += 1;
                self.backlog_recovery.draining = true;
                self.backlog_recovery.cancels_drained = false;
                self.backlog_recovery.waiting = self
                    .runner
                    .engine
                    .market_data
                    .feeds
                    .keys()
                    .cloned()
                    .collect();
                for instrument in &self.backlog_recovery.waiting {
                    self.runner
                        .engine
                        .market_data
                        .set_feed_gapped(instrument, true);
                    if let Some(tracked) = self.feed_sequences.feeds.get_mut(instrument) {
                        tracked.hold_until_ns = None;
                    }
                }
                let message = format!(
                    "live-sim delivery backlog exceeds {max_age}s; source={} sequence={:?} \
                     session={:?}; canceling orders, discarding untrusted data and awaiting \
                     fresh full snapshots for {} feeds",
                    envelope.meta.instrument,
                    envelope.meta.publisher_sequence,
                    envelope.meta.publisher_session_id,
                    self.backlog_recovery.waiting.len()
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
            self.backlog_recovery.last_stale_ns = now;
            self.backlog_recovery.draining = true;
            self.backlog_recovery.discarded += 1;
            return Ok(Some(cycles));
        }

        // Old and fresh publishers can interleave during a queued burst. Wait
        // for one complete freshness window before reseeding any feed.
        if now.saturating_sub(self.backlog_recovery.last_stale_ns) < quiet_ns {
            self.backlog_recovery.discarded += 1;
            return Ok(Some(cycles));
        }

        self.backlog_recovery.draining = false;
        if !self.backlog_recovery.cancels_drained && self.open_order_count() == 0 {
            self.backlog_recovery.cancels_drained = true;
        }
        if !self.backlog_recovery.cancels_drained {
            self.backlog_recovery.discarded += 1;
            return Ok(Some(cycles));
        }

        let instrument = &envelope.meta.instrument;
        if self.backlog_recovery.waiting.contains(instrument) {
            let is_fresh_snapshot = envelope.packet.as_ref().is_some_and(|packet| {
                !delivery_is_stale(packet.timestamp(), now, max_age)
                    && !is_unexpected_snapshot(packet, &self.runner.engine.market_data)
                    && packet
                        .updates()
                        .first()
                        .is_some_and(|update| update.as_book_snapshot().is_some())
            });
            if !is_fresh_snapshot {
                self.backlog_recovery.discarded += 1;
                return Ok(Some(cycles));
            }
            // Deliberate, validated full-book replacement after discarded
            // deltas. Restart sequence tracking here rather than releasing on
            // a timer.
            self.feed_sequences.feeds.remove(instrument);
            self.feed_sequences.reseeding.insert(instrument.clone());
            self.runner
                .engine
                .market_data
                .set_feed_gapped(instrument, false);
            self.backlog_recovery.waiting.remove(instrument);
            let message = format!(
                "live-sim feed {instrument} resynchronized from fresh full snapshot \
                 sequence={:?} session={:?} packet_ts={:?}; {} feeds still await snapshots",
                envelope.meta.publisher_sequence,
                envelope.meta.publisher_session_id,
                envelope.packet.as_ref().map(MarketDataPacket::timestamp),
                self.backlog_recovery.waiting.len()
            );
            self.strategy_log.info(now, message);
            self.status_dirty = true;
        }

        Ok(None)
    }
}
