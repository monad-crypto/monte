use super::continuation::ReplayContinuation;
use super::segments::Segments;
mod files;
mod state;
mod types;

use super::recorded_markets::{RecordedMarket, recorded_market};
use algo_mm_core::{InstrumentId, Timestamp};
use algo_mm_engine::MarketDataPacket;
use algo_mm_venues::drake::MarketDefinition;
use anyhow::{Context, Result, anyhow};
use serde::Deserialize;
use std::path::Path;

use self::{
    files::{latest_snapshot, read_order_events},
    state::DrakeOrderBookState,
};
#[cfg(feature = "profiling")]
use super::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};
use super::{collect_packets, is_after_seed_position, mark_received};

pub(crate) struct DrakeHistoricalSource;

impl DrakeHistoricalSource {
    pub(crate) fn load_packets(
        &self,
        market_data_root: &Path,
        instrument: &InstrumentId,
        start_ns: Timestamp,
        end_ns: Timestamp,
        require_end_coverage: bool,
        continuation: Option<&mut ReplayContinuation>,
        #[cfg(feature = "profiling")] mut profile: Option<&mut HistoricalReplayProfile>,
    ) -> Result<Vec<MarketDataPacket>> {
        let continuing = continuation.as_ref().is_some_and(|state| state.initialized);
        let market = self.market_for_instrument(market_data_root, instrument)?;
        let start_ns_i64 = i64::try_from(start_ns).context("start_ts exceeds i64")?;
        let end_ns_i64 = i64::try_from(end_ns).context("end_ts exceeds i64")?;

        #[cfg(feature = "profiling")]
        let snapshot_read_start = replay_profile_start(profile.as_deref());
        let seed_snapshot = if continuing {
            None
        } else {
            latest_snapshot(market_data_root, market.id, start_ns_i64)?
        };
        #[cfg(feature = "profiling")]
        record_replay_avro_read(
            profile.as_deref_mut(),
            snapshot_read_start,
            usize::from(seed_snapshot.is_some()),
        );
        let seed_position = seed_snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.chain_position);
        let event_start_ns = seed_snapshot
            .as_ref()
            .map(|snapshot| snapshot.timestamp_ns)
            .unwrap_or(start_ns_i64);

        let mut local_state = DrakeOrderBookState::default();
        let mut transient = Segments::transient();
        let (book, segments) = match continuation {
            Some(state) => state.book_and_segments::<DrakeOrderBookState>(),
            None => (&mut local_state, &mut transient),
        };
        let mut packets = Vec::new();
        #[cfg(feature = "profiling")]
        let seed_normalize_start = replay_profile_start(profile.as_deref());
        if let Some(snapshot) = seed_snapshot {
            let updates = book.apply_to_updates(snapshot, instrument.clone())?;
            if !updates.is_empty() {
                packets.push(MarketDataPacket::new(updates));
            }
        }
        #[cfg(feature = "profiling")]
        if let (Some(profile), Some(seed_normalize_start)) =
            (profile.as_deref_mut(), seed_normalize_start)
        {
            profile.record_packet_normalize(seed_normalize_start.elapsed());
        }

        let mut raw_events = Vec::new();
        let dataset_name = format!("{instrument} order events");
        #[cfg(feature = "profiling")]
        let raw_events_before = raw_events.len();
        #[cfg(feature = "profiling")]
        let event_read_start = replay_profile_start(profile.as_deref());
        read_order_events(
            segments,
            market_data_root,
            market.id,
            event_start_ns,
            end_ns_i64,
            &dataset_name,
            require_end_coverage,
            &mut raw_events,
        )?;
        raw_events
            .retain(|event| is_after_seed_position(seed_position, event.blockchain_attrs.as_ref()));
        #[cfg(feature = "profiling")]
        record_replay_avro_read(
            profile.as_deref_mut(),
            event_read_start,
            raw_events.len().saturating_sub(raw_events_before),
        );
        packets.extend(collect_packets(
            raw_events,
            |event| event.timestamp_ns,
            i64::MAX,
            |event| {
                let received_timestamp_ns = event.received_timestamp_ns;
                let mut updates = book.apply_to_updates(event, instrument.clone())?;
                mark_received(&mut updates, received_timestamp_ns);
                Ok(updates)
            },
            #[cfg(feature = "profiling")]
            profile.as_deref_mut(),
        )?);
        Ok(packets)
    }

    /// The market `instrument` names, from its market directory's newest
    /// segment header or, for segments recorded before definitions were
    /// written, its sidecar.
    fn market_for_instrument(
        &self,
        market_data_root: &Path,
        instrument: &InstrumentId,
    ) -> Result<DrakeMarketConfig> {
        let stream = market_data_root.join("drake").join("order_events");
        let (_, recorded) =
            recorded_market::<MarketDefinition, LegacyMarketEntry>(&stream, instrument.as_str())?
                .ok_or_else(|| {
                anyhow!(
                    "no Drake market recorded under {} for instrument {instrument}",
                    stream.display()
                )
            })?;
        Ok(match recorded {
            RecordedMarket::Definition(definition) => DrakeMarketConfig {
                id: definition.market_id,
            },
            RecordedMarket::Legacy(legacy) => DrakeMarketConfig {
                id: legacy
                    .market
                    .id
                    .with_context(|| format!("Drake sidecar for {instrument} has no id"))?,
            },
        })
    }
}

/// A market's entry in the retired config, as its sidecar holds it.
#[derive(Clone, Debug, Deserialize)]
struct LegacyMarketEntry {
    #[serde(default, alias = "market_id", alias = "marketId")]
    id: Option<u64>,
}

#[derive(Clone, Debug)]
struct DrakeMarketConfig {
    id: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sidecar_names_a_market_recorded_before_headers() {
        let root = std::env::temp_dir().join(format!("drake_sidecar_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        crate::replay::recorded_markets::write_legacy_market(
            &root.join("drake/order_events/4"),
            "drake",
            "DRAKE.MONAUSDP",
            serde_json::json!({"id": 4, "symbol": "MONAUSDP"}),
            serde_json::json!({"chain_id": 143}),
        );
        let source = DrakeHistoricalSource;
        let market = source
            .market_for_instrument(&root, &InstrumentId::from("DRAKE.MONAUSDP"))
            .unwrap();
        assert_eq!(market.id, 4);
        assert!(
            source
                .market_for_instrument(&root, &InstrumentId::from("DRAKE.BTCAUSDP"))
                .is_err()
        );
        let _ = std::fs::remove_dir_all(&root);
    }
}
