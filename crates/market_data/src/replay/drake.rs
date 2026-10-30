use super::continuation::ReplayContinuation;
use super::segments::Segments;
mod files;
mod state;
mod types;

use algo_mm_core::{InstrumentId, Timestamp};
use algo_mm_engine::MarketDataPacket;
use anyhow::{Context, Result, anyhow};
use serde::Deserialize;
use std::{
    fs,
    path::{Path, PathBuf},
};

use self::{
    files::{latest_snapshot, read_order_events},
    state::DrakeOrderBookState,
};
#[cfg(feature = "profiling")]
use super::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};
use super::{
    canonical_market_data_config_path, collect_packets, is_after_seed_position, mark_received,
};

pub(crate) struct DrakeHistoricalSource {
    markets: Vec<DrakeMarketConfig>,
}

impl DrakeHistoricalSource {
    pub(crate) fn new(market_data_config: Option<PathBuf>) -> Result<Self> {
        let config = DrakeMarketDataConfigFile::load(market_data_config)?;
        Ok(Self {
            markets: config
                .markets
                .into_iter()
                .map(|market| {
                    let id = market.id.context("Drake market missing id")?;
                    let symbol = market
                        .symbol
                        .with_context(|| format!("Drake market {id} missing symbol"))?;
                    Ok(DrakeMarketConfig {
                        id,
                        symbol: normalize_drake_symbol(&symbol),
                    })
                })
                .collect::<Result<Vec<_>>>()?,
        })
    }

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
        let market = self.market_for_instrument(instrument)?;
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

    fn market_for_instrument(&self, instrument: &InstrumentId) -> Result<DrakeMarketConfig> {
        self.markets
            .iter()
            .find(|market| market.instrument() == instrument.as_str())
            .cloned()
            .ok_or_else(|| anyhow!("no Drake market configured for instrument {instrument}"))
    }
}

#[derive(Default, Deserialize)]
struct DrakeMarketDataConfigFile {
    #[serde(default)]
    markets: Vec<DrakeMarketDataConfigMarket>,
}

impl DrakeMarketDataConfigFile {
    fn load(path: Option<PathBuf>) -> Result<Self> {
        let path =
            path.unwrap_or_else(|| canonical_market_data_config_path("drake-market-data.json"));
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        serde_json::from_str(&raw)
            .with_context(|| format!("failed to parse config {}", path.display()))
    }
}

#[derive(Deserialize)]
struct DrakeMarketDataConfigMarket {
    #[serde(default, alias = "market_id", alias = "marketId")]
    id: Option<u64>,
    #[serde(default)]
    symbol: Option<String>,
}

#[derive(Clone, Debug)]
struct DrakeMarketConfig {
    id: u64,
    symbol: String,
}

impl DrakeMarketConfig {
    fn instrument(&self) -> String {
        format!("DRAKE.{}", self.symbol)
    }
}

fn normalize_drake_symbol(value: &str) -> String {
    value.replace(['/', '-', '_'], "").to_ascii_uppercase()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_config_includes_observed_markets() {
        let source = DrakeHistoricalSource::new(None).unwrap();
        for instrument in [
            "DRAKE.BTCAUSDP",
            "DRAKE.ETHAUSDP",
            "DRAKE.SOLAUSDP",
            "DRAKE.MONAUSDP",
        ] {
            assert!(
                source
                    .market_for_instrument(&InstrumentId::from(instrument))
                    .is_ok(),
                "{instrument} should be configured"
            );
        }
    }
}
