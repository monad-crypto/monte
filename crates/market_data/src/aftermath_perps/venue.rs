//! Aftermath Perpetuals as a [`SuiVenue`] for the shared `sui_onchain` engine.

use std::collections::HashMap;
use std::fs::{self, File};
use std::io::BufWriter;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use apache_avro::types::Value as AvroValue;
use monte_engine::MarketDataUpdate;
use monte_sui_chain::ChainEvent;
use monte_sui_chain::objects::ObjectReader;
use monte_venues::aftermath_perps::definition::VENUE;

use crate::onchain::DatasetSpec;
use crate::onchain::engine::{ALLOW_EMPTY_BOOK_START, empty_book_start_allowed};
use crate::sui_onchain::{
    CheckpointOutput, CheckpointRef, Datasets, EventFilter, HeldMarkets, MarketKey, Seed,
    SeedBlock, SuiVenue,
};

use super::DATA_DIR_NAME;
use super::avro;
use super::book::{Anomaly, EventContext, PerpsBook};
use super::config::MarketConfig;
use super::events::{EVENTS_MODULE, MarketId, PerpsEvent, decode_event};
use super::funding::{
    FundingEvent, FundingRecord, FundingRecordContext, decode_funding_event, write_funding_avro,
};
use super::normalize;
use super::recover::recover;
use super::seed;

/// Every configured market's order book at a checkpoint boundary.
#[derive(Clone, Debug)]
pub(crate) struct AftermathPerpsState {
    pub(crate) books: Vec<PerpsBook>,
}

pub(crate) struct AftermathPerpsVenue {
    markets: Vec<MarketKey>,
    configs: Vec<MarketConfig>,
    collateral_decimals: Vec<u8>,
    market_indices: HashMap<MarketId, usize>,
    object_reader: Option<ObjectReader>,
    seed_from_chain: bool,
    start_checkpoint: Option<u64>,
    funding_output_dir: Option<PathBuf>,
    anomaly_counts: Vec<u64>,
    #[cfg(test)]
    funding_buffers: Vec<Vec<FundingRecord>>,
}

fn parse_collateral_decimals(cfg: &MarketConfig) -> u8 {
    cfg.definition
        .as_deref()
        .and_then(|json| {
            serde_json::from_str::<monte_venues::aftermath_perps::definition::MarketDefinition>(
                json,
            )
            .ok()
        })
        .and_then(|def| u8::try_from(def.collateral_decimals).ok())
        .unwrap_or(6)
}

fn market_key(config: &MarketConfig) -> MarketKey {
    MarketKey {
        dir: config.clearing_house_id.clone(),
        instrument: config.instrument.as_str().to_owned(),
        symbol: config.symbol.clone(),
        definition: config.definition.clone(),
    }
}

impl AftermathPerpsVenue {
    pub(crate) fn new(configs: Vec<MarketConfig>) -> Self {
        let markets = configs.iter().map(market_key).collect();
        let collateral_decimals = configs.iter().map(parse_collateral_decimals).collect();
        let market_indices = configs
            .iter()
            .enumerate()
            .map(|(index, config)| (config.market_id, index))
            .collect();
        let market_count = configs.len();
        Self {
            markets,
            configs,
            collateral_decimals,
            market_indices,
            object_reader: None,
            seed_from_chain: false,
            start_checkpoint: None,
            funding_output_dir: None,
            anomaly_counts: vec![0; market_count],
            #[cfg(test)]
            funding_buffers: vec![Vec::new(); market_count],
        }
    }

    /// Total book anomalies observed across all configured markets.
    #[allow(dead_code)]
    pub(crate) fn anomaly_count(&self) -> u64 {
        self.anomaly_counts.iter().copied().sum()
    }

    /// Book anomalies observed for `market_idx`.
    #[allow(dead_code)]
    pub(crate) fn market_anomaly_count(&self, market_idx: usize) -> u64 {
        self.anomaly_counts.get(market_idx).copied().unwrap_or(0)
    }

    fn record_anomaly(
        &mut self,
        market_idx: usize,
        checkpoint: u64,
        event_index: u64,
        anomaly: &Anomaly,
    ) {
        let count = &mut self.anomaly_counts[market_idx];
        *count = count.saturating_add(1);
        eprintln!(
            "{VENUE} {}: warning: book anomaly checkpoint={checkpoint} event_index={event_index} \
             anomaly_count={count} anomaly={anomaly:?}",
            self.configs[market_idx].instrument
        );
    }

    /// Enables persisting decoded `UpdatedFunding` / `SettledFunding` events as
    /// Avro files (`aftermath_perps_funding.avsc`) under `dir/<clearing_house_id>/`.
    pub(crate) fn with_funding_output_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.funding_output_dir = Some(dir.into());
        self
    }

    /// Returns all funding records decoded and buffered for `market_idx`.
    #[cfg(test)]
    pub(crate) fn funding_records(&self, market_idx: usize) -> &[FundingRecord] {
        self.funding_buffers
            .get(market_idx)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    fn collateral_decimals_for(&self, market_idx: usize) -> u8 {
        self.collateral_decimals
            .get(market_idx)
            .copied()
            .unwrap_or(6)
    }

    fn write_checkpoint_funding(
        &self,
        dir: &Path,
        market_idx: usize,
        checkpoint: u64,
        records: &[FundingRecord],
    ) -> Result<()> {
        let market_dir = dir.join(&self.configs[market_idx].clearing_house_id);
        fs::create_dir_all(&market_dir).with_context(|| {
            format!(
                "creating Aftermath Perps funding directory {}",
                market_dir.display()
            )
        })?;
        let final_path = market_dir.join(format!("funding_cp_{checkpoint}.avro"));
        let tmp_path = market_dir.join(format!(".funding_cp_{checkpoint}.avro.tmp"));
        {
            let file = File::create(&tmp_path).with_context(|| {
                format!(
                    "creating temporary funding Avro file {}",
                    tmp_path.display()
                )
            })?;
            let writer = BufWriter::new(file);
            write_funding_avro(writer, records).with_context(|| {
                format!(
                    "writing {} funding records for {} at checkpoint {checkpoint}",
                    records.len(),
                    self.configs[market_idx].instrument
                )
            })?;
        }
        fs::rename(&tmp_path, &final_path).with_context(|| {
            format!(
                "renaming funding Avro file {} -> {}",
                tmp_path.display(),
                final_path.display()
            )
        })?;
        Ok(())
    }

    /// Enable on-chain B+ tree book seeding over Sui GraphQL.
    pub(crate) fn with_object_reader(
        mut self,
        reader: ObjectReader,
        seed_from_chain: bool,
    ) -> Self {
        self.object_reader = Some(reader);
        self.seed_from_chain = seed_from_chain;
        self
    }

    /// Explicit `START_CHECKPOINT` for follow mode when the archive is empty.
    pub(crate) fn with_start_checkpoint(mut self, start_checkpoint: Option<u64>) -> Self {
        self.start_checkpoint = start_checkpoint;
        self
    }

    /// Seed every market by walking its on-chain B+ tree at `checkpoint` (or
    /// each market's own checkpoint in `ahead`). Returns `Ok(None)` if any
    /// market's walk fails so the caller can fall back to the archive.
    async fn walked_seed(
        &self,
        reader: &ObjectReader,
        checkpoint: u64,
        ahead: &[(usize, u64)],
    ) -> Result<Option<Seed<AftermathPerpsState>>> {
        let mut books = Vec::with_capacity(self.configs.len());
        for (index, config) in self.configs.iter().enumerate() {
            let target = ahead
                .iter()
                .find(|(market, _)| *market == index)
                .map_or(checkpoint, |(_, cp)| *cp);
            match seed::read_seed(reader, config.market_id, target).await {
                Ok(book_seed) => books.push(book_seed.book()),
                Err(error) => {
                    eprintln!(
                        "{VENUE}: walking the book for {} ({}) at checkpoint {target} failed, \
                         falling back to the archive: {error:#}",
                        config.instrument, config.clearing_house_id
                    );
                    return Ok(None);
                }
            }
        }
        eprintln!(
            "{VENUE}: seeded {} markets by walking the chain at checkpoint {checkpoint}{}",
            self.configs.len(),
            match ahead.len() {
                0 => String::new(),
                n => format!(" ({n} ahead of it at their own checkpoints)"),
            }
        );
        Ok(Some(Seed {
            at: SeedBlock::At(checkpoint),
            state: AftermathPerpsState { books },
            ahead: ahead.to_vec(),
        }))
    }
}

impl SuiVenue for AftermathPerpsVenue {
    type State = AftermathPerpsState;

    fn exchange(&self) -> &'static str {
        VENUE
    }

    fn market_type(&self) -> &'static str {
        "perp"
    }

    fn datasets(&self) -> Datasets {
        Datasets {
            root_dir: DATA_DIR_NAME,
            incremental: DatasetSpec {
                name: "order_events",
                schema: avro::order_event_schema(),
            },
            snapshot: DatasetSpec {
                name: "orderbook_snapshots",
                schema: avro::snapshot_schema(),
            },
        }
    }

    fn markets(&self) -> &[MarketKey] {
        &self.markets
    }

    fn event_filter(&self) -> EventFilter {
        EventFilter::prefixes([format!("{EVENTS_MODULE}::")])
    }

    fn empty_state(&self) -> Self::State {
        AftermathPerpsState {
            books: vec![PerpsBook::new(); self.configs.len()],
        }
    }

    async fn seed(
        &self,
        root: &Path,
        at: Option<&CheckpointRef>,
    ) -> Result<Option<Seed<Self::State>>> {
        let walk = self
            .seed_from_chain
            .then_some(self.object_reader.as_ref())
            .flatten();
        if let (Some(at), Some(reader)) = (at, walk)
            && let Some(seed) = self.walked_seed(reader, at.sequence, &[]).await?
        {
            return Ok(Some(seed));
        }

        let target_ns = at.map_or(i64::MAX, |at| at.timestamp_ns);
        let seed = recover(root, &self.configs, target_ns)?;

        if let (Some(at), None) = (at, seed.as_ref()) {
            ensure!(
                walk.is_none() || empty_book_start_allowed(),
                "{VENUE}: cannot seed a backfill at checkpoint {}: the chain walk failed and \
                 the archive under {} holds nothing to fall back to. Starting from an empty book \
                 would silently record every resting order as absent for the whole range. Fix \
                 SUI_GRAPHQL_URL, or set {ALLOW_EMPTY_BOOK_START}=true if the book really is \
                 empty there.",
                at.sequence,
                root.display()
            );
        }

        if let (
            None,
            Some(reader),
            Some(Seed {
                at: SeedBlock::At(checkpoint),
                ahead,
                ..
            }),
        ) = (at, walk, seed.as_ref())
            && let Some(walked) = self.walked_seed(reader, *checkpoint, ahead).await?
        {
            return Ok(Some(walked));
        }

        if let (None, Some(reader), None) = (at, walk, seed.as_ref()) {
            let checkpoint = match self.start_checkpoint {
                Some(start) => start.saturating_sub(1),
                None => reader
                    .latest_checkpoint()
                    .await
                    .context("reading latest checkpoint from Sui GraphQL for initial seed")?,
            };
            if let Some(walked) = self.walked_seed(reader, checkpoint, &[]).await? {
                return Ok(Some(walked));
            }
            ensure!(
                empty_book_start_allowed(),
                "{VENUE}: cannot seed live recording at checkpoint {checkpoint}: the chain walk \
                 failed and the archive under {} holds nothing to fall back to. Starting from an \
                 empty book would publish a partial book snapshot and silently record every \
                 resting order as absent. Fix SUI_GRAPHQL_URL, or set \
                 {ALLOW_EMPTY_BOOK_START}=true if the book really is empty there.",
                root.display()
            );
        }

        Ok(seed)
    }

    fn apply_checkpoint(
        &mut self,
        state: &mut Self::State,
        checkpoint: &CheckpointRef,
        events: &[ChainEvent],
        held: &HeldMarkets,
    ) -> Result<CheckpointOutput> {
        let mut output = CheckpointOutput::default();
        let timestamp_ns = u64::try_from(checkpoint.timestamp_ns).with_context(|| {
            format!(
                "checkpoint {} has negative timestamp {}",
                checkpoint.sequence, checkpoint.timestamp_ns
            )
        })?;
        let mut cp_funding: Vec<Vec<FundingRecord>> = vec![Vec::new(); self.configs.len()];
        for event in events {
            let decoded = decode_event(&event.event_type, &event.contents).with_context(|| {
                format!(
                    "decoding {} at checkpoint {} event {}",
                    event.event_type, checkpoint.sequence, event.event_index
                )
            })?;
            let Some(decoded) = decoded else {
                match decode_funding_event(&event.event_type, &event.contents) {
                    Ok(Some(funding_event)) => match funding_event {
                        FundingEvent::UpdatedFunding(upd) => {
                            let Some(&market_idx) = self.market_indices.get(&upd.market) else {
                                continue;
                            };
                            if held.contains(market_idx) {
                                continue;
                            }
                            match FundingRecord::from_updated_funding(
                                &FundingRecordContext {
                                    checkpoint: checkpoint.sequence,
                                    tx_digest: event.transaction_digest.clone(),
                                    event_index: event.event_index,
                                    timestamp_ns,
                                    instrument: self.configs[market_idx].instrument.to_string(),
                                    index_price_e9: None,
                                    mark_price_e9: None,
                                    collateral_decimals: self.collateral_decimals_for(market_idx),
                                },
                                &upd,
                            ) {
                                Ok(record) => cp_funding[market_idx].push(record),
                                Err(error) => {
                                    eprintln!(
                                        "{VENUE} {}: warning: skipping UpdatedFunding record \
                                         checkpoint={} event_index={}: {error:#}",
                                        self.configs[market_idx].instrument,
                                        checkpoint.sequence,
                                        event.event_index
                                    );
                                }
                            }
                        }
                        FundingEvent::SettledFunding(settled) => {
                            let Some(&market_idx) = self.market_indices.get(&settled.market) else {
                                continue;
                            };
                            if held.contains(market_idx) {
                                continue;
                            }
                            match FundingRecord::from_settled_funding(
                                &FundingRecordContext {
                                    checkpoint: checkpoint.sequence,
                                    tx_digest: event.transaction_digest.clone(),
                                    event_index: event.event_index,
                                    timestamp_ns,
                                    instrument: self.configs[market_idx].instrument.to_string(),
                                    index_price_e9: None,
                                    mark_price_e9: None,
                                    collateral_decimals: self.collateral_decimals_for(market_idx),
                                },
                                &settled,
                            ) {
                                Ok(record) => cp_funding[market_idx].push(record),
                                Err(error) => {
                                    eprintln!(
                                        "{VENUE} {}: warning: skipping SettledFunding record \
                                         checkpoint={} event_index={}: {error:#}",
                                        self.configs[market_idx].instrument,
                                        checkpoint.sequence,
                                        event.event_index
                                    );
                                }
                            }
                        }
                    },
                    Ok(None) => {}
                    Err(error) => {
                        eprintln!(
                            "{VENUE}: warning: failed decoding funding {} checkpoint={} \
                             event_index={}: {error:#}",
                            event.event_type, checkpoint.sequence, event.event_index
                        );
                    }
                }
                continue;
            };
            let ctx = EventContext {
                timestamp_ns,
                checkpoint: checkpoint.sequence,
                transaction_index: event.transaction_index,
                event_index: event.event_index,
                transaction_digest: event.transaction_digest.clone(),
            };
            match decoded {
                PerpsEvent::PostedOrder(order) => {
                    let Some(&market_idx) = self.market_indices.get(&order.market) else {
                        continue;
                    };
                    if held.contains(market_idx) {
                        continue;
                    }
                    let applied = state.books[market_idx].apply_posted(&order);
                    if let Some(anomaly) = applied.anomaly.as_ref() {
                        self.record_anomaly(
                            market_idx,
                            checkpoint.sequence,
                            event.event_index,
                            anomaly,
                        );
                    }
                    let row = avro::build_posted_avro(&ctx, &order, applied.change.as_ref())?;
                    output.row(market_idx, event, 0, row);
                    if let Some(update) = normalize::posted_order(
                        &self.configs[market_idx].instrument,
                        &ctx,
                        &applied,
                    ) {
                        output.live.push((market_idx, update));
                    }
                }
                PerpsEvent::CanceledOrder(order) => {
                    let Some(&market_idx) = self.market_indices.get(&order.market) else {
                        continue;
                    };
                    if held.contains(market_idx) {
                        continue;
                    }
                    let applied = state.books[market_idx].apply_canceled(&order);
                    if let Some(anomaly) = applied.anomaly.as_ref() {
                        self.record_anomaly(
                            market_idx,
                            checkpoint.sequence,
                            event.event_index,
                            anomaly,
                        );
                    }
                    let row = avro::build_canceled_avro(&ctx, &order, applied.change.as_ref())?;
                    output.row(market_idx, event, 0, row);
                    if let Some(update) = normalize::canceled_order(
                        &self.configs[market_idx].instrument,
                        &ctx,
                        &applied,
                    ) {
                        output.live.push((market_idx, update));
                    }
                }
                PerpsEvent::FilledMakerOrders(filled) => {
                    for (index, fill) in filled.fills.iter().enumerate() {
                        let sub_index = u32::try_from(index)
                            .context("FilledMakerOrders fill count exceeds u32")?;
                        let Some(&market_idx) = self.market_indices.get(&fill.market) else {
                            continue;
                        };
                        if held.contains(market_idx) {
                            continue;
                        }
                        let applied = state.books[market_idx].apply_fill(fill);
                        if let Some(anomaly) = applied.anomaly.as_ref() {
                            self.record_anomaly(
                                market_idx,
                                checkpoint.sequence,
                                event.event_index,
                                anomaly,
                            );
                        }
                        let row = avro::build_filled_maker_avro(
                            &ctx,
                            sub_index,
                            fill,
                            filled.book_price,
                            applied.change.as_ref(),
                        )?;
                        output.row(market_idx, event, sub_index, row);
                        if let Some(update) = normalize::maker_fill(
                            &self.configs[market_idx].instrument,
                            &ctx,
                            sub_index,
                            &applied,
                        ) {
                            output.live.push((market_idx, update));
                        }
                    }
                }
                PerpsEvent::FilledTakerOrder(_) => {}
            }
        }
        for (market_idx, records) in cp_funding.into_iter().enumerate() {
            if records.is_empty() {
                continue;
            }
            if let Some(dir) = &self.funding_output_dir
                && let Err(error) =
                    self.write_checkpoint_funding(dir, market_idx, checkpoint.sequence, &records)
            {
                eprintln!(
                    "{VENUE} {}: warning: failed writing funding Avro checkpoint={}: {error:#}",
                    self.configs[market_idx].instrument, checkpoint.sequence
                );
            }
            #[cfg(test)]
            self.funding_buffers[market_idx].extend(records);
        }
        Ok(output)
    }

    fn snapshot(
        &self,
        state: &Self::State,
        market: usize,
        at: &CheckpointRef,
        timestamp_ns: i64,
    ) -> Result<Option<AvroValue>> {
        let config = &self.configs[market];
        avro::build_snapshot_avro(
            timestamp_ns,
            at,
            &config.clearing_house_id,
            &config.symbol,
            &state.books[market],
        )
        .map(Some)
    }

    fn live_snapshot(
        &self,
        state: &Self::State,
        market: usize,
        timestamp_ns: i64,
    ) -> Option<MarketDataUpdate> {
        let timestamp_ns = u64::try_from(timestamp_ns).ok()?;
        let config = &self.configs[market];
        Some(normalize::order_book_snapshot(
            &config.instrument,
            timestamp_ns,
            &state.books[market],
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aftermath_perps::funding::{
        FundingEventKind, IFIXED_ONE, i128_to_ifixed, read_funding_avro,
    };
    use monte_core::InstrumentId;

    fn sample_market_config() -> (MarketId, MarketConfig) {
        let ch = "0x82a38960815f6983bbc50160723dbe774a37b8b88962bc8661ae9d8c3890935e";
        let market_id = MarketId::from_hex(ch).unwrap();
        let cfg = MarketConfig {
            market_id,
            clearing_house_id: ch.to_owned(),
            instrument: InstrumentId::from("AFPERPS.BTCUSDCP"),
            symbol: "BTCUSDCP".to_owned(),
            definition: None,
        };
        (market_id, cfg)
    }

    #[test]
    fn apply_checkpoint_decodes_and_writes_updated_and_settled_funding_avro() {
        let (market_id, cfg) = sample_market_config();
        let dir = std::env::temp_dir().join(format!(
            "afperps-funding-venue-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut venue = AftermathPerpsVenue::new(vec![cfg.clone()]).with_funding_output_dir(&dir);
        let mut state = venue.empty_state();
        let cp = CheckpointRef {
            sequence: 42_000,
            digest: "cp42000".to_owned(),
            timestamp_ns: 1_796_792_700_000_000_000,
        };

        // Encode UpdatedFunding BCS (104 bytes)
        let mut upd_bcs = Vec::with_capacity(104);
        upd_bcs.extend_from_slice(&market_id.0);
        upd_bcs.extend_from_slice(&i128_to_ifixed(5 * IFIXED_ONE).0);
        upd_bcs.extend_from_slice(&i128_to_ifixed(4 * IFIXED_ONE).0);
        upd_bcs.extend_from_slice(&1_796_792_700_000u64.to_le_bytes());

        // Encode SettledFunding BCS (168 bytes)
        let mut settled_bcs = Vec::with_capacity(168);
        settled_bcs.extend_from_slice(&market_id.0);
        settled_bcs.extend_from_slice(&77u64.to_le_bytes());
        settled_bcs.extend_from_slice(&i128_to_ifixed(-2 * IFIXED_ONE).0);
        settled_bcs.extend_from_slice(&i128_to_ifixed(1000 * IFIXED_ONE).0);
        settled_bcs.extend_from_slice(&i128_to_ifixed(5 * IFIXED_ONE).0);
        settled_bcs.extend_from_slice(&i128_to_ifixed(4 * IFIXED_ONE).0);

        let events = vec![
            ChainEvent {
                transaction_index: 0,
                event_index: 1,
                transaction_digest: "TxFunding1".to_owned(),
                event_type: format!("{EVENTS_MODULE}::UpdatedFunding"),
                contents: upd_bcs,
            },
            ChainEvent {
                transaction_index: 1,
                event_index: 2,
                transaction_digest: "TxFunding2".to_owned(),
                event_type: format!("{EVENTS_MODULE}::SettledFunding"),
                contents: settled_bcs,
            },
        ];

        let out = venue
            .apply_checkpoint(&mut state, &cp, &events, &HeldMarkets::default())
            .unwrap();
        assert!(out.rows.is_empty());
        assert_eq!(venue.funding_records(0).len(), 2);
        assert_eq!(
            venue.funding_records(0)[0].event_kind,
            FundingEventKind::UpdatedFunding
        );
        assert_eq!(
            venue.funding_records(0)[1].event_kind,
            FundingEventKind::SettledFunding
        );

        let avro_path = dir
            .join(&cfg.clearing_house_id)
            .join("funding_cp_42000.avro");
        let file = File::open(&avro_path).unwrap();
        let read_back = read_funding_avro(file).unwrap();
        assert_eq!(read_back.len(), 2);
        assert_eq!(read_back[0].cum_funding_rate_long_ifixed, 5 * IFIXED_ONE);
        assert_eq!(read_back[1].account_id, Some(77));
        assert_eq!(
            read_back[1].collateral_change_usd_ifixed,
            Some(-2 * IFIXED_ONE)
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn apply_checkpoint_isolates_funding_io_errors_from_book_recording() {
        let (market_id, cfg) = sample_market_config();
        // Point funding_output_dir to a regular file so directory creation fails with an I/O error.
        let blocking_file = std::env::temp_dir().join(format!(
            "afperps-funding-io-err-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::write(&blocking_file, b"not a directory").unwrap();

        let mut venue = AftermathPerpsVenue::new(vec![cfg]).with_funding_output_dir(&blocking_file);
        let mut state = venue.empty_state();
        let cp = CheckpointRef {
            sequence: 42_001,
            digest: "cp42001".to_owned(),
            timestamp_ns: 1_796_792_701_000_000_000,
        };

        let mut upd_bcs = Vec::with_capacity(104);
        upd_bcs.extend_from_slice(&market_id.0);
        upd_bcs.extend_from_slice(&i128_to_ifixed(5 * IFIXED_ONE).0);
        upd_bcs.extend_from_slice(&i128_to_ifixed(4 * IFIXED_ONE).0);
        upd_bcs.extend_from_slice(&1_796_792_701_000u64.to_le_bytes());

        // Also include a PostedOrder in the same checkpoint to verify book recording survives.
        let order_id: u128 = (100_000_000_000u128 << 64) | 1;
        let mut posted_bcs = Vec::new();
        posted_bcs.extend_from_slice(&market_id.0);
        posted_bcs.extend_from_slice(&7u64.to_le_bytes()); // account_id
        posted_bcs.extend_from_slice(&order_id.to_le_bytes());
        posted_bcs.push(0); // client_order_id = None
        posted_bcs.extend_from_slice(&1_000_000_000u64.to_le_bytes()); // order_size
        posted_bcs.push(0); // reduce_only = false
        posted_bcs.push(0); // expiration_timestamp_ms = None
        posted_bcs.push(0); // integrator_id = None
        posted_bcs.extend_from_slice(&0u32.to_le_bytes()); // integrator_fee_rate
        posted_bcs.extend_from_slice(&[0u8; 32]); // mark_price
        posted_bcs.push(0); // book_price = None

        let events = vec![
            ChainEvent {
                transaction_index: 0,
                event_index: 0,
                transaction_digest: "TxPost".to_owned(),
                event_type: format!("{EVENTS_MODULE}::PostedOrder"),
                contents: posted_bcs,
            },
            ChainEvent {
                transaction_index: 1,
                event_index: 1,
                transaction_digest: "TxFunding".to_owned(),
                event_type: format!("{EVENTS_MODULE}::UpdatedFunding"),
                contents: upd_bcs,
            },
        ];

        let out = venue
            .apply_checkpoint(&mut state, &cp, &events, &HeldMarkets::default())
            .expect("funding I/O error must not abort book recording");
        assert_eq!(out.rows.len(), 1);
        assert_eq!(out.live.len(), 1);
        assert_eq!(state.books[0].order_count(), 1);

        let _ = fs::remove_file(&blocking_file);
    }

    #[test]
    fn apply_checkpoint_tracks_book_anomalies() {
        let (market_id, cfg) = sample_market_config();
        let mut venue = AftermathPerpsVenue::new(vec![cfg]);
        let mut state = venue.empty_state();
        let cp = CheckpointRef {
            sequence: 42_002,
            digest: "cp42002".to_owned(),
            timestamp_ns: 1_796_792_702_000_000_000,
        };

        // Cancel an order that is not resting in the book -> Anomaly::UnknownOrder.
        let order_id: u128 = (100_000_000_000u128 << 64) | 99;
        let mut canceled_bcs = Vec::new();
        canceled_bcs.extend_from_slice(&market_id.0);
        canceled_bcs.extend_from_slice(&7u64.to_le_bytes()); // account_id
        canceled_bcs.extend_from_slice(&1_000_000_000u64.to_le_bytes()); // size
        canceled_bcs.extend_from_slice(&order_id.to_le_bytes());
        canceled_bcs.push(0); // client_order_id = None
        canceled_bcs.push(0); // cancelation_reason
        canceled_bcs.push(0); // book_price = None

        let events = vec![ChainEvent {
            transaction_index: 0,
            event_index: 0,
            transaction_digest: "TxCancel".to_owned(),
            event_type: format!("{EVENTS_MODULE}::CanceledOrder"),
            contents: canceled_bcs,
        }];

        let _ = venue
            .apply_checkpoint(&mut state, &cp, &events, &HeldMarkets::default())
            .unwrap();
        assert_eq!(venue.anomaly_count(), 1);
        assert_eq!(venue.market_anomaly_count(0), 1);
    }

    #[test]
    fn caches_collateral_decimals_from_market_definition() {
        let (_, mut cfg) = sample_market_config();
        let def = monte_venues::aftermath_perps::definition::MarketDefinition {
            schema_version: monte_venues::aftermath_perps::definition::DEFINITION_SCHEMA_VERSION,
            instrument: "AFPERPS.BTCUSDCP".to_owned(),
            clearing_house_id: cfg.clearing_house_id.clone(),
            kind: monte_venues::evm::market_definition::MarketKind::Perp,
            market_symbol: "BTCUSD".to_owned(),
            base: "BTC".to_owned(),
            quote: "USDC".to_owned(),
            collateral_coin_type: "0x2::usdc::USDC".to_owned(),
            collateral_decimals: 9,
            price_decimals: 9,
            size_decimals: 9,
            lot_size: 1_000_000,
            tick_size: 1_000_000,
        };
        cfg.definition = Some(serde_json::to_string(&def).unwrap());
        let venue = AftermathPerpsVenue::new(vec![cfg]);
        assert_eq!(venue.collateral_decimals_for(0), 9);
    }
}
