//! Perpl as an [`OnchainVenue`] for the shared recorder engine.
//!
//! Two things make Perpl unlike the other venues. Its orders carry an expiry
//! block, so the engine must apply blocks it has no logs in
//! ([`OnchainVenue::next_scheduled_block`]); and a request log sets context
//! that later logs in the same transaction claim, which [`EventNormalizer`]
//! holds. The book itself lives in [`book`].
use super::*;
use crate::onchain::engine::{ALLOW_EMPTY_BOOK_START, empty_book_start_allowed};
use crate::onchain::window_writer::Persisted;
use crate::onchain::{
    BlockOutput, BlockRef, DatasetSpec, Datasets, HeldMarkets, MarketKey, OnchainVenue, Seed,
    SeedBlock,
};
use algo_mm_engine::MarketDataUpdate;
use anyhow::ensure;
use apache_avro::types::Value as AvroValue;
use serde_json::{Value as JsonValue, json};
use std::path::Path;

pub(super) struct PerplVenue {
    /// The exchange instance every market trades on; one log filter covers all.
    instance_address: Address20,
    markets: Vec<MarketKey>,
    /// Market settings in `markets` order, kept out of the book so editing the
    /// config takes effect without rewriting a checkpoint.
    configs: Vec<MarketConfig>,
    normalizer: EventNormalizer,
    /// Inclusive lower and exclusive upper bound on persisted timestamps.
    write_start_ns: Option<i64>,
    write_end_ns: Option<i64>,
    /// Set by a run that can walk the contract's book to seed itself; tests
    /// and `--explain-seed` leave it unset and stay on the archive.
    rpc: Option<EvmRpcClient>,
}

fn market_key(config: &MarketConfig) -> MarketKey {
    let symbol = config.symbol.to_ascii_uppercase();
    MarketKey {
        dir: config.id.to_string(),
        instrument: format!("PERPL.{symbol}"),
        symbol,
        definition: config.definition.clone(),
    }
}

impl PerplVenue {
    pub(super) fn new(
        instance_address: Address20,
        configs: Vec<MarketConfig>,
        write_start_ns: Option<i64>,
        write_end_ns: Option<i64>,
        diagnostic_interval: Duration,
    ) -> Self {
        Self {
            instance_address,
            markets: configs.iter().map(market_key).collect(),
            configs,
            normalizer: EventNormalizer::new(diagnostic_interval),
            write_start_ns,
            write_end_ns,
            rpc: None,
        }
    }

    /// Let a bounded backfill seed itself from the chain instead of the
    /// archive.
    pub(super) fn with_rpc(mut self, rpc: EvmRpcClient) -> Self {
        self.rpc = Some(rpc);
        self
    }

    /// The book read from the chain: every market at `block_number`, except
    /// the markets in `ahead`, each at its own block (see [`Seed::ahead`]).
    /// `None` when a walk could not reach its block, which leaves the caller
    /// on the archive.
    async fn walked_seed(
        &self,
        root: &Path,
        rpc: &EvmRpcClient,
        block_number: u64,
        ahead: &[(usize, u64)],
    ) -> Result<Option<Seed<PerplState>>> {
        let mut by_block: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
        for index in 0..self.configs.len() {
            let block = ahead
                .iter()
                .find(|(market, _)| *market == index)
                .map_or(block_number, |(_, block)| *block);
            by_block.entry(block).or_default().push(index);
        }
        let mut markets: Vec<Option<PerplMarketState>> =
            (0..self.configs.len()).map(|_| None).collect();
        for (block, indices) in by_block {
            let configs: Vec<MarketConfig> = indices
                .iter()
                .map(|index| self.configs[*index].clone())
                .collect();
            match seed::walk_state(rpc, &self.instance_address, block, &configs).await {
                Ok(walked) => {
                    for (index, market) in indices.into_iter().zip(walked.markets) {
                        markets[index] = Some(market);
                    }
                }
                // Loud: the fallback is a different book, read from the
                // archive, which a backfill needs to know made its run
                // sequential again and a resume needs to know carried its own
                // orders forward.
                Err(error) => {
                    eprintln!(
                        "PERPL: walking the book at block {block} failed, falling back \
                         to the archive: {error:#}"
                    );
                    return Ok(None);
                }
            }
        }
        let mut state = PerplState {
            markets: markets
                .into_iter()
                .map(|market| market.expect("every market is walked"))
                .collect(),
        };
        // The walk holds the orders that expired but have not been
        // collected yet; a change request can still name one the
        // contract dropped before it, which only this file knows.
        expired::load_into(root, &mut state)?;
        eprintln!(
            "PERPL: seeded {} markets by walking the book at block {block_number}{}",
            self.configs.len(),
            match ahead.len() {
                0 => String::new(),
                n => format!(" ({n} ahead of it at their own blocks)"),
            }
        );
        Ok(Some(Seed {
            at: SeedBlock::At(block_number),
            state,
            ahead: ahead.to_vec(),
        }))
    }

    fn persists(&self, timestamp_ns: i64) -> bool {
        should_write_timestamp(timestamp_ns, self.write_start_ns, self.write_end_ns)
    }

    fn index_of(&self, market_id: u64) -> Option<usize> {
        self.configs
            .iter()
            .position(|config| config.id == market_id)
    }

    /// Apply one decoded event: the sequence the standalone writer used, with
    /// the row built before the book moves. Separate from `apply_block` so a
    /// test can drive events without synthesising logs.
    ///
    /// A held market's event still passes through the normalizer, whose
    /// transaction context later logs in the same transaction claim, but
    /// leaves its book alone.
    pub(super) fn apply_decoded(
        &mut self,
        state: &mut PerplState,
        event: &DecodedEvent,
        output: &mut BlockOutput,
        held: &HeldMarkets,
    ) -> Result<()> {
        self.normalizer.enter_transaction(event.transaction_hash);
        let Some(normalized) = self.normalizer.normalize_event(state, event)? else {
            self.normalizer.update_order_context(event);
            return Ok(());
        };
        let Some(index) = self
            .index_of(normalized.market_id)
            .filter(|index| !held.contains(*index))
        else {
            self.normalizer.update_order_context(event);
            return Ok(());
        };
        let config = &self.configs[index];
        let market = &mut state.markets[index];
        let persist = self.persists(event.timestamp_ns);
        // The row is built from the event, not the book, so order does not
        // matter; the book and its live updates come from the shared reducer.
        if persist {
            output.rows.push((
                index,
                build_order_event_avro(event, config, &normalized.payload)?,
            ));
        }
        market.last_position = Some(PersistedPosition::from_event(event));
        if let Some(book_event) = BookEvent::from_payload(&normalized.payload) {
            let updates = market.apply(config, book_event, &EventAt::from_event(event))?;
            if persist {
                output
                    .live
                    .extend(updates.into_iter().map(|update| (index, update)));
            }
        }
        self.normalizer.update_order_context(event);
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn order_context(&self) -> Option<&PendingOrderContext> {
        self.normalizer.order_context()
    }

    #[cfg(test)]
    pub(super) fn unconfigured_market_diagnostics(&mut self) -> &mut SummarizedDiagnostics<u64> {
        self.normalizer.unconfigured_market_diagnostics()
    }

    /// Drop orders whose expiry block has passed, recording a row for each so
    /// replay sees the depth leave. Runs after a block's logs, matching the
    /// contract's end-of-block pass.
    fn expire_at_block(
        &mut self,
        state: &mut PerplState,
        block: &BlockRef,
        output: &mut BlockOutput,
        held: &HeldMarkets,
    ) -> Result<()> {
        let persist = self.persists(block.timestamp_ns);
        let event = synthetic_expiry_event(block.number, block.timestamp_ns);
        for (index, config) in self.configs.iter().enumerate() {
            if held.contains(index) {
                continue;
            }
            let market = &mut state.markets[index];
            let mut keys: Vec<_> = market
                .orders
                .values()
                .filter(|order| order.expires_before(block.number.saturating_add(1)))
                .map(ActiveOrder::key)
                .collect();
            if keys.is_empty() {
                continue;
            }
            keys.sort_by_key(|key| (key.account_id, key.order_id));
            if persist {
                for key in keys {
                    let payload = NormalizedPayload::OrderExpired {
                        account_id: key.account_id,
                        order_id: key.order_id,
                    };
                    output
                        .rows
                        .push((index, build_order_event_avro(&event, config, &payload)?));
                }
            }
            let updates = market.prune_expired_before(
                config,
                block.number.saturating_add(1),
                event.timestamp_ns,
                Some(&blockchain_attrs_from_event(&event)),
            )?;
            market.last_position = Some(PersistedPosition::from_event(&event));
            if persist {
                output
                    .live
                    .extend(updates.into_iter().map(|update| (index, update)));
            }
        }
        Ok(())
    }
}

impl OnchainVenue for PerplVenue {
    type State = PerplState;

    fn exchange(&self) -> &'static str {
        "PERPL"
    }

    fn market_type(&self) -> &'static str {
        "perp"
    }

    fn datasets(&self) -> Datasets {
        Datasets {
            root_dir: PERPL_DATA_DIR_NAME,
            incremental: DatasetSpec {
                name: "order_events",
                schema: order_event_schema(),
            },
            snapshot: DatasetSpec {
                name: "orderbook_snapshots",
                schema: snapshot_schema(),
            },
        }
    }

    fn markets(&self) -> &[MarketKey] {
        &self.markets
    }

    fn log_filters(&self) -> Vec<JsonValue> {
        vec![json!({
            "address": address_hex(&self.instance_address),
            "topics": [ORDER_EVENT_TOPIC0S],
        })]
    }

    fn empty_state(&self) -> PerplState {
        PerplState {
            markets: self
                .configs
                .iter()
                .map(|config| PerplMarketState {
                    market_id: config.id,
                    ..Default::default()
                })
                .collect(),
        }
    }

    /// A bounded backfill walks the contract's book at the block before its
    /// start, so the run needs nothing recorded before it and independent
    /// ranges can be recorded at the same time. The walk reads state at that
    /// block, which an archive RPC holds for all of Perpl's history and a
    /// pruning one does not, so a run whose RPC cannot reach back that far
    /// falls back to the archive: the newest snapshot at or before the
    /// target, with the engine re-recording the blocks after it.
    ///
    /// A resume walks too, each market at the block its newest snapshot
    /// names (see [`Seed::ahead`]). Only the
    /// resume point has to come from the archive, because only the archive
    /// knows which blocks are already recorded; walking at the head would
    /// skip everything between. The book at that point is better read from
    /// the chain: re-seeding from the snapshot's own orders is what carried a
    /// wrong book forward across restarts, as the makers a failed settlement
    /// removed did for months.
    async fn seed(&self, root: &Path, at: Option<&BlockRef>) -> Result<Option<Seed<PerplState>>> {
        let walk = match (self.rpc.as_ref(), seed::walk_enabled()?) {
            (Some(rpc), true) => Some(rpc),
            _ => None,
        };
        if let (Some(at), Some(rpc)) = (at, walk) {
            if let Some(seed) = self.walked_seed(root, rpc, at.number, &[]).await? {
                return Ok(Some(seed));
            }
        }
        let target_ns = at.map_or(i64::MAX, |at| at.timestamp_ns);
        let mut seed = recover(root, &self.configs, target_ns)?;
        if let Some(seed) = seed.as_mut() {
            // The book comes from the archive; the side and type of orders
            // that expired long ago cannot, so they have their own file.
            expired::load_into(root, &mut seed.state)?;
        }
        // A bounded backfill writes into a root of its own, so "the archive
        // has nothing" is the normal case, not evidence the book is empty.
        // Starting empty there would record every resting order as absent for
        // the whole range and look like ordinary output while doing it.
        if let (Some(at), None) = (at, seed.as_ref()) {
            ensure!(
                walk.is_none() || empty_book_start_allowed(),
                "PERPL: cannot seed a backfill at block {}: the chain walk failed and the \
                 archive under {} holds nothing to fall back to. Starting from an empty \
                 book would silently record every resting order as absent for the whole \
                 range. Fix the RPC, or set {ALLOW_EMPTY_BOOK_START}=true if the book \
                 really is empty there.",
                at.number,
                root.display()
            );
        }
        // A resume: the archive named the block, so read that block's book
        // from the chain rather than carrying the snapshot's own orders.
        // `SeedBlock::Unknown` names no block, and there is nothing to walk at.
        if let (
            None,
            Some(rpc),
            Some(Seed {
                at: SeedBlock::At(block),
                ahead,
                ..
            }),
        ) = (at, walk, seed.as_ref())
        {
            if let Some(walked) = self.walked_seed(root, rpc, *block, ahead).await? {
                return Ok(Some(walked));
            }
        }
        Ok(seed)
    }

    fn persisted(&self, root: &Path, state: &PerplState) -> Option<Persisted> {
        let path = expired::path(root);
        let stored = expired::stored(state);
        Some(Box::new(move || expired::write(&path, &stored)))
    }

    /// An order's expiry block needs a visit even with no logs there.
    fn next_scheduled_block(&self, state: &PerplState, after: u64) -> Option<u64> {
        state.next_expiry_after(after)
    }

    fn apply_block(
        &mut self,
        state: &mut PerplState,
        block: &BlockRef,
        logs: &[RpcLog],
        held: &HeldMarkets,
    ) -> Result<BlockOutput> {
        let mut output = BlockOutput::default();
        self.normalizer.start_block();
        for log in logs {
            let Some(event) = decoded_event(log, block.timestamp_ns)? else {
                continue;
            };
            self.apply_decoded(state, &event, &mut output, held)?;
        }
        // Orders stay executable through their expiry block, then leave.
        self.expire_at_block(state, block, &mut output, held)?;
        self.normalizer.flush_diagnostics_due();
        Ok(output)
    }

    fn snapshot(
        &self,
        state: &PerplState,
        market: usize,
        at: &BlockRef,
        timestamp_ns: i64,
    ) -> Result<Option<AvroValue>> {
        if !self.persists(timestamp_ns) {
            return Ok(None);
        }
        build_snapshot_avro(
            timestamp_ns,
            at.number,
            &state.markets[market],
            &self.configs[market],
        )
        .map(Some)
    }

    fn live_snapshot(
        &self,
        state: &PerplState,
        market: usize,
        timestamp_ns: i64,
    ) -> Option<MarketDataUpdate> {
        match state.markets[market].book_snapshot(&self.configs[market], timestamp_ns) {
            Ok(snapshot) => Some(MarketDataUpdate::perpl_order_book_snapshot(snapshot)),
            Err(error) => {
                eprintln!("failed to build a Perpl live snapshot: {error:#}");
                None
            }
        }
    }
}

/// End-of-block position for expiries, which have no log of their own. It sorts
/// after every real log in the block, and is persisted so a seed snapshot
/// excludes all already-applied expiry records even when later files share the
/// same timestamp.
pub(super) fn synthetic_expiry_event(block: u64, timestamp_ns: i64) -> DecodedEvent {
    DecodedEvent {
        block_number: block,
        transaction_index: i64::MAX as u64,
        log_index: i64::MAX as u64,
        timestamp_ns,
        transaction_hash: [0; 32],
        payload: RawPayload::OrderBatchCompleted(OrderBatchCompleted { gas_left: 0 }),
    }
}

#[cfg(test)]
#[path = "archive_tests.rs"]
mod archive_tests;
