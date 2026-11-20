//! Drake as an [`OnchainVenue`] for the shared recorder engine.
//!
//! Drake spreads one market's events across two contracts: order placement
//! and cancellation come from the shared trading contract, matching from the
//! market's own order book. An event that names no market is attributed by
//! finding the book its order rests on.
use super::book::DrakeBook;
use super::*;
use crate::onchain::{
    BlockOutput, BlockRef, DatasetSpec, Datasets, HeldMarkets, MarketKey, OnchainVenue, Seed,
    SeedBlock,
};
use crate::stale_orders::remove_stale_orders;
use algo_mm_engine::MarketDataUpdate;
use apache_avro::types::Value as AvroValue;
use serde_json::{Value as JsonValue, json};
use std::future::Future;
use std::path::Path;

/// Reading the top of a market's book from the chain. In production this is
/// the RPC client; the archive test serves recorded responses, so the seeding
/// path is covered without an endpoint.
pub(super) trait BookReader {
    fn top_n_orders(
        &self,
        order_book: Address20,
        side: KnownSide,
        depth: u64,
        block_number: u64,
    ) -> impl Future<Output = Result<Vec<HistoricalBookOrder>>>;
}

impl BookReader for RpcClient {
    async fn top_n_orders(
        &self,
        order_book: Address20,
        side: KnownSide,
        depth: u64,
        block_number: u64,
    ) -> Result<Vec<HistoricalBookOrder>> {
        RpcClient::top_n_orders(self, order_book, side, depth, block_number).await
    }
}

pub(super) struct DrakeVenue<R: BookReader> {
    rpc: R,
    trading_address: Address20,
    markets: Vec<MarketKey>,
    configs: Vec<MarketConfig>,
    /// Levels per side the chain walk reads; zero disables it.
    snapshot_depth: u64,
    /// Inclusive lower and exclusive upper bound on persisted timestamps.
    write_start_ns: Option<i64>,
    write_end_ns: Option<i64>,
    refresh: Option<ConfigRefreshReceiver>,
}

/// Markets re-resolved from the config file while the writer runs.
pub(super) struct DrakeConfigRefresh {
    pub(super) markets: Vec<MarketConfig>,
}

type ConfigRefreshReceiver = tokio::sync::mpsc::UnboundedReceiver<DrakeConfigRefresh>;

fn market_key(config: &MarketConfig) -> MarketKey {
    let symbol = config.symbol.to_ascii_uppercase();
    MarketKey {
        dir: config.id.to_string(),
        instrument: format!("DRAKE.{symbol}"),
        symbol,
        definition: config.definition.clone(),
    }
}

impl<R: BookReader> DrakeVenue<R> {
    pub(super) fn new(
        rpc: R,
        trading_address: Address20,
        configs: Vec<MarketConfig>,
        snapshot_depth: u64,
        write_start_ns: Option<i64>,
        write_end_ns: Option<i64>,
        refresh: Option<ConfigRefreshReceiver>,
    ) -> Self {
        Self {
            rpc,
            trading_address,
            markets: configs.iter().map(market_key).collect(),
            configs,
            snapshot_depth,
            write_start_ns,
            write_end_ns,
            refresh,
        }
    }

    fn persists(&self, timestamp_ns: i64) -> bool {
        should_write_timestamp(timestamp_ns, self.write_start_ns, self.write_end_ns)
    }

    fn index_of(&self, market_id: u64) -> Option<usize> {
        self.configs
            .iter()
            .position(|config| config.id == market_id)
    }

    /// The market an event belongs to: the one it names, else the one whose
    /// book already holds its order.
    fn market_for(&self, state: &DrakeState, event: &DecodedEvent) -> Option<u64> {
        event.payload.market_id().or_else(|| {
            let order_id = event.payload.order_id();
            state
                .markets
                .iter()
                .find(|market| market.orders.contains_key(&order_id))
                .map(|market| market.market_id)
        })
    }

    /// Read the top levels of every market's book from the chain at `block`.
    /// Depth-limited, unlike a full walk, so it is a fallback rather than the
    /// first choice for resuming.
    async fn walk(&self, at: &BlockRef) -> Result<DrakeState> {
        let block = at.number;
        let mut markets = Vec::with_capacity(self.configs.len());
        for config in &self.configs {
            let mut book = DrakeMarketState::new(config.id);
            let mut orders = Vec::new();
            for side in [KnownSide::Buy, KnownSide::Sell] {
                orders.extend(
                    self.rpc
                        .top_n_orders(config.order_book_address, side, self.snapshot_depth, block)
                        .await
                        .with_context(|| {
                            format!("failed to walk Drake {} at block {block}", config.symbol)
                        })?,
                );
            }
            let inserted = book.seed_orders(orders, block, at.timestamp_ns);
            eprintln!(
                "seeded Drake {} order book at block {block} with {inserted} orders from top {} levels",
                config.symbol, self.snapshot_depth
            );
            markets.push(book);
        }
        Ok(DrakeState { markets })
    }
}

impl<R: BookReader> OnchainVenue for DrakeVenue<R> {
    type State = DrakeState;

    fn exchange(&self) -> &'static str {
        "DRAKE"
    }

    fn market_type(&self) -> &'static str {
        "perp"
    }

    fn datasets(&self) -> Datasets {
        Datasets {
            root_dir: DRAKE_DATA_DIR_NAME,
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

    /// One filter for the shared trading contract, one per order book.
    fn log_filters(&self) -> Vec<JsonValue> {
        let mut filters = vec![json!({
            "address": address_hex(&self.trading_address),
            "topics": [DRAKE_TRADING_TOPIC0S],
        })];
        for config in &self.configs {
            filters.push(json!({
                "address": address_hex(&config.order_book_address),
                "topics": [DRAKE_ORDER_BOOK_TOPIC0S],
            }));
        }
        filters
    }

    fn empty_state(&self) -> DrakeState {
        DrakeState {
            markets: self
                .configs
                .iter()
                .map(|config| DrakeMarketState::new(config.id))
                .collect(),
        }
    }

    /// Prefer the archive, which holds the whole book, and fall back to the
    /// chain walk, which only reads the top levels.
    async fn seed(&self, root: &Path, at: Option<&BlockRef>) -> Result<Option<Seed<DrakeState>>> {
        let target_ns = at.map_or(i64::MAX, |at| at.timestamp_ns);
        if let Some(seed) = recover(root, &self.configs, target_ns)? {
            return Ok(Some(seed));
        }
        let Some(at) = at.filter(|_| self.snapshot_depth > 0) else {
            return Ok(None);
        };
        let state = self.walk(at).await?;
        Ok(Some(Seed::at(SeedBlock::At(at.number), state)))
    }

    /// Pick up markets added to or removed from the recorded instruments
    /// file. A market
    /// that joined starts from an empty book, as a fresh run does.
    async fn poll_markets(&mut self, state: &mut DrakeState, _at: &BlockRef) -> Result<bool> {
        let Some(refresh) = self.refresh.as_mut() else {
            return Ok(false);
        };
        let Ok(refresh) = refresh.try_recv() else {
            return Ok(false);
        };
        let ids: Vec<u64> = refresh.markets.iter().map(|market| market.id).collect();
        if ids == self.configs.iter().map(|c| c.id).collect::<Vec<_>>() {
            return Ok(false);
        }
        let mut markets = Vec::with_capacity(ids.len());
        for config in &refresh.markets {
            match state
                .markets
                .iter()
                .position(|market| market.market_id == config.id)
            {
                Some(index) => markets.push(state.markets.swap_remove(index)),
                None => {
                    eprintln!(
                        "Drake {}: now configured; starting from an empty book",
                        config.symbol
                    );
                    markets.push(DrakeMarketState::new(config.id));
                }
            }
        }
        for dropped in &state.markets {
            eprintln!("Drake market {}: no longer configured", dropped.market_id);
        }
        state.markets = markets;
        self.markets = refresh.markets.iter().map(market_key).collect();
        self.configs = refresh.markets;
        Ok(true)
    }

    fn apply_block(
        &mut self,
        state: &mut DrakeState,
        block: &BlockRef,
        logs: &[RpcLog],
        held: &HeldMarkets,
    ) -> Result<BlockOutput> {
        let mut output = BlockOutput::default();
        for log in logs {
            let Some(event) = decoded_event(log, self.trading_address, &self.configs, block)?
            else {
                continue;
            };
            let Some(market_id) = self.market_for(state, &event) else {
                continue;
            };
            let Some(index) = self
                .index_of(market_id)
                .filter(|index| !held.contains(*index))
            else {
                continue;
            };
            let config = &self.configs[index];
            let persist = self.persists(event.timestamp_ns);
            // Built before the book moves, matching the standalone writer.
            let row = match persist {
                true => Some(build_order_event_avro(
                    &event,
                    &state.markets[index],
                    config,
                )?),
                false => None,
            };
            // Built even when not persisting: the stale orders the updates
            // prove are removed either way, so a book rebuilt on restart
            // matches.
            let live = state.markets[index].live_event_updates(config, &event);
            let market = &mut state.markets[index];
            market.last_position = Some(PersistedPosition::from_event(&event));
            market.apply(config, &event);
            if let Ok(updates) = &live {
                remove_stale_orders(
                    &mut DrakeBook { market, config },
                    &self.markets[index].instrument,
                    updates,
                );
            }
            if let Some(row) = row {
                output.rows.push((index, row));
            }
            match live {
                Ok(updates) if persist => output
                    .live
                    .extend(updates.into_iter().map(|update| (index, update))),
                Err(error) if persist => eprintln!(
                    "failed to build a Drake live update for {}: {error:#}",
                    config.symbol
                ),
                _ => {}
            }
        }
        Ok(output)
    }

    fn snapshot(
        &self,
        state: &DrakeState,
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
        state: &DrakeState,
        market: usize,
        timestamp_ns: i64,
    ) -> Option<MarketDataUpdate> {
        match state.markets[market].book_snapshot(&self.configs[market], timestamp_ns) {
            Ok(snapshot) => Some(MarketDataUpdate::drake_order_book_snapshot(snapshot)),
            Err(error) => {
                eprintln!("failed to build a Drake live snapshot: {error:#}");
                None
            }
        }
    }
}

#[cfg(test)]
#[path = "archive_tests.rs"]
mod archive_tests;
