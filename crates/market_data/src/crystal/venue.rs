//! Crystal as an [`OnchainVenue`] for the shared recorder engine.
//!
//! One book per market, keyed by order with raw on-chain sizes, feeds both the
//! archive (incremental events and exact snapshots) and the live feed. The book
//! is seeded and, once per window, checked by walking the contract's on-chain
//! FIFO order queues ([`super::seed`]); a mismatch is logged and the walk wins.
use super::decode::address_topic;
use super::event_book::{fill_topic, orders_topic};
use super::normalize::{CrystalBlockContext, CrystalBookState};
use super::order_events::decode_log;
use super::seed::{SeedOrder, seed_orders};
use super::store::{
    INCREMENTAL, SNAPSHOT, StoredSide, StoredSnapshot, StoredSnapshotOrder, read_snapshot_file,
    snapshot_partition_root, to_stored_event,
};
use super::{CrystalConfig, CrystalMarket};
use crate::avro_files::discover_avro_files_at_or_before;
use crate::evm_rpc::{EvmRpcClient, RpcLog, parse_hex_u64};
use crate::onchain::source::{STATE_LAG_DELAYS, retry_state_lag};
use crate::onchain::{
    BlockOutput, BlockRef, DatasetSpec, Datasets, MarketKey, OnchainVenue, Seed, SeedBlock,
};
use algo_mm_core::Side;
use algo_mm_engine::MarketDataUpdate;
use anyhow::{Context, Result};
use apache_avro::types::Value as AvroValue;
use serde_json::{Value as JsonValue, json};
use std::path::Path;

pub(crate) struct CrystalVenue {
    config: CrystalConfig,
    rpc: EvmRpcClient,
    markets: Vec<MarketKey>,
    /// Market address topic (lowercase) for each market index.
    topics: Vec<String>,
}

/// Every configured market's book, in config order.
pub(crate) struct CrystalState {
    books: Vec<CrystalBookState>,
}

impl CrystalVenue {
    pub(crate) fn new(config: CrystalConfig, rpc: EvmRpcClient) -> Self {
        let markets = config
            .markets
            .iter()
            .map(|market| MarketKey {
                dir: market.address.to_ascii_lowercase(),
                instrument: market.instrument(),
                symbol: market.symbol.clone(),
            })
            .collect();
        let topics = config
            .markets
            .iter()
            .map(|market| address_topic(&market.address).to_ascii_lowercase())
            .collect();
        Self {
            config,
            rpc,
            markets,
            topics,
        }
    }

    /// Walk one market's resting orders at block `hash`.
    async fn walk_one(&self, market: &CrystalMarket, hash: &str) -> Result<Vec<SeedOrder>> {
        let walk = || seed_orders(&self.rpc, &self.config, market, hash);
        retry_state_lag(walk, &STATE_LAG_DELAYS).await
    }

    /// Walk every market's resting orders at block `hash`.
    async fn walk_at(&self, hash: &str) -> Result<Vec<Vec<SeedOrder>>> {
        let mut books = Vec::with_capacity(self.config.markets.len());
        for market in &self.config.markets {
            books.push(self.walk_one(market, hash).await?);
        }
        Ok(books)
    }

    /// The block of the newest snapshot every archived market reached, which
    /// is how far recording got for all of them. Markets snapshot together,
    /// but a writer stopped partway through publishing a window leaves some a
    /// window ahead; resuming after the newest would never write that window
    /// for the markets behind. Snapshot rows carry the block's hash, so the
    /// walk can pin to it without another lookup.
    fn archived_frontier(&self, root: &Path) -> Result<Option<(u64, String)>> {
        let mut oldest: Option<(u64, String)> = None;
        for market in &self.markets {
            let partition = snapshot_partition_root(root, &market.dir);
            let files = discover_avro_files_at_or_before(&partition, i64::MAX)?;
            let Some(path) = files.first() else {
                continue;
            };
            let Some(snapshot) = read_snapshot_file(path)?.into_iter().next_back() else {
                continue;
            };
            let block = u64::try_from(snapshot.block_number)?;
            if oldest.as_ref().is_none_or(|(seen, _)| block < *seen) {
                oldest = Some((block, snapshot.block_hash));
            }
        }
        Ok(oldest)
    }
}

fn maker_of(log: &RpcLog) -> String {
    log.topics
        .get(2)
        .map(|topic| format!("0x{}", &topic[topic.len().saturating_sub(40)..]))
        .unwrap_or_default()
}

fn stored_side(side: Side) -> StoredSide {
    match side {
        Side::Buy => StoredSide::Buy,
        Side::Sell => StoredSide::Sell,
    }
}

fn sorted(orders: &[SeedOrder]) -> Vec<(bool, u128, u128, u128)> {
    let mut keys: Vec<_> = orders
        .iter()
        .map(|order| {
            (
                order.side == Side::Sell,
                order.price_raw,
                order.order_id,
                order.size_raw,
            )
        })
        .collect();
    keys.sort();
    keys
}

impl OnchainVenue for CrystalVenue {
    type State = CrystalState;

    fn exchange(&self) -> &'static str {
        "CRYSTAL"
    }

    fn market_type(&self) -> &'static str {
        "spot"
    }

    fn datasets(&self) -> Datasets {
        Datasets {
            root_dir: "crystal",
            incremental: DatasetSpec {
                name: "incremental",
                schema: &INCREMENTAL,
            },
            snapshot: DatasetSpec {
                name: "snapshot",
                schema: &SNAPSHOT,
            },
        }
    }

    fn markets(&self) -> &[MarketKey] {
        &self.markets
    }

    fn log_filters(&self) -> Vec<JsonValue> {
        vec![json!({
            "address": self.config.router_address,
            "topics": [[orders_topic(), fill_topic()], self.topics],
        })]
    }

    fn empty_state(&self) -> CrystalState {
        let books = self
            .config
            .markets
            .iter()
            .cloned()
            .map(CrystalBookState::new)
            .collect();
        CrystalState { books }
    }

    /// Crystal keeps its book on chain, so recovery is a walk rather than a
    /// read of the archive. Resuming live recording walks at the block of the
    /// newest snapshot every archived market reached (see
    /// [`Self::archived_frontier`]).
    async fn seed(&self, root: &Path, at: Option<&BlockRef>) -> Result<Option<Seed<CrystalState>>> {
        let (number, hash) = match at {
            Some(at) => (at.number, at.hash.clone()),
            None => match self.archived_frontier(root)? {
                Some(frontier) => frontier,
                None => return Ok(None),
            },
        };
        let walks = self.walk_at(&hash).await?;
        let books = self
            .config
            .markets
            .iter()
            .zip(walks)
            .map(|(market, orders)| CrystalBookState::from_orders(market.clone(), &orders))
            .collect();
        Ok(Some(Seed {
            at: SeedBlock::At(number),
            state: CrystalState { books },
        }))
    }

    fn apply_block(
        &mut self,
        state: &mut CrystalState,
        block: &BlockRef,
        logs: &[RpcLog],
    ) -> Result<BlockOutput> {
        let mut output = BlockOutput::default();
        for log in logs {
            let topic = log.topics.get(1).map(|topic| topic.to_ascii_lowercase());
            let Some(index) = self.topics.iter().position(|t| Some(t) == topic.as_ref()) else {
                continue;
            };
            let ctx = CrystalBlockContext {
                timestamp_ns: block.timestamp_ns as u64,
                block_number: block.number,
                transaction_index: Some(parse_hex_u64(&log.transaction_index)?),
                log_index: parse_hex_u64(&log.log_index)?,
                transaction_hash: Some(log.transaction_hash.clone()),
            };
            let maker = maker_of(log);
            let value = json!({"topics": log.topics, "data": log.data});
            for event in decode_log(&value)? {
                let row = apache_avro::to_value(to_stored_event(&event, &ctx, &maker))?;
                output.rows.push((index, row));
                for update in state.books[index].apply_decoded(event, &ctx, &maker) {
                    output.live.push((index, update));
                }
            }
        }
        Ok(output)
    }

    fn snapshot(
        &self,
        state: &CrystalState,
        market: usize,
        at: &BlockRef,
        timestamp_ns: i64,
    ) -> Result<Option<AvroValue>> {
        let orders = state.books[market]
            .orders()
            .into_iter()
            .map(|order| StoredSnapshotOrder {
                side: stored_side(order.side),
                price_raw: order.price_raw.to_string(),
                order_id: order.order_id.to_string(),
                size_raw: order.size_raw.to_string(),
            })
            .collect();
        let snapshot = StoredSnapshot {
            snapshot_timestamp_ns: timestamp_ns,
            block_number: i64::try_from(at.number)?,
            block_hash: at.hash.clone(),
            orders,
        };
        apache_avro::to_value(snapshot)
            .context("failed to encode Crystal snapshot")
            .map(Some)
    }

    fn live_snapshot(
        &self,
        state: &CrystalState,
        market: usize,
        timestamp_ns: i64,
    ) -> Option<MarketDataUpdate> {
        let snapshot = state.books[market].book_snapshot(timestamp_ns as u64);
        Some(MarketDataUpdate::crystal_order_book_snapshot(snapshot))
    }

    async fn verify(&self, state: &mut CrystalState, at: &BlockRef) -> Result<()> {
        let walks = self.walk_at(&at.hash).await?;
        for ((market, book), walk) in self.config.markets.iter().zip(&mut state.books).zip(walks) {
            if sorted(&book.orders()) != sorted(&walk) {
                eprintln!(
                    "Crystal {}: book differs from the chain after block {}; reseeding from the walk",
                    market.symbol, at.number
                );
                *book = CrystalBookState::from_orders(market.clone(), &walk);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "venue_tests.rs"]
mod tests;
