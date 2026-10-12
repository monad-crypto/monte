//! Crystal as an [`OnchainVenue`] for the shared capture engine.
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
    INCREMENTAL, SNAPSHOT, StoredSide, StoredSnapshot, StoredSnapshotOrder, to_stored_event,
};
use super::{CrystalConfig, CrystalMarket};
use crate::evm_rpc::{EvmRpcClient, RpcLog, parse_hex_u64};
use crate::onchain::source::{STATE_LAG_DELAYS, retry_state_lag};
use crate::onchain::{BlockOutput, BlockRef, DatasetSpec, Datasets, MarketKey, OnchainVenue};
use algo_mm_core::Side;
use algo_mm_engine::MarketDataUpdate;
use anyhow::{Context, Result};
use apache_avro::types::Value as AvroValue;
use serde::{Deserialize, Serialize};
use serde_json::{Value as JsonValue, json};

pub(crate) struct CrystalVenue {
    config: CrystalConfig,
    rpc: EvmRpcClient,
    markets: Vec<MarketKey>,
    /// Market address topic (lowercase) for each market index.
    topics: Vec<String>,
}

/// Every configured market's book, in config order.
#[derive(Serialize, Deserialize)]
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

    /// Walk one market's resting orders after block `at`.
    async fn walk_one(&self, market: &CrystalMarket, at: &BlockRef) -> Result<Vec<SeedOrder>> {
        let walk = || seed_orders(&self.rpc, &self.config, market, &at.hash);
        retry_state_lag(walk, &STATE_LAG_DELAYS).await
    }

    /// Walk every market's resting orders after block `at`.
    async fn walk(&self, at: &BlockRef) -> Result<Vec<Vec<SeedOrder>>> {
        let mut books = Vec::with_capacity(self.config.markets.len());
        for market in &self.config.markets {
            books.push(self.walk_one(market, at).await?);
        }
        Ok(books)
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

    async fn seed(&self, at: &BlockRef) -> Result<Option<CrystalState>> {
        let walks = self.walk(at).await?;
        let books = self
            .config
            .markets
            .iter()
            .zip(walks)
            .map(|(market, orders)| CrystalBookState::from_orders(market.clone(), &orders))
            .collect();
        Ok(Some(CrystalState { books }))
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

    /// Rebuild `books` in config order, matching each market to its
    /// checkpointed book by address. A market the checkpoint has no book for
    /// is walked; the rest cost nothing, so an unchanged market list makes no
    /// RPC calls here.
    async fn reconcile(&self, state: &mut CrystalState, at: &BlockRef) -> Result<()> {
        let mut books = Vec::with_capacity(self.config.markets.len());
        for market in &self.config.markets {
            let found = state
                .books
                .iter()
                .position(|book| book.market().address.eq_ignore_ascii_case(&market.address));
            match found {
                Some(index) => {
                    let mut book = state.books.swap_remove(index);
                    // The config may have been edited while the writer was
                    // down; the book's own copy is what prices its orders.
                    book.set_market(market.clone());
                    books.push(book);
                }
                None => {
                    eprintln!(
                        "Crystal {}: no book in the checkpoint; seeding from a walk at block {}",
                        market.symbol, at.number
                    );
                    let orders = self.walk_one(market, at).await?;
                    books.push(CrystalBookState::from_orders(market.clone(), &orders));
                }
            }
        }
        for stale in &state.books {
            eprintln!(
                "Crystal {}: no longer configured; dropping its checkpointed book",
                stale.market().symbol
            );
        }
        state.books = books;
        Ok(())
    }

    async fn verify(&self, state: &mut CrystalState, at: &BlockRef) -> Result<()> {
        let walks = self.walk(at).await?;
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
