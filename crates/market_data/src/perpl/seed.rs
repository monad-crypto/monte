//! Seeding a Perpl book by walking the contract's own order book.
//!
//! The archive is the only other way to start a book, and it only reaches
//! back to a snapshot someone already recorded. That makes every backfill
//! sequential: a run can only begin where an earlier run left a snapshot, so
//! a range cannot be split across machines, and a regenerated archive has
//! nothing to start from at all. The contract does expose the book, so a
//! bounded run can seed itself at any block the RPC still holds state for.
//!
//! The walk is three calls. [`getNextPriceAboveWithOrders`] enumerates the
//! occupied price levels from the bottom up, without needing to know the tick
//! grid or where the touch is. [`getOrdersAtPriceLevel`] pages each level's
//! FIFO queue, returning whole orders rather than an aggregate size, which is
//! what an order-by-order book needs. [`getOrderIdIndex`] reports how many
//! orders the market holds, and the walk asserts it reproduces that count, so
//! a partial walk fails rather than seeding a book that is quietly short.
//!
//! Orders the contract has not yet collected still rest in the walk, so the
//! caller prunes by expiry exactly as the recorder does at the end of a block.
//!
//! Perpl Exchange ABI:
//! <https://github.com/PerplFoundation/dex-sdk/blob/main/crates/sdk/abi/dex/Exchange.json>
use super::*;
use crate::evm_abi::word_u128;
use crate::evm_rpc::to_hex_quantity;
use algo_mm_venues::evm::abi::function_selector_hex as selector;
use anyhow::ensure;
use serde_json::{Value as JsonValue, json};

/// Orders requested per [`getOrdersAtPriceLevel`] page. Levels hold a handful
/// of orders in practice, so this is a bound rather than a page size the walk
/// expects to hit.
const ORDERS_PER_PAGE: u64 = 200;
/// Words per `Order` in the ABI return: the struct's fields are padded to one
/// word each rather than packed.
const ORDER_WORDS: usize = 11;
/// Guards against a corrupt level chain turning the walk into a hang.
const MAX_LEVELS: usize = 100_000;
const MAX_PAGES_PER_LEVEL: usize = 1_000;

/// One order as the contract holds it. Only the fields the book needs are
/// read; the rest of the struct is collateral and fee accounting.
#[derive(Debug)]
struct WalkedOrder {
    account_id: u64,
    order_id: u64,
    order_type: OrderType,
    side: BookSide,
    price_raw: BigUint,
    lot_raw: BigUint,
    expiry_block: Option<u64>,
    /// The next order in the level's FIFO queue, `0` at the tail. The walk
    /// pages from it, because `pageStartOrderId` is inclusive.
    next_order_id: u64,
}

fn encoded_call(signature: &str, args: &[u128]) -> String {
    let mut data = selector(signature);
    for arg in args {
        data.push_str(&format!("{arg:064x}"));
    }
    data
}

/// Which block a walk reads, as `eth_call` is told to find it.
///
/// A hash pins the block itself, so a reorg fails the call rather than
/// quietly seeding from an orphan. Nodes index hashes for a shorter span than
/// they keep state, though, so deep history is reachable only by number. A
/// number names whatever block the node now has there, which is the same
/// block once it is finalized, and a backfill only reads finalized blocks.
#[derive(Clone, Debug)]
pub(super) enum BlockPin {
    Hash(String),
    Number(u64),
}

impl BlockPin {
    fn param(&self) -> JsonValue {
        match self {
            Self::Hash(hash) => json!({"blockHash": hash, "requireCanonical": true}),
            Self::Number(number) => json!(to_hex_quantity(*number)),
        }
    }

    fn label(&self) -> String {
        match self {
            Self::Hash(hash) => hash.clone(),
            Self::Number(number) => number.to_string(),
        }
    }
}

/// The strongest pin this node will answer at `block_number`.
///
/// Probed once per walk with the cheapest call the walk makes: paying one
/// call beats finding out level by level, and retrying each call would double
/// a deep walk's traffic.
async fn resolve_pin(
    rpc: &EvmRpcClient,
    instance_address: &Address20,
    block_hash: Option<&str>,
    block_number: u64,
    perp_id: u64,
) -> Result<BlockPin> {
    // Probed through `order_count`, not a bare call: a node with no state
    // there answers an empty return rather than an error, and an empty return
    // is not a book.
    if let Some(block_hash) = block_hash {
        let hash = BlockPin::Hash(block_hash.to_string());
        if order_count(rpc, instance_address, &hash, perp_id)
            .await
            .is_ok()
        {
            return Ok(hash);
        }
    }
    let number = BlockPin::Number(block_number);
    order_count(rpc, instance_address, &number, perp_id)
        .await
        .with_context(|| {
            format!(
                "Perpl has no readable book at block {block_number}, by its hash or its \
                 number. Either the block is outside the state this RPC keeps, or it is \
                 before the exchange was deployed, in which case the book is empty and \
                 there is nothing to seed from"
            )
        })?;
    if block_hash.is_some() {
        eprintln!(
            "PERPL: block {block_number} is past this RPC's block-hash index; reading its \
             state by number instead, which is the same block once finalized"
        );
    }
    Ok(number)
}

/// One `eth_call` at `pin`, so a walk that straddles a block cannot mix two
/// states.
async fn call(
    rpc: &EvmRpcClient,
    instance_address: &Address20,
    pin: &BlockPin,
    signature: &str,
    args: &[u128],
) -> Result<Vec<u8>> {
    rpc.eth_call(
        &address_hex(instance_address),
        &encoded_call(signature, args),
        pin.param(),
    )
    .await
    .with_context(|| format!("Perpl {signature} at block {}", pin.label()))
}

/// How many orders the market holds, from the order-id index. The walk has to
/// reproduce this.
async fn order_count(
    rpc: &EvmRpcClient,
    instance_address: &Address20,
    pin: &BlockPin,
    perp_id: u64,
) -> Result<u64> {
    let data = call(
        rpc,
        instance_address,
        pin,
        "getOrderIdIndex(uint256)",
        &[perp_id.into()],
    )
    .await?;
    // `(uint256 root, uint256[] leaves, uint256 numOrders)`: the leaves are a
    // free-slot bitmap the walk does not need.
    let count = word_u128(&data, 2).context("Perpl getOrderIdIndex numOrders")?;
    u64::try_from(count).context("Perpl order count exceeds u64")
}

/// The lowest occupied price above `price`, or `None` at the top of the book.
/// Levels holding only expired orders are occupied too, which is why the
/// caller still has to prune.
async fn next_price_above(
    rpc: &EvmRpcClient,
    instance_address: &Address20,
    pin: &BlockPin,
    perp_id: u64,
    price: u128,
) -> Result<Option<u128>> {
    let data = call(
        rpc,
        instance_address,
        pin,
        "getNextPriceAboveWithOrders(uint256,uint256)",
        &[perp_id.into(), price],
    )
    .await?;
    let next = word_u128(&data, 0).context("Perpl getNextPriceAboveWithOrders price")?;
    Ok((next != 0).then_some(next))
}

fn walked_order(words: &[u8], base: usize, price_raw: &BigUint) -> Result<Option<WalkedOrder>> {
    let field = |offset: usize| word_u128(words, base + offset);
    let order_type = OrderType::parse(u64::try_from(field(1)?).unwrap_or(u64::MAX));
    // A type with no side is a request kind that never rests, so seeing one
    // in a level means the decode has slipped rather than that the book holds
    // something exotic.
    let Some(side) = order_type.side() else {
        bail!(
            "Perpl resting order has order type {order_type:?}, which names no side, \
             at price {price_raw}"
        );
    };
    let lot_raw = BigUint::from(field(3)?);
    if lot_raw.is_zero() {
        return Ok(None);
    }
    // The order carries the level's price too. Disagreeing means the walk has
    // lost its place in the return data, which would otherwise seed a book of
    // plausible-looking orders at the wrong prices.
    let order_price = BigUint::from(field(2)?);
    ensure!(
        &order_price == price_raw,
        "Perpl order at level {price_raw} reports price {order_price}"
    );
    let expiry_block = u64::try_from(field(5)?).context("Perpl expiry block exceeds u64")?;
    Ok(Some(WalkedOrder {
        account_id: u64::try_from(field(0)?).context("Perpl account id exceeds u64")?,
        order_id: u64::try_from(field(7)?).context("Perpl order id exceeds u64")?,
        order_type,
        side,
        price_raw: price_raw.clone(),
        lot_raw,
        // The contract writes no expiry as zero, which is not a block anyone
        // can expire before.
        expiry_block: (expiry_block != 0).then_some(expiry_block),
        next_order_id: u64::try_from(field(9)?).context("Perpl next order id exceeds u64")?,
    }))
}

/// Every order resting at one price, in the level's FIFO order.
async fn level_orders(
    rpc: &EvmRpcClient,
    instance_address: &Address20,
    pin: &BlockPin,
    perp_id: u64,
    price: u128,
) -> Result<Vec<WalkedOrder>> {
    let price_raw = BigUint::from(price);
    let mut orders = Vec::new();
    // Zero asks for the level's head; afterwards the walk names an order, and
    // the contract includes it, so paging starts from the tail's successor.
    let mut page_start = 0_u128;
    for _ in 0..MAX_PAGES_PER_LEVEL {
        let data = call(
            rpc,
            instance_address,
            pin,
            "getOrdersAtPriceLevel(uint256,uint256,uint256,uint256)",
            &[perp_id.into(), price, page_start, ORDERS_PER_PAGE.into()],
        )
        .await?;
        // `(Order[] ordersAtPriceLevel, uint256 numOrders)`. The array is
        // padded to `ordersPerPage`; `numOrders` is how many of it this page
        // filled, so the tail of the array is zeroed slots, not orders.
        let offset = usize::try_from(word_u128(&data, 0).context("Perpl level array offset")?)
            .context("Perpl level array offset exceeds usize")?
            / 32;
        let returned = usize::try_from(word_u128(&data, 1).context("Perpl level numOrders")?)
            .context("Perpl level order count exceeds usize")?;
        let capacity = usize::try_from(word_u128(&data, offset).context("Perpl level array len")?)
            .context("Perpl level array length exceeds usize")?;
        ensure!(
            returned <= capacity,
            "Perpl level {price} reported {returned} orders in an array of {capacity}"
        );
        let mut tail_next = 0;
        for index in 0..returned {
            let base = offset + 1 + index * ORDER_WORDS;
            if let Some(order) = walked_order(&data, base, &price_raw)? {
                tail_next = order.next_order_id;
                orders.push(order);
            }
        }
        // A short page is the end of the level; so is a full one whose tail
        // has no successor.
        if returned < usize::try_from(ORDERS_PER_PAGE).unwrap_or(usize::MAX) || tail_next == 0 {
            return Ok(orders);
        }
        page_start = tail_next.into();
    }
    bail!("Perpl level {price} did not end within {MAX_PAGES_PER_LEVEL} pages")
}

/// One market's book at `pin`, with queue sequences in walk order.
///
/// The chain records a FIFO order within a level but no arrival order across
/// them, and a level is all the feed orders by, so sequences are handed out
/// as the walk meets each order.
pub(super) async fn walk_market(
    rpc: &EvmRpcClient,
    instance_address: &Address20,
    pin: &BlockPin,
    config: &MarketConfig,
) -> Result<PerplMarketState> {
    let mut market = PerplMarketState {
        market_id: config.id,
        ..Default::default()
    };
    let mut price = next_price_above(rpc, instance_address, pin, config.id, 0).await?;
    let mut levels = 0;
    while let Some(occupied) = price {
        ensure!(
            levels < MAX_LEVELS,
            "Perpl market {} exceeded {MAX_LEVELS} price levels",
            config.id
        );
        for order in level_orders(rpc, instance_address, pin, config.id, occupied).await? {
            let queue_sequence = market.next_queue_sequence;
            market.next_queue_sequence = market.next_queue_sequence.saturating_add(1);
            market.orders.insert(
                OrderKey::new(order.account_id, order.order_id),
                ActiveOrder {
                    order_id: order.order_id,
                    account_id: order.account_id,
                    order_type: order.order_type,
                    side: order.side,
                    price: scaled_biguint_to_f64(&order.price_raw, config.price_decimals)?,
                    lot: scaled_biguint_to_f64(&order.lot_raw, config.size_decimals)?,
                    price_raw: order.price_raw,
                    lot_raw: order.lot_raw,
                    expiry_block: order.expiry_block,
                    queue_sequence,
                    // The walk reads state, not logs, so the position within
                    // the block it is valid at is not knowable per order.
                    last_block_number: 0,
                    last_log_index: 0,
                },
            );
        }
        price = next_price_above(rpc, instance_address, pin, config.id, occupied).await?;
        levels += 1;
    }
    let expected = order_count(rpc, instance_address, pin, config.id).await?;
    let walked = u64::try_from(market.orders.len()).unwrap_or(u64::MAX);
    ensure!(
        walked == expected,
        "Perpl market {} walk found {walked} resting orders, but the order-id index \
         holds {expected}; seeding from it would under-report the book",
        config.id
    );
    Ok(market)
}

/// Every configured market's book as of the end of block `block_number`.
///
/// Orders the contract has not collected yet are dropped the way the end of a
/// block drops them, so the seeded book is the one the recorder would have
/// held had it recorded up to here. Each market's position is the end of the
/// block, so replay from a snapshot of this book skips the logs already in it.
/// `block_hash` pins the block itself where the caller knows it. A resume has
/// only the block number its newest snapshot names, which is enough: the
/// recorder follows finalized blocks, where a number names one block.
pub(super) async fn walk_state(
    rpc: &EvmRpcClient,
    instance_address: &Address20,
    block_hash: Option<&str>,
    block_number: u64,
    configs: &[MarketConfig],
) -> Result<PerplState> {
    let first = configs.first().context("Perpl has no configured markets")?;
    let pin = resolve_pin(rpc, instance_address, block_hash, block_number, first.id).await?;
    let mut markets = Vec::with_capacity(configs.len());
    for config in configs {
        let mut market = walk_market(rpc, instance_address, &pin, config).await?;
        // The engine prunes at the end of every block with `number + 1`,
        // because an order stays executable through its expiry block.
        market.prune_expired_before(config, block_number.saturating_add(1), 0, None)?;
        market.last_position = Some(PersistedPosition {
            block_number,
            // Past every log in the block, which is where the walked state
            // stands. A later log index would not fit the archive's `long`.
            log_index: SEED_LOG_INDEX,
            transaction_hash_hex: String::new(),
        });
        markets.push(market);
    }
    Ok(PerplState { markets })
}

/// Stands for "after every log in the seed block". The snapshot schema writes
/// a log index as an Avro `long`, so this is the largest one that reads back.
pub(super) const SEED_LOG_INDEX: u64 = i64::MAX as u64;

const WALK_ENV: &str = "PERPL_SEED_FROM_CHAIN";

/// Whether a bounded run may seed itself from the chain. Set
/// `PERPL_SEED_FROM_CHAIN=false` to hold a run to the archive, for a repair
/// that means to start from a checkpoint someone has already vetted.
pub(super) fn walk_enabled() -> Result<bool> {
    match env::var(WALK_ENV) {
        Err(_) => Ok(true),
        Ok(value) => match value.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" => Ok(true),
            "0" | "false" | "no" => Ok(false),
            other => bail!("{WALK_ENV} must be true or false, got {other:?}"),
        },
    }
}

#[cfg(test)]
#[path = "seed_tests.rs"]
mod tests;
