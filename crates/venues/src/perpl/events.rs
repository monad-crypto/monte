//! The exchange's logs that order entry reads. None of Perpl's events index a
//! field, so everything, the account included, is read from the data words,
//! and a request's later logs (placed, changed, cancelled, taker fill) name
//! neither the account nor the perpetual: they belong to the request log
//! before them in the same transaction.

use super::abi::{read_u64, read_u128};
use super::{Result, error};
use crate::evm::abi::{abi_words, event_topic_hex};
use crate::evm::transport::ChainLog;
use std::sync::OnceLock;

const ORDER_REQUEST: &str = "OrderRequest(uint256,uint256,uint256,uint256,uint8,uint256,uint256,uint256,bool,bool,bool,uint256,uint256,uint256,uint256,uint256,uint256)";
const ORDER_REQUEST_V2: &str = "OrderRequestV2(uint256,uint256,uint256,uint256,uint8,uint256,uint256,uint256,bool,bool,bool,uint256,uint256,uint256,uint256,uint256,uint256,bytes)";
const ORDER_PLACED: &str = "OrderPlaced(uint256,uint256,uint256,int256,uint256)";
const ORDER_CHANGED: &str = "OrderChanged(uint256,uint256,uint256,uint256,uint256,uint256)";
const ORDER_CANCELLED: &str = "OrderCancelled(uint256,int256,uint256)";
const ORDER_BATCH_COMPLETED: &str = "OrderBatchCompleted(uint256)";
const MAKER_ORDER_FILLED: &str =
    "MakerOrderFilled(uint256,uint256,uint256,uint256,uint256,uint256,uint256,int256,uint256)";
const MAKER_ORDER_FILLED_V2: &str = "MakerOrderFilledV2(uint256,uint256,uint256,uint256,uint256,uint256,uint256,int256,uint256,uint256,uint256)";
const TAKER_ORDER_FILLED: &str =
    "TakerOrderFilled(uint256,uint256,uint256,uint256,uint256,int256,uint256)";
const TAKER_ORDER_FILLED_V2: &str =
    "TakerOrderFilledV2(uint256,uint256,uint256,uint256,uint256,int256,uint256,uint256,uint256)";

/// Events that take a resting order off the book without a request from its
/// owner. Each starts with the perpetual, account, and order ID.
const REMOVALS: [&str; 8] = [
    "ClearingExpiredOrder(uint256,uint256,uint256,uint256,uint256,int256,uint256)",
    "ClearingFrozenAccountOrder(uint256,uint256,uint256,uint256,uint256,int256,uint256)",
    "ClearingInvalidCloseOrder(uint256,uint256,uint256,uint256,uint256,int256,uint256)",
    "ClearingSelfMatchingOrder(uint256,uint256,uint256,uint256,uint256,int256,uint256)",
    // Logged before the fill it follows; the order leaves after that fill.
    "ClearingRemainingOrderLockBeyondBalance(uint256,uint256,uint256,uint256,uint256,uint256,uint256,uint256,int256,uint256)",
    "OrderCancelledByAdmin(uint256,uint256,uint256,uint256)",
    "OrderCancelledByLiquidator(uint256,uint256,uint256,uint256)",
    "MakerOrderSettlementFailed(uint256,uint256,uint256,uint8,uint256,uint256,uint256,uint256,uint256,uint256,int256,uint256)",
];

/// Why a request did nothing (or, for an IOC, why it stopped), logged in place
/// of its effect because order entry sends with `revertOnFail` false.
const REQUEST_ERRORS: [&str; 28] = [
    "AccountFrozen(uint8)",
    "AmountExceedsAvailableBalance(uint256,uint256,uint256)",
    "CancelExistingInvalidCloseOrders(uint256,uint8,uint8)",
    "CantChangeCloseOrder(uint256,uint256,uint256)",
    "ChangeExpiredOrderNeedsNewExpiry(uint256,uint256,uint256,uint256)",
    "CloseOrderExceedsPosition(uint256,uint256)",
    "CloseOrderPositionMismatch(uint8,uint8)",
    "ContractNotOperational(uint256,uint8)",
    "CrossesBook(uint256,bool)",
    "ExceedsLastExecutionBlock(uint256)",
    "ImmediateOrCancelExecuted(uint256,uint256)",
    "InsuficientFundsForRecycleFee(uint256,uint256,uint256,uint256,uint256)",
    "InvalidAccountFrozenOrder(uint8,bool)",
    "InvalidExpiryBlock(uint256,uint256)",
    "InvalidOrderId(uint256,uint256,uint256)",
    "LotOutOfRange(uint256,uint256)",
    "MaxMatchesReached()",
    "MaximumAccountOrders(uint256,uint256)",
    "OrderDoesNotExist(uint256,uint256)",
    "OrderExtensionRejected(uint256,uint256)",
    "OrderPostFailed(uint256)",
    "OrderSettlementImpliesInsolvent(uint256,uint256,uint8,uint256,uint256,uint256,uint256,uint256,uint256)",
    "OrderSizeExceedsAvailableSize(uint256,uint256,uint256)",
    "PostOrderUnderMinimum(uint256,uint256)",
    "PriceOutOfRange(uint256,uint256)",
    "UnableToCancelOrder(uint256,uint256)",
    "ValueExceedsMaximum(uint256,uint256)",
    "WrongAccountForOrder(uint256,uint256,uint256)",
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PerplEvent {
    /// Starts a request's logs: the ones after it, up to the next request or
    /// the batch's end, are its outcome.
    Request {
        perp_id: u64,
        account_id: u64,
        desc_id: u64,
        order_id: u64,
        order_type: u8,
        price: u128,
        lot: u128,
    },
    /// The request's order rests with `lot` left.
    Placed {
        order_id: u64,
        lot: u128,
    },
    Changed {
        order_id: u64,
        price: u128,
        lot: u128,
    },
    /// The request's order left the book.
    Cancelled,
    BatchCompleted,
    /// A resting order traded `lot` at `price`, paying `fee` in collateral.
    MakerFilled {
        perp_id: u64,
        account_id: u64,
        order_id: u64,
        price: u128,
        lot: u128,
        fee: u128,
    },
    /// The request took `lot` against the maker fills logged since the last
    /// taker fill, paying `fee`.
    TakerFilled {
        lot: u128,
        fee: u128,
    },
    /// A resting order left the book without its owner asking.
    Removed {
        perp_id: u64,
        account_id: u64,
        order_id: u64,
    },
    /// The request failed or stopped short, for the reason named.
    RequestError {
        name: &'static str,
    },
}

struct Topics {
    by_topic: Vec<(String, Kind)>,
}

#[derive(Clone, Copy)]
enum Kind {
    Request,
    RequestV2,
    Placed,
    Changed,
    Cancelled,
    BatchCompleted,
    MakerFilled,
    MakerFilledV2,
    TakerFilled,
    TakerFilledV2,
    Removed,
    RequestError(&'static str),
}

fn topics() -> &'static Topics {
    static TOPICS: OnceLock<Topics> = OnceLock::new();
    TOPICS.get_or_init(|| {
        let mut by_topic: Vec<(String, Kind)> = [
            (ORDER_REQUEST, Kind::Request),
            (ORDER_REQUEST_V2, Kind::RequestV2),
            (ORDER_PLACED, Kind::Placed),
            (ORDER_CHANGED, Kind::Changed),
            (ORDER_CANCELLED, Kind::Cancelled),
            (ORDER_BATCH_COMPLETED, Kind::BatchCompleted),
            (MAKER_ORDER_FILLED, Kind::MakerFilled),
            (MAKER_ORDER_FILLED_V2, Kind::MakerFilledV2),
            (TAKER_ORDER_FILLED, Kind::TakerFilled),
            (TAKER_ORDER_FILLED_V2, Kind::TakerFilledV2),
        ]
        .into_iter()
        .map(|(signature, kind)| (event_topic_hex(signature), kind))
        .collect();
        by_topic.extend(
            REMOVALS
                .iter()
                .map(|signature| (event_topic_hex(signature), Kind::Removed)),
        );
        by_topic.extend(REQUEST_ERRORS.iter().map(|signature| {
            let name = &signature[..signature.find('(').unwrap()];
            (event_topic_hex(signature), Kind::RequestError(name))
        }));
        Topics { by_topic }
    })
}

/// The topic-0 values of the logs another user's transaction can carry about
/// this account's orders: maker fills and removals. A filter needs nothing
/// more, since this account's own transactions come back whole.
pub(crate) fn others_topics() -> Vec<String> {
    let mut topics: Vec<String> = [MAKER_ORDER_FILLED, MAKER_ORDER_FILLED_V2]
        .iter()
        .map(|signature| event_topic_hex(signature))
        .collect();
    topics.extend(REMOVALS.iter().map(|signature| event_topic_hex(signature)));
    topics
}

/// Decode `log` if it is one of the exchange's order events; other logs,
/// including position and balance updates, are `None`.
pub(crate) fn decode(log: &ChainLog, exchange: &str) -> Result<Option<PerplEvent>> {
    if !log.address.eq_ignore_ascii_case(exchange) {
        return Ok(None);
    }
    let Some(topic0) = log.topics.first() else {
        return Ok(None);
    };
    let Some(kind) = topics()
        .by_topic
        .iter()
        .find(|(topic, _)| topic.eq_ignore_ascii_case(topic0))
        .map(|(_, kind)| *kind)
    else {
        return Ok(None);
    };
    if log.removed {
        return Err(error("removed Perpl log"));
    }
    let words = abi_words(&log.data)?;
    let word = |index: usize| -> Result<&[u8]> {
        words
            .get(index)
            .map(Vec::as_slice)
            .ok_or_else(|| error("Perpl event is too short"))
    };
    let u64_at = |index| read_u64(word(index)?);
    let u128_at = |index| read_u128(word(index)?);
    Ok(Some(match kind {
        Kind::Request | Kind::RequestV2 => PerplEvent::Request {
            perp_id: u64_at(0)?,
            account_id: u64_at(1)?,
            desc_id: u64_at(2)?,
            order_id: u64_at(3)?,
            order_type: u8::try_from(u64_at(4)?)
                .map_err(|_| error("Perpl order type out of range"))?,
            price: u128_at(5)?,
            lot: u128_at(6)?,
        },
        Kind::Placed => PerplEvent::Placed {
            order_id: u64_at(0)?,
            lot: u128_at(1)?,
        },
        Kind::Changed => PerplEvent::Changed {
            order_id: u64_at(0)?,
            price: u128_at(1)?,
            lot: u128_at(2)?,
        },
        Kind::Cancelled => PerplEvent::Cancelled,
        Kind::BatchCompleted => PerplEvent::BatchCompleted,
        Kind::MakerFilled | Kind::MakerFilledV2 => {
            // V2 appends the builder and the builder's fee, also paid by the
            // maker.
            let builder_fee = match kind {
                Kind::MakerFilledV2 => u128_at(10)?,
                _ => 0,
            };
            PerplEvent::MakerFilled {
                perp_id: u64_at(0)?,
                account_id: u64_at(1)?,
                order_id: u64_at(2)?,
                price: u128_at(3)?,
                lot: u128_at(4)?,
                fee: u128_at(5)?
                    .checked_add(builder_fee)
                    .ok_or_else(|| error("Perpl fee overflow"))?,
            }
        }
        Kind::TakerFilled | Kind::TakerFilledV2 => {
            let builder_fee = match kind {
                Kind::TakerFilledV2 => u128_at(8)?,
                _ => 0,
            };
            PerplEvent::TakerFilled {
                lot: u128_at(3)?,
                fee: u128_at(4)?
                    .checked_add(builder_fee)
                    .ok_or_else(|| error("Perpl fee overflow"))?,
            }
        }
        Kind::Removed => PerplEvent::Removed {
            perp_id: u64_at(0)?,
            account_id: u64_at(1)?,
            order_id: u64_at(2)?,
        },
        Kind::RequestError(name) => PerplEvent::RequestError { name },
    }))
}
