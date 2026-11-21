/// Reserved cancel rejection reason: an atomic cancel/replace rolled back.
/// The old order needs a standalone cancel, not cancel-failure escalation.
pub const CANCEL_BATCH_ROLLBACK_REASON: &str = "atomic cancel/replace batch reverted";

/// Reserved cancel rejection reason: the order had already left the book by a
/// fill, usually one market data has not delivered yet. Our order was picked
/// off, not stuck, so it does not count toward cancel-failure escalation, and
/// it waits for that fill in `OrderStatus::PendingFill` rather than resting
/// again. Venues use it only when the order is known to have filled; a cancel
/// refused for any other reason, such as a rate limit, leaves it resting.
pub const ORDER_ALREADY_FILLED_REASON: &str = "order already filled";

/// Reserved rejection reason for the new order of a replace whose parent had
/// already left the book, so the venue had nothing to replace. It is not a
/// problem with the order itself and does not count as a submit reject.
pub const REPLACED_ORDER_GONE_REASON: &str = "replaced order already left the book";

use algo_mm_core::{InternalOrderId, Side, Timestamp, VenueOrderId};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FillLiquidity {
    Passive,
    Aggressive,
    Unknown,
}

#[derive(Clone, Debug, PartialEq)]
pub enum OrderEvent {
    Accepted {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        venue_order_id: VenueOrderId,
        transaction_hash: Option<String>,
    },
    Rejected {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        reason: String,
        transaction_hash: Option<String>,
    },
    CancelAccepted {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        transaction_hash: Option<String>,
    },
    CancelRejected {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        reason: String,
        transaction_hash: Option<String>,
    },
    Filled {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        fill_id: String,
        liquidity: FillLiquidity,
        side: Side,
        price: f64,
        quantity: f64,
        fee_quote: f64,
        /// The transaction the trade happened in, on an on-chain venue.
        transaction_hash: Option<String>,
        /// The venue reports the order left the book with this fill, so no
        /// more fills will come. The order is filled even if the quantities
        /// leave a remainder: a venue can drop an untradeable dust remainder
        /// rather than fill it.
        left_book: bool,
    },
    Expired {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        transaction_hash: Option<String>,
    },
}

impl OrderEvent {
    pub fn internal_order_id(&self) -> &InternalOrderId {
        match self {
            Self::Accepted {
                internal_order_id, ..
            }
            | Self::Rejected {
                internal_order_id, ..
            }
            | Self::CancelAccepted {
                internal_order_id, ..
            }
            | Self::CancelRejected {
                internal_order_id, ..
            }
            | Self::Filled {
                internal_order_id, ..
            }
            | Self::Expired {
                internal_order_id, ..
            } => internal_order_id,
        }
    }

    pub fn timestamp(&self) -> Timestamp {
        match self {
            Self::Accepted { timestamp, .. }
            | Self::Rejected { timestamp, .. }
            | Self::CancelAccepted { timestamp, .. }
            | Self::CancelRejected { timestamp, .. }
            | Self::Filled { timestamp, .. }
            | Self::Expired { timestamp, .. } => *timestamp,
        }
    }
}
