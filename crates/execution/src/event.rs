/// Reserved cancel rejection reason: an atomic cancel/replace rolled back.
/// The old order needs a standalone cancel, not cancel-failure escalation.
pub const CANCEL_BATCH_ROLLBACK_REASON: &str = "atomic cancel/replace batch reverted";

use algo_mm_core::{ClientOrderId, Side, Timestamp, VenueOrderId};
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
        client_order_id: ClientOrderId,
        venue_order_id: VenueOrderId,
        transaction_hash: Option<String>,
    },
    Rejected {
        timestamp: Timestamp,
        client_order_id: ClientOrderId,
        reason: String,
        transaction_hash: Option<String>,
    },
    CancelAccepted {
        timestamp: Timestamp,
        client_order_id: ClientOrderId,
        transaction_hash: Option<String>,
    },
    CancelRejected {
        timestamp: Timestamp,
        client_order_id: ClientOrderId,
        reason: String,
        transaction_hash: Option<String>,
    },
    ModifyAccepted {
        timestamp: Timestamp,
        client_order_id: ClientOrderId,
        price: f64,
        quantity: f64,
        transaction_hash: Option<String>,
    },
    ModifyRejected {
        timestamp: Timestamp,
        client_order_id: ClientOrderId,
        reason: String,
        transaction_hash: Option<String>,
    },
    Filled {
        timestamp: Timestamp,
        client_order_id: ClientOrderId,
        fill_id: String,
        liquidity: FillLiquidity,
        side: Side,
        price: f64,
        quantity: f64,
        fee_quote: f64,
    },
    Expired {
        timestamp: Timestamp,
        client_order_id: ClientOrderId,
        transaction_hash: Option<String>,
    },
}

impl OrderEvent {
    pub fn client_order_id(&self) -> &ClientOrderId {
        match self {
            Self::Accepted {
                client_order_id, ..
            }
            | Self::Rejected {
                client_order_id, ..
            }
            | Self::CancelAccepted {
                client_order_id, ..
            }
            | Self::CancelRejected {
                client_order_id, ..
            }
            | Self::ModifyAccepted {
                client_order_id, ..
            }
            | Self::ModifyRejected {
                client_order_id, ..
            }
            | Self::Filled {
                client_order_id, ..
            }
            | Self::Expired {
                client_order_id, ..
            } => client_order_id,
        }
    }

    pub fn timestamp(&self) -> Timestamp {
        match self {
            Self::Accepted { timestamp, .. }
            | Self::Rejected { timestamp, .. }
            | Self::CancelAccepted { timestamp, .. }
            | Self::CancelRejected { timestamp, .. }
            | Self::ModifyAccepted { timestamp, .. }
            | Self::ModifyRejected { timestamp, .. }
            | Self::Filled { timestamp, .. }
            | Self::Expired { timestamp, .. } => *timestamp,
        }
    }
}
