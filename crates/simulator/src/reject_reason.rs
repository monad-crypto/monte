use algo_mm_execution::REPLACED_ORDER_GONE_REASON;
use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RejectReason {
    DuplicateSimulatedOrder,
    PostOnlyWouldCrossSimulatedLiquidity,
    PostOnlyWouldCrossRestingLiquidity,
    UnknownSimulatedOrder,
    /// A replace whose parent had already left the book.
    ReplacedOrderGone,
}

impl RejectReason {
    pub fn id(self) -> &'static str {
        match self {
            Self::DuplicateSimulatedOrder => "duplicate_simulated_order",
            Self::PostOnlyWouldCrossSimulatedLiquidity => {
                "post_only_would_cross_simulated_liquidity"
            }
            Self::PostOnlyWouldCrossRestingLiquidity => "post_only_would_cross_resting_liquidity",
            Self::UnknownSimulatedOrder => "unknown_simulated_order",
            Self::ReplacedOrderGone => REPLACED_ORDER_GONE_REASON,
        }
    }
}

impl fmt::Display for RejectReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.id())
    }
}
