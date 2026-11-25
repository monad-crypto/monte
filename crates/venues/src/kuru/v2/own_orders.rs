//! Which internal order each of our resting KURU2 orders is, by on-chain
//! order id, so a receipt that removes one without cancelling it can name the
//! order that ended.
//!
//! A transaction of ours can remove a resting order of ours that none of its
//! legs cancels: an IOC that crosses our own resting order removes that
//! order, with no trade. The receipt marks only a Delete record, and market
//! data reports it later, if at all before the strategy acts on the order. Without an event
//! the order manager keeps the order resting, a later cancel of it comes back
//! "already filled", and the fill it then waits for never comes.

use std::collections::{BTreeMap, VecDeque};

use algo_mm_core::InternalOrderId;

/// Orders resting at once are bounded by the account's slots; this leaves
/// room for removals market data has not yet reported.
const MAX_OWNERS: usize = 256;
/// Removals read before the receipt that rested their order. Receipts of one
/// block arrive close together, so only the most recent few can still match.
const MAX_REMOVED_EARLY: usize = 64;

#[derive(Debug, Default)]
pub(super) struct OwnOrders {
    owners: BTreeMap<u64, InternalOrderId>,
    removed_early: VecDeque<u64>,
}

impl OwnOrders {
    /// A receipt rested `order_id` for `internal_order_id`. Returns true when
    /// an earlier receipt already removed it: the order ended as it rested,
    /// so it is not tracked.
    pub(super) fn rested(&mut self, order_id: u64, internal_order_id: InternalOrderId) -> bool {
        if let Some(index) = self.removed_early.iter().position(|id| *id == order_id) {
            self.removed_early.remove(index);
            return true;
        }
        self.owners.insert(order_id, internal_order_id);
        // Evict the oldest, whose removal was missed, rather than grow.
        while self.owners.len() > MAX_OWNERS {
            self.owners.pop_first();
        }
        false
    }

    /// `order_id` left the book in a way its order hears about elsewhere: a
    /// cancel of ours, or a fill.
    pub(super) fn gone(&mut self, order_id: u64) {
        self.owners.remove(&order_id);
    }

    /// A receipt removed `order_id` without cancelling it. Returns the order
    /// it was, or remembers the removal for the receipt that rests it.
    pub(super) fn removed_unannounced(&mut self, order_id: u64) -> Option<InternalOrderId> {
        let owner = self.owners.remove(&order_id);
        if owner.is_none() {
            self.removed_early.push_back(order_id);
            if self.removed_early.len() > MAX_REMOVED_EARLY {
                self.removed_early.pop_front();
            }
        }
        owner
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_removal_names_the_order_resting_there_once() {
        let mut orders = OwnOrders::default();
        assert!(!orders.rested(7, InternalOrderId::from("a")));
        assert_eq!(
            orders.removed_unannounced(7),
            Some(InternalOrderId::from("a"))
        );
        // Removed and forgotten: a second removal is remembered as early.
        assert_eq!(orders.removed_unannounced(7), None);
    }

    #[test]
    fn a_removal_read_before_its_order_rested_ends_the_order_as_it_rests() {
        let mut orders = OwnOrders::default();
        assert_eq!(orders.removed_unannounced(8), None);
        assert!(orders.rested(8, InternalOrderId::from("b")));
        // Not tracked: nothing is left to remove.
        assert_eq!(orders.removed_unannounced(8), None);
    }

    #[test]
    fn an_order_cancelled_or_filled_is_not_reported_removed() {
        let mut orders = OwnOrders::default();
        orders.rested(9, InternalOrderId::from("c"));
        orders.gone(9);
        assert_eq!(orders.removed_unannounced(9), None);
    }
}
