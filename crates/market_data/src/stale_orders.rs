//! Removing stale orders from an order-by-order recorder's own book.
//!
//! Every consumer's feed removes the orders a trade or a newly resting order
//! proves stale (`Feed::remove_stale_orders`). A recorder applies the same rule
//! to the book it snapshots and checkpoints, so a snapshot never brings back an
//! order its consumers removed. Nothing is published for a removal: consumers
//! work it out from the same updates.
use algo_mm_core::Side;
use algo_mm_engine::MarketDataUpdate;
use algo_mm_feed::CrossingEvidence;

/// A recorder's book, as far as removing stale orders needs it.
pub(crate) trait RecorderBook {
    type OrderKey: Clone;

    /// Every resting order, with the side and price the venue's updates
    /// publish for it, so the comparison matches what consumers make.
    fn resting_orders(&self) -> impl Iterator<Item = (&Self::OrderKey, Side, f64)>;

    /// Drop a stale order without publishing anything.
    fn remove_stale_order(&mut self, key: &Self::OrderKey);
}

/// Remove every order `updates` prove stale, logging each removal. Call it
/// once the event that produced `updates` has been applied, so the event's own
/// order is in the book and evidence from it cannot remove it.
pub(crate) fn remove_stale_orders(
    book: &mut impl RecorderBook,
    instrument: &str,
    updates: &[MarketDataUpdate],
) -> usize {
    let mut removed = 0;
    for evidence in updates
        .iter()
        .flat_map(MarketDataUpdate::crossing_evidence)
        .flatten()
    {
        let count = remove_orders_crossed_by(book, evidence);
        log_stale_order_removal(instrument, count, evidence);
        removed += count;
    }
    removed
}

/// Remove the orders `evidence` crosses, returning how many.
pub(crate) fn remove_orders_crossed_by(
    book: &mut impl RecorderBook,
    evidence: CrossingEvidence,
) -> usize {
    let stale: Vec<_> = book
        .resting_orders()
        .filter(|(_, side, price)| evidence.crosses(*side, *price))
        .map(|(key, ..)| key.clone())
        .collect();
    for key in &stale {
        book.remove_stale_order(key);
    }
    stale.len()
}

/// Report a removal on the recorder's log, where an operator can see a
/// missed update that a consumer's strategy log would also show.
pub(crate) fn log_stale_order_removal(instrument: &str, count: usize, evidence: CrossingEvidence) {
    if count > 0 {
        eprintln!(
            "{instrument}: removed {count} stale order{} crossed by {evidence}",
            if count == 1 { "" } else { "s" }
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use algo_mm_feed::{BookUpdate, OrderBookUpdate, TradeUpdate};
    use std::collections::BTreeMap;

    #[derive(Default)]
    struct Book(BTreeMap<&'static str, (Side, f64)>);

    impl RecorderBook for Book {
        type OrderKey = &'static str;

        fn resting_orders(&self) -> impl Iterator<Item = (&&'static str, Side, f64)> {
            self.0
                .iter()
                .map(|(key, (side, price))| (key, *side, *price))
        }

        fn remove_stale_order(&mut self, key: &&'static str) {
            self.0.remove(key);
        }
    }

    fn book() -> Book {
        Book(BTreeMap::from([
            ("stale bid", (Side::Buy, 0.0215)),
            ("bid", (Side::Buy, 0.0212)),
            ("stale ask", (Side::Sell, 0.0211)),
            ("ask", (Side::Sell, 0.0214)),
        ]))
    }

    /// A trade proves both sides; the orders at its own price stay.
    #[test]
    fn a_trade_removes_the_orders_crossing_it_on_both_sides() {
        let mut book = book();
        let trade = MarketDataUpdate::trade_update(
            "KURU2.MONUSDC",
            TradeUpdate::new(1, Side::Sell, 0.0213, 1.0),
        );

        assert_eq!(remove_stale_orders(&mut book, "KURU2.MONUSDC", &[trade]), 2);
        assert_eq!(book.0.keys().copied().collect::<Vec<_>>(), ["ask", "bid"]);
    }

    /// A newly resting order proves only the other side, and a cancel
    /// proves nothing.
    #[test]
    fn a_resting_order_removes_only_the_other_side_and_a_cancel_nothing() {
        let order = |qty: f64| {
            MarketDataUpdate::perpl_order_update(
                "PERPL.MONUSDP",
                algo_mm_engine::PerplSourceEventType::OrderPlaced,
                OrderBookUpdate::new(BookUpdate::new(1, Side::Sell, 0.0213, 0.0, qty), "a9", qty),
            )
        };
        let mut book = book();

        assert_eq!(
            remove_stale_orders(&mut book, "PERPL.MONUSDP", &[order(0.0)]),
            0
        );
        assert_eq!(
            remove_stale_orders(&mut book, "PERPL.MONUSDP", &[order(5.0)]),
            1
        );
        assert_eq!(
            book.0.keys().copied().collect::<Vec<_>>(),
            ["ask", "bid", "stale ask"]
        );
    }
}
