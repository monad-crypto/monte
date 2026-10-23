//! Removing stale orders from a book that tracks each resting order.
//!
//! The feed removes stale levels from its own book
//! (`Feed::remove_stale_orders`). Order-by-order recorders and the exchange
//! simulator each keep a book of their own, and remove the same orders by the
//! same rule through `OrderKeyedBook`, so no book keeps an order the feed
//! dropped.
use algo_mm_core::Side;

use crate::CrossingEvidence;

/// A book that tracks each resting order, as far as removing stale orders
/// needs it.
pub trait OrderKeyedBook {
    type OrderKey: Clone;

    /// Every resting order, with the side and price the venue's updates
    /// publish for it, so the comparison matches what the feed makes.
    fn resting_orders(&self) -> impl Iterator<Item = (&Self::OrderKey, Side, f64)>;

    /// The resting orders `evidence` crosses. This checks every order; a
    /// book kept in price order can look up `CrossingEvidence::crossed_prices`
    /// instead.
    fn orders_crossed_by(&self, evidence: CrossingEvidence) -> Vec<Self::OrderKey> {
        self.resting_orders()
            .filter(|(_, side, price)| evidence.crosses(*side, *price))
            .map(|(key, ..)| key.clone())
            .collect()
    }

    /// Drop a stale order without publishing anything.
    fn remove_stale_order(&mut self, key: &Self::OrderKey);
}

/// Remove the orders `evidence` crosses, returning how many.
pub fn remove_orders_crossed_by(
    book: &mut impl OrderKeyedBook,
    evidence: CrossingEvidence,
) -> usize {
    let stale = book.orders_crossed_by(evidence);
    for key in &stale {
        book.remove_stale_order(key);
    }
    stale.len()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    struct Book(BTreeMap<&'static str, (Side, f64)>);

    impl OrderKeyedBook for Book {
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
            ("bid at the price", (Side::Buy, 0.0213)),
            ("stale ask", (Side::Sell, 0.0211)),
            ("ask", (Side::Sell, 0.0214)),
        ]))
    }

    #[test]
    fn a_trade_removes_the_orders_crossing_it_on_both_sides() {
        let mut book = book();

        let removed =
            remove_orders_crossed_by(&mut book, CrossingEvidence::Trade { price: 0.0213 });

        assert_eq!(removed, 2);
        assert_eq!(
            book.0.keys().copied().collect::<Vec<_>>(),
            ["ask", "bid", "bid at the price"]
        );
    }

    #[test]
    fn a_resting_ask_removes_only_bids_above_it() {
        let mut book = book();
        let evidence = CrossingEvidence::RestingOrder {
            side: Side::Sell,
            price: 0.0213,
        };

        assert_eq!(remove_orders_crossed_by(&mut book, evidence), 1);
        assert!(!book.0.contains_key("stale bid"));
        assert!(book.0.contains_key("stale ask"));
    }
}
