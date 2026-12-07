//! The book a diff-depth recorder holds, so it can archive and publish a full
//! image of it every minute: a replay or a live consumer starting mid-stream
//! seeds from the newest image rather than waiting for a REST snapshot that
//! only a gap or a restart fetches.

use crate::level_events::{Level, LevelChange};
use algo_mm_core::Side;
use std::collections::BTreeMap;

/// Aggregate levels by price. Prices are positive and finite, so ordering their
/// IEEE 754 bit patterns orders the prices.
#[derive(Default)]
pub(crate) struct LocalBook {
    bids: BTreeMap<u64, f64>,
    asks: BTreeMap<u64, f64>,
}

impl LocalBook {
    /// Replace the book with a snapshot's levels.
    pub(crate) fn reset(&mut self, bids: &[Level], asks: &[Level]) {
        self.clear();
        for level in bids {
            set_level(&mut self.bids, level.price, level.size);
        }
        for level in asks {
            set_level(&mut self.asks, level.price, level.size);
        }
    }

    pub(crate) fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
    }

    /// Apply a diff's absolute quantities; zero removes a level, and removing
    /// one the book does not hold is normal.
    pub(crate) fn apply(&mut self, changes: &[LevelChange]) {
        for change in changes {
            let side = match change.side {
                Side::Buy => &mut self.bids,
                Side::Sell => &mut self.asks,
            };
            set_level(side, change.price, change.size);
        }
    }

    /// Every level, best first on each side, as a venue snapshot lists them.
    pub(crate) fn image(&self) -> (Vec<Level>, Vec<Level>) {
        (
            self.bids.iter().rev().map(level).collect(),
            self.asks.iter().map(level).collect(),
        )
    }
}

fn set_level(side: &mut BTreeMap<u64, f64>, price: f64, size: f64) {
    if size > 0.0 {
        side.insert(price.to_bits(), size);
    } else {
        side.remove(&price.to_bits());
    }
}

fn level((price, size): (&u64, &f64)) -> Level {
    Level {
        price: f64::from_bits(*price),
        size: *size,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn level(price: f64, size: f64) -> Level {
        Level { price, size }
    }

    #[test]
    fn image_lists_each_side_best_first_after_changes() {
        let mut book = LocalBook::default();
        book.reset(
            &[level(99.0, 1.0), level(100.0, 2.0)],
            &[level(102.0, 1.0), level(101.0, 3.0)],
        );
        book.apply(&[
            LevelChange {
                side: Side::Buy,
                price: 100.5,
                size: 4.0,
            },
            LevelChange {
                side: Side::Buy,
                price: 99.0,
                size: 0.0,
            },
            // Not in the book: removing it is a no-op.
            LevelChange {
                side: Side::Sell,
                price: 150.0,
                size: 0.0,
            },
            LevelChange {
                side: Side::Sell,
                price: 101.0,
                size: 1.5,
            },
        ]);
        let (bids, asks) = book.image();
        assert_eq!(bids, vec![level(100.5, 4.0), level(100.0, 2.0)]);
        assert_eq!(asks, vec![level(101.0, 1.5), level(102.0, 1.0)]);
        book.clear();
        assert_eq!(book.image(), (vec![], vec![]));
    }
}
