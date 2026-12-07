//! Local order book kept by the Gate recorder for minute book images and OBU
//! sequence tracking, built on the shared [`crate::local_book::LocalBook`].

use crate::level_events::{Level, LevelChange};
use crate::local_book::LocalBook as SharedLocalBook;

/// Outcome of applying a Gate OBU incremental update against `last_update_id`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SequenceCheck {
    /// Update connects contiguously to the previous `u` (`first_u <= last_u + 1 <= last_u_new`).
    Apply,
    /// Stale or duplicate update (`last_u_new <= last_u`); ignore without resyncing.
    Stale,
    /// Sequence gap (`first_u > last_u + 1`); caller must mark unsynced and resubscribe.
    Gap { expected_next: i64, got_first: i64 },
}

#[derive(Default)]
pub(crate) struct LocalBook {
    inner: SharedLocalBook,
    last_update_id: Option<i64>,
}

impl LocalBook {
    pub(crate) fn is_synced(&self) -> bool {
        self.last_update_id.is_some()
    }

    pub(crate) fn last_update_id(&self) -> Option<i64> {
        self.last_update_id
    }

    /// Clear state after a sequence gap so subsequent incrementals are ignored
    /// until a fresh `full: true` snapshot arrives.
    pub(crate) fn invalidate(&mut self) {
        self.inner.clear();
        self.last_update_id = None;
    }

    /// Replace the book with a full OBU snapshot.
    pub(crate) fn reset(&mut self, bids: &[Level], asks: &[Level], update_id: i64) {
        self.inner.reset(bids, asks);
        self.last_update_id = Some(update_id);
    }

    /// Check whether an incremental update `(first_u, last_u)` connects to the
    /// current book state.
    pub(crate) fn check_sequence(&self, first_u: i64, last_u: i64) -> Option<SequenceCheck> {
        let prev = self.last_update_id?;
        if last_u <= prev {
            return Some(SequenceCheck::Stale);
        }
        let expected_next = prev.saturating_add(1);
        if first_u > expected_next {
            return Some(SequenceCheck::Gap {
                expected_next,
                got_first: first_u,
            });
        }
        Some(SequenceCheck::Apply)
    }

    /// Apply incremental level changes and advance `last_update_id`.
    pub(crate) fn apply(&mut self, changes: &[LevelChange], update_id: i64) {
        self.inner.apply(changes);
        self.last_update_id = Some(update_id);
    }

    /// Snapshot the book in canonical order: bids best-first (descending),
    /// asks best-first (ascending).
    pub(crate) fn image(&self) -> (Vec<Level>, Vec<Level>) {
        self.inner.image()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use algo_mm_core::Side;

    #[test]
    fn reset_apply_and_sequence_checks() {
        let mut book = LocalBook::default();
        assert!(!book.is_synced());
        assert_eq!(book.check_sequence(10, 12), None);

        book.reset(
            &[
                Level { price: 100.0, size: 2.0 },
                Level { price: 99.5, size: 5.0 },
            ],
            &[
                Level { price: 100.5, size: 3.0 },
                Level { price: 101.0, size: 4.0 },
            ],
            100,
        );
        assert!(book.is_synced());
        assert_eq!(book.check_sequence(99, 100), Some(SequenceCheck::Stale));
        assert_eq!(book.check_sequence(101, 105), Some(SequenceCheck::Apply));
        assert_eq!(
            book.check_sequence(102, 105),
            Some(SequenceCheck::Gap {
                expected_next: 101,
                got_first: 102
            })
        );

        book.apply(
            &[
                LevelChange { side: Side::Buy, price: 100.0, size: 0.0 },
                LevelChange { side: Side::Buy, price: 99.8, size: 1.5 },
                LevelChange { side: Side::Sell, price: 100.5, size: 2.5 },
            ],
            105,
        );
        assert_eq!(book.last_update_id(), Some(105));
        let (bids, asks) = book.image();
        assert_eq!(
            bids,
            vec![
                Level { price: 99.8, size: 1.5 },
                Level { price: 99.5, size: 5.0 },
            ]
        );
        assert_eq!(
            asks,
            vec![
                Level { price: 100.5, size: 2.5 },
                Level { price: 101.0, size: 4.0 },
            ]
        );

        book.invalidate();
        assert!(!book.is_synced());
        assert_eq!(book.image(), (vec![], vec![]));
    }
}
