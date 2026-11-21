//! One side of a book, with the aggregate view the strategy prices against
//! cached beside it.
//!
//! The cache is dropped whenever the levels change and rebuilt only when
//! something asks for it, so a side nobody prices against is never
//! aggregated, and one read repeatedly between changes is aggregated once.
//!
//! The levels live behind this module's wall so that `levels_mut` is the only
//! way to reach them mutably. That is what keeps a cache from outliving the
//! levels it was built from.

use crate::FeedBookLevel;
use algo_mm_core::BookLevel as AggregateBookLevel;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::sync::Arc;

#[derive(Clone, Debug, Default)]
pub(crate) struct SideLevels {
    levels: Arc<VecDeque<FeedBookLevel>>,
    aggregate: RefCell<Option<Arc<Vec<AggregateBookLevel>>>>,
}

/// Two sides are equal when their levels are, whatever either has cached.
impl PartialEq for SideLevels {
    fn eq(&self, other: &Self) -> bool {
        self.levels == other.levels
    }
}

impl SideLevels {
    pub(crate) fn new(levels: Vec<FeedBookLevel>) -> Self {
        Self {
            levels: Arc::new(VecDeque::from(levels)),
            aggregate: RefCell::new(None),
        }
    }

    pub(crate) fn levels(&self) -> &VecDeque<FeedBookLevel> {
        &self.levels
    }

    /// The levels, mutably. Drops the aggregate the caller is about to make
    /// stale.
    pub(crate) fn levels_mut(&mut self) -> &mut VecDeque<FeedBookLevel> {
        *self.aggregate.get_mut() = None;
        Arc::make_mut(&mut self.levels)
    }

    /// Whether two sides rest on the same allocation, not merely equal
    /// levels: what tells a shared clone from a copied one.
    #[cfg(test)]
    pub(crate) fn shares_levels_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.levels, &other.levels)
    }

    pub(crate) fn aggregate(&self) -> Arc<Vec<AggregateBookLevel>> {
        if let Some(cached) = self.aggregate.borrow().as_ref() {
            return Arc::clone(cached);
        }
        let built: Arc<Vec<AggregateBookLevel>> = Arc::new(
            self.levels
                .iter()
                .map(FeedBookLevel::aggregate_level)
                .collect(),
        );
        *self.aggregate.borrow_mut() = Some(Arc::clone(&built));
        built
    }
}
