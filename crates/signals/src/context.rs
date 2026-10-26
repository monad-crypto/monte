use crate::book_pricing::BookPricingCache;
use algo_mm_core::{Side, SignalId};
use algo_mm_feed::Feed;
use std::cell::RefCell;
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq)]
pub enum SignalValue {
    Number(f64),
    Integer(i128),
    Text(String),
}

impl SignalValue {
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Number(value) => Some(*value),
            Self::Integer(value) => Some(*value as f64),
            Self::Text(_) => None,
        }
    }
}

impl Default for SignalValue {
    fn default() -> Self {
        Self::Number(0.0)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SignalUpdate {
    /// Marks the signal's value path dirty for downstream consumers.
    ///
    /// Most signals set this when their stored value changes. Impulse signals
    /// may also set it when a same-valued event should still be observed.
    pub value_dirty: bool,
    /// Marks the signal's validity path dirty for downstream consumers.
    pub validity_changed: bool,
}

impl SignalUpdate {
    pub fn none() -> Self {
        Self::default()
    }

    pub fn has_changes(&self) -> bool {
        self.value_dirty || self.validity_changed
    }

    pub fn combine(&mut self, other: Self) {
        self.value_dirty |= other.value_dirty;
        self.validity_changed |= other.validity_changed;
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct SignalSnapshot {
    pub value: SignalValue,
    pub is_valid: bool,
}

/// A signal's read of another signal: the dependency's id and, once the graph
/// is built, its index in the `SignalContext`. Reading through the index costs
/// a `Vec` access instead of an id lookup, which matters because ids sharing
/// long prefixes (`Expression:...`) make each map comparison a long `memcmp`.
#[derive(Clone, Debug)]
pub struct Dependency {
    id: SignalId,
    index: usize,
}

impl Dependency {
    pub fn new(id: SignalId) -> Self {
        Self {
            id,
            index: usize::MAX,
        }
    }

    /// Panics if `ctx` has no signal with this id. The graph checks that every
    /// dependency exists before it resolves any.
    pub fn resolve(&mut self, ctx: &SignalContext) {
        self.index = ctx
            .signal_index(&self.id)
            .unwrap_or_else(|| panic!("dependency {:?} is not in the signal graph", self.id));
    }
}

#[derive(Debug)]
pub struct SignalContext {
    signal_indices: BTreeMap<SignalId, usize>,
    snapshots: Vec<SignalSnapshot>,
    book_pricing_cache: RefCell<BookPricingCache>,
}

impl Clone for SignalContext {
    fn clone(&self) -> Self {
        Self {
            signal_indices: self.signal_indices.clone(),
            snapshots: self.snapshots.clone(),
            book_pricing_cache: RefCell::new(BookPricingCache::default()),
        }
    }
}

impl SignalContext {
    pub(crate) fn new(
        signal_indices: BTreeMap<SignalId, usize>,
        snapshots: Vec<SignalSnapshot>,
    ) -> Self {
        Self {
            signal_indices,
            snapshots,
            book_pricing_cache: RefCell::new(BookPricingCache::default()),
        }
    }

    pub(crate) fn update_snapshot(&mut self, index: usize, snapshot: SignalSnapshot) {
        self.snapshots[index] = snapshot;
    }

    pub fn snapshot(&self, id: &SignalId) -> Option<&SignalSnapshot> {
        self.signal_indices
            .get(id)
            .and_then(|index| self.snapshots.get(*index))
    }

    pub fn signal_index(&self, id: &SignalId) -> Option<usize> {
        self.signal_indices.get(id).copied()
    }

    pub fn snapshot_by_index(&self, index: usize) -> Option<&SignalSnapshot> {
        self.snapshots.get(index)
    }

    /// Panics if `dependency` was never resolved.
    pub fn dependency_snapshot(&self, dependency: &Dependency) -> &SignalSnapshot {
        &self.snapshots[dependency.index]
    }

    pub fn dependency_is_valid(&self, dependency: &Dependency) -> bool {
        self.dependency_snapshot(dependency).is_valid
    }

    /// The dependency's numeric value if it is valid, else `None`.
    pub fn valid_number(&self, dependency: &Dependency) -> Option<f64> {
        let snapshot = self.dependency_snapshot(dependency);
        snapshot.is_valid.then(|| snapshot.value.as_f64()).flatten()
    }

    pub fn number(&self, id: &SignalId) -> Option<f64> {
        self.snapshot(id)
            .and_then(|snapshot| snapshot.value.as_f64())
    }

    pub fn is_valid(&self, id: &SignalId) -> bool {
        self.snapshot(id)
            .map(|snapshot| snapshot.is_valid)
            .unwrap_or(false)
    }

    pub(crate) fn clear_book_pricing_cache(&self) {
        self.book_pricing_cache.borrow_mut().clear();
    }

    pub fn price_for_size(
        &self,
        feed: &Feed,
        side: Side,
        target_qty: f64,
        invalid_if_out_of_size: bool,
        max_depth_bps: Option<f64>,
    ) -> Option<f64> {
        self.book_pricing_cache.borrow_mut().price_for_size(
            feed,
            side,
            target_qty,
            invalid_if_out_of_size,
            max_depth_bps,
        )
    }

    pub fn price_for_notional(
        &self,
        feed: &Feed,
        side: Side,
        target_notional: f64,
        invalid_if_out_of_size: bool,
        max_depth_bps: Option<f64>,
    ) -> Option<f64> {
        self.book_pricing_cache.borrow_mut().price_for_notional(
            feed,
            side,
            target_notional,
            invalid_if_out_of_size,
            max_depth_bps,
        )
    }

    pub fn resting_quantity(&self, feed: &Feed, side: Side, levels: usize) -> Option<f64> {
        self.book_pricing_cache
            .borrow_mut()
            .resting_quantity(feed, side, levels)
    }

    pub fn price_for_resting_quantity(
        &self,
        feed: &Feed,
        resting_side: Side,
        levels: usize,
        max_size: Option<f64>,
        max_depth_bps: f64,
    ) -> Option<f64> {
        self.book_pricing_cache
            .borrow_mut()
            .price_for_resting_quantity(feed, resting_side, levels, max_size, max_depth_bps)
    }
}
