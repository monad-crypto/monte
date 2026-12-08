//! The signals a propagation still has to run, by index in topological order.

/// A set of signal indices that yields its smallest first, as the
/// `BTreeSet<usize>` it replaces did. A graph holds one per kind of pending
/// change and reuses it for every event, so propagating an update allocates
/// nothing once the set has grown to the graph's size: most replayed updates
/// run a propagation, and two new sets each was a large share of replay's
/// allocations.
#[derive(Clone, Debug, Default)]
pub(crate) struct PendingSignals {
    words: Vec<u64>,
    len: usize,
}

impl PendingSignals {
    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub(crate) fn insert(&mut self, index: usize) {
        let (word, bit) = (index / 64, 1u64 << (index % 64));
        if word >= self.words.len() {
            self.words.resize(word + 1, 0);
        }
        if self.words[word] & bit == 0 {
            self.words[word] |= bit;
            self.len += 1;
        }
    }

    /// Whether `index` was in the set.
    pub(crate) fn remove(&mut self, index: usize) -> bool {
        let (word, bit) = (index / 64, 1u64 << (index % 64));
        match self.words.get_mut(word) {
            Some(bits) if *bits & bit != 0 => {
                *bits &= !bit;
                self.len -= 1;
                true
            }
            _ => false,
        }
    }

    /// Move every index in `other` into this set, leaving `other` empty.
    pub(crate) fn append(&mut self, other: &mut Self) {
        if other.words.len() > self.words.len() {
            self.words.resize(other.words.len(), 0);
        }
        for (bits, other_bits) in self.words.iter_mut().zip(&mut other.words) {
            *bits |= std::mem::take(other_bits);
        }
        self.len = self
            .words
            .iter()
            .map(|bits| bits.count_ones() as usize)
            .sum();
        other.len = 0;
    }

    pub(crate) fn first(&self) -> Option<usize> {
        if self.len == 0 {
            return None;
        }
        self.words
            .iter()
            .enumerate()
            .find(|(_, bits)| **bits != 0)
            .map(|(word, bits)| word * 64 + bits.trailing_zeros() as usize)
    }
}

#[cfg(test)]
mod tests {
    use super::PendingSignals;
    use std::collections::BTreeSet;

    #[test]
    fn yields_indices_in_order_like_a_btree_set() {
        let mut pending = PendingSignals::default();
        let mut expected = BTreeSet::new();
        for index in [130, 3, 64, 3, 0, 63, 200, 65] {
            pending.insert(index);
            expected.insert(index);
        }
        assert!(!pending.remove(5));
        assert!(!pending.remove(10_000));
        let mut popped = Vec::new();
        while let Some(index) = pending.first() {
            assert!(pending.remove(index));
            popped.push(index);
            if index == 63 {
                // An index inserted mid-propagation below the cursor is still
                // yielded next.
                pending.insert(1);
                expected.insert(1);
            }
        }
        assert!(pending.is_empty());
        let mut expected_order: Vec<_> = expected.into_iter().filter(|i| *i != 1).collect();
        let at = expected_order.iter().position(|i| *i == 63).unwrap() + 1;
        expected_order.insert(at, 1);
        assert_eq!(popped, expected_order);
    }

    #[test]
    fn append_moves_every_index_and_empties_the_other() {
        let mut values = PendingSignals::default();
        let mut validities = PendingSignals::default();
        values.insert(2);
        values.insert(70);
        validities.insert(2);
        validities.insert(5);
        validities.insert(300);
        values.append(&mut validities);
        assert!(validities.is_empty());
        assert_eq!(validities.first(), None);
        let mut popped = Vec::new();
        while let Some(index) = values.first() {
            values.remove(index);
            popped.push(index);
        }
        assert_eq!(popped, vec![2, 5, 70, 300]);
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::PendingSignals;

    #[kani::proof]
    #[kani::unwind(5)]
    fn insert_remove_first_preserves_min_and_emptiness() {
        let a: usize = kani::any();
        let b: usize = kani::any();
        kani::assume(a < 128 && b < 128);

        let mut pending = PendingSignals::default();
        assert!(pending.is_empty());
        assert_eq!(pending.first(), None);

        pending.insert(a);
        pending.insert(b);
        let lo = a.min(b);
        let hi = a.max(b);
        assert!(!pending.is_empty());
        assert_eq!(pending.first(), Some(lo));

        assert!(pending.remove(lo));
        if lo == hi {
            assert!(pending.is_empty());
            assert_eq!(pending.first(), None);
        } else {
            assert_eq!(pending.first(), Some(hi));
            assert!(pending.remove(hi));
            assert!(pending.is_empty());
            assert_eq!(pending.first(), None);
        }
    }
}
