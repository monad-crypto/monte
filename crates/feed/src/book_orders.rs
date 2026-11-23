use super::BookOrder;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

/// A level's resting orders, shared between copies of a book.
///
/// The engine keeps a copy of a feed for every update in a packet, so the
/// next update to that side copies the side. Sharing each level's orders
/// makes that copy one pointer per level; a level's orders are copied only
/// when the copy changes them. It formats, serializes and compares like a
/// `Vec`.
///
/// A shared slice rather than a shared `Vec`, so a level is still one
/// allocation: replay holds millions of snapshot levels. Changing a slice's
/// length rebuilds it, which is cheap for the few orders a level holds.
#[derive(Clone, Default, PartialEq)]
pub struct BookOrders(Arc<[BookOrder]>);

impl BookOrders {
    /// Appends one order, rebuilding the shared slice. Building a level from
    /// scratch gathers its orders into a `Vec` and goes through
    /// `FeedBookLevel::new` instead, which rebuilds once rather than once per
    /// order.
    pub fn push(&mut self, order: BookOrder) {
        self.edit(|orders| orders.push(order));
    }

    /// Keeps the orders `keep` accepts. `keep` is called twice per order
    /// when it rejects one, so it must not have side effects.
    pub fn retain(&mut self, mut keep: impl FnMut(&BookOrder) -> bool) {
        if self.0.iter().all(&mut keep) {
            return;
        }
        self.edit(|orders| orders.retain(|order| keep(order)));
    }

    /// Moves every order in `other` onto the end of these.
    pub fn append(&mut self, other: &mut Self) {
        if other.is_empty() {
            return;
        }
        let moved = std::mem::take(other);
        self.edit(|orders| orders.extend_from_slice(&moved));
    }

    fn edit(&mut self, change: impl FnOnce(&mut Vec<BookOrder>)) {
        let mut orders = self.0.to_vec();
        change(&mut orders);
        self.0 = orders.into();
    }
}

impl Deref for BookOrders {
    type Target = [BookOrder];

    fn deref(&self) -> &[BookOrder] {
        &self.0
    }
}

impl DerefMut for BookOrders {
    fn deref_mut(&mut self) -> &mut [BookOrder] {
        Arc::make_mut(&mut self.0)
    }
}

impl From<Vec<BookOrder>> for BookOrders {
    fn from(orders: Vec<BookOrder>) -> Self {
        Self(orders.into())
    }
}

/// One allocation, where a `Vec` is built and then copied into the shared
/// slice: a snapshot of tens of thousands of levels builds one per level.
impl<const N: usize> From<[BookOrder; N]> for BookOrders {
    fn from(orders: [BookOrder; N]) -> Self {
        Self(Arc::from(orders))
    }
}

impl PartialEq<Vec<BookOrder>> for BookOrders {
    fn eq(&self, other: &Vec<BookOrder>) -> bool {
        *self.0 == **other
    }
}

impl<'a> IntoIterator for &'a BookOrders {
    type Item = &'a BookOrder;
    type IntoIter = std::slice::Iter<'a, BookOrder>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl<'a> IntoIterator for &'a mut BookOrders {
    type Item = &'a mut BookOrder;
    type IntoIter = std::slice::IterMut<'a, BookOrder>;

    fn into_iter(self) -> Self::IntoIter {
        Arc::make_mut(&mut self.0).iter_mut()
    }
}

impl fmt::Debug for BookOrders {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl Serialize for BookOrders {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for BookOrders {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Vec::deserialize(deserializer).map(Self::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn orders(ids: &[&str]) -> BookOrders {
        ids.iter()
            .map(|id| BookOrder::new(*id, 1.0))
            .collect::<Vec<_>>()
            .into()
    }

    fn ids(orders: &BookOrders) -> Vec<&str> {
        orders
            .iter()
            .map(|order| order.order_id.as_ref().unwrap().as_str())
            .collect()
    }

    #[test]
    fn a_copy_shares_its_orders_until_one_side_changes_them() {
        let mut changed = orders(&["a", "b"]);
        let copy = changed.clone();
        assert!(Arc::ptr_eq(&changed.0, &copy.0));

        changed[0].quantity = 2.0;

        assert!(!Arc::ptr_eq(&changed.0, &copy.0));
        assert_eq!(copy[0].quantity, 1.0);
        assert_eq!(changed[0].quantity, 2.0);
    }

    #[test]
    fn push_retain_and_append_leave_a_copy_unchanged() {
        let mut changed = orders(&["a", "b"]);
        let copy = changed.clone();

        changed.push(BookOrder::new("c", 1.0));
        changed.retain(|order| order.order_id.as_ref().unwrap().as_str() != "a");
        let mut later = orders(&["d"]);
        changed.append(&mut later);

        assert_eq!(ids(&changed), ["b", "c", "d"]);
        assert!(later.is_empty());
        assert_eq!(ids(&copy), ["a", "b"]);
    }

    #[test]
    fn retaining_every_order_keeps_the_shared_orders() {
        let mut kept = orders(&["a", "b"]);
        let copy = kept.clone();

        kept.retain(|_| true);

        assert!(Arc::ptr_eq(&kept.0, &copy.0));
    }

    #[test]
    fn formats_and_serializes_like_a_vec() {
        let vec = vec![BookOrder::new("a", 1.0)];
        let orders = BookOrders::from(vec.clone());

        assert_eq!(orders, vec);
        assert_eq!(format!("{orders:?}"), format!("{vec:?}"));
        assert_eq!(
            serde_json::to_string(&orders).unwrap(),
            serde_json::to_string(&vec).unwrap()
        );
        assert_eq!(
            serde_json::from_str::<BookOrders>(&serde_json::to_string(&vec).unwrap()).unwrap(),
            orders
        );
    }
}
