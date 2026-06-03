use algo_mm_core::{
    BookEvent, BookLevel as AggregateBookLevel, InstrumentId, OrderId, Side, SignalId, Timestamp,
};
use std::cmp::Ordering;

#[derive(Clone, Debug, PartialEq)]
pub struct BookOrder {
    pub order_id: Option<OrderId>,
    pub quantity: f64,
}

impl BookOrder {
    pub fn new(order_id: impl Into<OrderId>, quantity: f64) -> Self {
        Self {
            order_id: Some(order_id.into()),
            quantity,
        }
    }

    pub fn aggregate(quantity: f64) -> Self {
        Self {
            order_id: None,
            quantity,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct FeedBookLevel {
    pub price: f64,
    pub orders: Vec<BookOrder>,
}

impl FeedBookLevel {
    pub fn new(price: f64, orders: impl Into<Vec<BookOrder>>) -> Self {
        Self {
            price,
            orders: orders.into(),
        }
    }

    pub fn aggregate(price: f64, quantity: f64) -> Self {
        Self::new(price, vec![BookOrder::aggregate(quantity)])
    }

    pub fn quantity(&self) -> f64 {
        self.orders.iter().map(|order| order.quantity).sum()
    }

    fn aggregate_level(&self) -> AggregateBookLevel {
        AggregateBookLevel::new(self.price, self.quantity())
    }
}

impl From<AggregateBookLevel> for FeedBookLevel {
    fn from(level: AggregateBookLevel) -> Self {
        Self::aggregate(level.price, level.quantity)
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct BuyBook {
    levels: Vec<FeedBookLevel>,
}

impl BuyBook {
    pub fn new(levels: impl Into<Vec<FeedBookLevel>>) -> Self {
        let mut book = Self {
            levels: levels.into(),
        };
        book.sort();
        book
    }

    pub fn levels(&self) -> &[FeedBookLevel] {
        &self.levels
    }

    pub fn best(&self) -> Option<&FeedBookLevel> {
        self.levels.first()
    }

    pub fn quantity_at(&self, price: f64) -> f64 {
        quantity_at(&self.levels, price)
    }

    pub fn set_level_quantity(&mut self, price: f64, quantity: f64) -> (f64, f64) {
        let before = self.quantity_at(price);
        set_level_quantity(&mut self.levels, price, quantity);
        self.sort();
        (before, quantity.max(0.0))
    }

    pub fn set_order_quantity(
        &mut self,
        price: f64,
        order_id: &OrderId,
        quantity: f64,
    ) -> (f64, f64) {
        let before = self.quantity_at(price);
        set_order_quantity(&mut self.levels, price, order_id, quantity);
        self.sort();
        (before, self.quantity_at(price))
    }

    pub fn aggregate_levels(&self) -> Vec<AggregateBookLevel> {
        self.levels
            .iter()
            .map(FeedBookLevel::aggregate_level)
            .collect()
    }

    fn sort(&mut self) {
        self.levels.sort_by(|left, right| {
            right
                .price
                .partial_cmp(&left.price)
                .unwrap_or(Ordering::Equal)
        });
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct SellBook {
    levels: Vec<FeedBookLevel>,
}

impl SellBook {
    pub fn new(levels: impl Into<Vec<FeedBookLevel>>) -> Self {
        let mut book = Self {
            levels: levels.into(),
        };
        book.sort();
        book
    }

    pub fn levels(&self) -> &[FeedBookLevel] {
        &self.levels
    }

    pub fn best(&self) -> Option<&FeedBookLevel> {
        self.levels.first()
    }

    pub fn quantity_at(&self, price: f64) -> f64 {
        quantity_at(&self.levels, price)
    }

    pub fn set_level_quantity(&mut self, price: f64, quantity: f64) -> (f64, f64) {
        let before = self.quantity_at(price);
        set_level_quantity(&mut self.levels, price, quantity);
        self.sort();
        (before, quantity.max(0.0))
    }

    pub fn set_order_quantity(
        &mut self,
        price: f64,
        order_id: &OrderId,
        quantity: f64,
    ) -> (f64, f64) {
        let before = self.quantity_at(price);
        set_order_quantity(&mut self.levels, price, order_id, quantity);
        self.sort();
        (before, self.quantity_at(price))
    }

    pub fn aggregate_levels(&self) -> Vec<AggregateBookLevel> {
        self.levels
            .iter()
            .map(FeedBookLevel::aggregate_level)
            .collect()
    }

    fn sort(&mut self) {
        self.levels.sort_by(|left, right| {
            left.price
                .partial_cmp(&right.price)
                .unwrap_or(Ordering::Equal)
        });
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct FeedSubscriptions {
    book_update_subscribers: Vec<SignalId>,
    trade_update_subscribers: Vec<SignalId>,
}

impl FeedSubscriptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn subscribe_book_updates(&mut self, signal_id: impl Into<SignalId>) {
        let signal_id = signal_id.into();
        if !self.book_update_subscribers.contains(&signal_id) {
            self.book_update_subscribers.push(signal_id);
        }
    }

    pub fn subscribe_trade_updates(&mut self, signal_id: impl Into<SignalId>) {
        let signal_id = signal_id.into();
        if !self.trade_update_subscribers.contains(&signal_id) {
            self.trade_update_subscribers.push(signal_id);
        }
    }

    pub fn book_update_subscribers(&self) -> &[SignalId] {
        &self.book_update_subscribers
    }

    pub fn trade_update_subscribers(&self) -> &[SignalId] {
        &self.trade_update_subscribers
    }
}

impl Default for FeedSubscriptions {
    fn default() -> Self {
        Self {
            book_update_subscribers: Vec::new(),
            trade_update_subscribers: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Feed {
    instrument: InstrumentId,
    buy_book: BuyBook,
    sell_book: SellBook,
    blockchain_attrs: Option<BlockchainAttrs>,
    subscriptions: FeedSubscriptions,
}

impl Feed {
    pub fn new(instrument: impl Into<InstrumentId>) -> Self {
        Self {
            instrument: instrument.into(),
            buy_book: BuyBook::default(),
            sell_book: SellBook::default(),
            blockchain_attrs: None,
            subscriptions: FeedSubscriptions::default(),
        }
    }

    pub fn from_levels(
        instrument: impl Into<InstrumentId>,
        buy_levels: impl Into<Vec<FeedBookLevel>>,
        sell_levels: impl Into<Vec<FeedBookLevel>>,
    ) -> Self {
        Self {
            instrument: instrument.into(),
            buy_book: BuyBook::new(buy_levels),
            sell_book: SellBook::new(sell_levels),
            blockchain_attrs: None,
            subscriptions: FeedSubscriptions::default(),
        }
    }

    pub fn with_subscriptions(mut self, subscriptions: FeedSubscriptions) -> Self {
        self.subscriptions = subscriptions;
        self
    }

    pub fn instrument(&self) -> &InstrumentId {
        &self.instrument
    }

    pub fn buy_book(&self) -> &BuyBook {
        &self.buy_book
    }

    pub fn sell_book(&self) -> &SellBook {
        &self.sell_book
    }

    pub fn blockchain_attrs(&self) -> Option<BlockchainAttrs> {
        self.blockchain_attrs
    }

    pub fn subscriptions(&self) -> &FeedSubscriptions {
        &self.subscriptions
    }

    pub fn subscriptions_mut(&mut self) -> &mut FeedSubscriptions {
        &mut self.subscriptions
    }

    pub fn block_number(&self) -> Option<u64> {
        self.blockchain_attrs.map(|attrs| attrs.block_number)
    }

    pub fn transaction_index(&self) -> Option<u64> {
        self.blockchain_attrs
            .and_then(|attrs| attrs.transaction_index)
    }

    pub fn log_index(&self) -> Option<u64> {
        self.blockchain_attrs.map(|attrs| attrs.log_index)
    }

    pub fn best_bid(&self) -> Option<AggregateBookLevel> {
        self.buy_book.best().map(FeedBookLevel::aggregate_level)
    }

    pub fn best_ask(&self) -> Option<AggregateBookLevel> {
        self.sell_book.best().map(FeedBookLevel::aggregate_level)
    }

    pub fn update_level_quantity(
        &mut self,
        timestamp: Timestamp,
        side: Side,
        price: f64,
        qty_after: f64,
    ) -> BookUpdate {
        let (qty_before, qty_after) = match side {
            Side::Buy => self.buy_book.set_level_quantity(price, qty_after),
            Side::Sell => self.sell_book.set_level_quantity(price, qty_after),
        };
        BookUpdate {
            timestamp,
            side,
            price,
            qty_before,
            qty_after,
            level: None,
            order_id: None,
            order_qty_after: None,
            previous_order_side: None,
            previous_order_price: None,
            blockchain_attrs: None,
        }
    }

    pub fn update_order_quantity(
        &mut self,
        timestamp: Timestamp,
        side: Side,
        price: f64,
        order_id: impl Into<OrderId>,
        order_qty_after: f64,
    ) -> BookUpdate {
        let order_id = order_id.into();
        let (qty_before, qty_after) = match side {
            Side::Buy => self
                .buy_book
                .set_order_quantity(price, &order_id, order_qty_after),
            Side::Sell => self
                .sell_book
                .set_order_quantity(price, &order_id, order_qty_after),
        };
        BookUpdate::new(timestamp, side, price, qty_before, qty_after)
            .with_order_quantity(order_id, order_qty_after)
    }

    pub fn apply_book_update(&mut self, update: &BookUpdate) {
        if let Some(order_id) = update.order_id.as_ref() {
            if let (Some(previous_side), Some(previous_price)) =
                (update.previous_order_side, update.previous_order_price)
            {
                if previous_side != update.side || previous_price != update.price {
                    match previous_side {
                        Side::Buy => {
                            self.buy_book
                                .set_order_quantity(previous_price, order_id, 0.0);
                        }
                        Side::Sell => {
                            self.sell_book
                                .set_order_quantity(previous_price, order_id, 0.0);
                        }
                    }
                }
            }
        }

        match update.side {
            Side::Buy => {
                if let Some(order_id) = update.order_id.as_ref() {
                    self.buy_book.set_order_quantity(
                        update.price,
                        order_id,
                        update.order_qty_after.unwrap_or(update.qty_after),
                    );
                } else {
                    self.buy_book
                        .set_level_quantity(update.price, update.qty_after);
                }
            }
            Side::Sell => {
                if let Some(order_id) = update.order_id.as_ref() {
                    self.sell_book.set_order_quantity(
                        update.price,
                        order_id,
                        update.order_qty_after.unwrap_or(update.qty_after),
                    );
                } else {
                    self.sell_book
                        .set_level_quantity(update.price, update.qty_after);
                }
            }
        }
        if let Some(attrs) = update.blockchain_attrs {
            self.blockchain_attrs = Some(attrs);
        }
    }

    pub fn to_book_event(&self) -> BookEvent {
        BookEvent::new(
            self.instrument.clone(),
            self.buy_book.aggregate_levels(),
            self.sell_book.aggregate_levels(),
        )
    }

    pub fn has_book_data(&self) -> bool {
        !self.buy_book.levels().is_empty() || !self.sell_book.levels().is_empty()
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TradeUpdate {
    pub timestamp: Timestamp,
    pub side: Side,
    pub price: f64,
    pub size: f64,
}

impl TradeUpdate {
    pub fn new(timestamp: Timestamp, side: Side, price: f64, size: f64) -> Self {
        Self {
            timestamp,
            side,
            price,
            size,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct BookUpdate {
    pub timestamp: Timestamp,
    pub side: Side,
    pub price: f64,
    pub qty_before: f64,
    pub qty_after: f64,
    /// Rank of `price` among same-side levels at the time of the update
    /// (0 = best). Populated for parsers that publish per-level deltas; `None`
    /// when the source does not identify a specific rank (e.g. the synthetic
    /// update paired with a full snapshot).
    pub level: Option<usize>,
    pub order_id: Option<OrderId>,
    pub order_qty_after: Option<f64>,
    pub previous_order_side: Option<Side>,
    pub previous_order_price: Option<f64>,
    pub blockchain_attrs: Option<BlockchainAttrs>,
}

impl BookUpdate {
    pub fn new(
        timestamp: Timestamp,
        side: Side,
        price: f64,
        qty_before: f64,
        qty_after: f64,
    ) -> Self {
        Self {
            timestamp,
            side,
            price,
            qty_before,
            qty_after,
            level: None,
            order_id: None,
            order_qty_after: None,
            previous_order_side: None,
            previous_order_price: None,
            blockchain_attrs: None,
        }
    }

    pub fn with_level(mut self, level: usize) -> Self {
        self.level = Some(level);
        self
    }

    pub fn with_order_quantity(
        mut self,
        order_id: impl Into<OrderId>,
        order_qty_after: f64,
    ) -> Self {
        self.order_id = Some(order_id.into());
        self.order_qty_after = Some(order_qty_after.max(0.0));
        self
    }

    pub fn with_previous_order_location(mut self, side: Side, price: f64) -> Self {
        self.previous_order_side = Some(side);
        self.previous_order_price = Some(price);
        self
    }

    pub fn with_blockchain_attrs(mut self, attrs: BlockchainAttrs) -> Self {
        self.blockchain_attrs = Some(attrs);
        self
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlockchainAttrs {
    /// EVM block number containing the source market-data log.
    pub block_number: u64,
    /// Transaction position within the block.
    pub transaction_index: Option<u64>,
    /// Log position within the block, across all transactions. This does not
    /// reset for each transaction.
    pub log_index: u64,
}

impl BlockchainAttrs {
    pub fn new(block_number: u64, transaction_index: u64, log_index: u64) -> Self {
        Self::new_optional(block_number, Some(transaction_index), log_index)
    }

    pub fn new_optional(block_number: u64, transaction_index: Option<u64>, log_index: u64) -> Self {
        Self {
            block_number,
            transaction_index,
            log_index,
        }
    }
}

#[derive(Clone, Debug)]
pub struct FeedBookUpdate {
    pub feed: Feed,
    pub update: BookUpdate,
}

impl FeedBookUpdate {
    pub fn new(feed: Feed, update: BookUpdate) -> Self {
        Self { feed, update }
    }
}

#[derive(Clone, Debug)]
pub struct FeedTradeUpdate {
    pub feed: Feed,
    pub update: TradeUpdate,
}

impl FeedTradeUpdate {
    pub fn new(feed: Feed, update: TradeUpdate) -> Self {
        Self { feed, update }
    }
}

fn quantity_at(levels: &[FeedBookLevel], price: f64) -> f64 {
    levels
        .iter()
        .find(|level| level.price == price)
        .map(FeedBookLevel::quantity)
        .unwrap_or(0.0)
}

fn set_level_quantity(levels: &mut Vec<FeedBookLevel>, price: f64, quantity: f64) {
    if quantity <= 0.0 {
        levels.retain(|level| level.price != price);
        return;
    }

    if let Some(level) = levels.iter_mut().find(|level| level.price == price) {
        level.orders = vec![BookOrder::aggregate(quantity)];
    } else {
        levels.push(FeedBookLevel::aggregate(price, quantity));
    }
}

fn set_order_quantity(
    levels: &mut Vec<FeedBookLevel>,
    price: f64,
    order_id: &OrderId,
    quantity: f64,
) {
    let quantity = quantity.max(0.0);
    let Some(level_index) = levels.iter().position(|level| level.price == price) else {
        if quantity > 0.0 {
            levels.push(FeedBookLevel::new(
                price,
                vec![BookOrder::new(order_id.clone(), quantity)],
            ));
        }
        return;
    };

    let remove_level = {
        let level = &mut levels[level_index];
        level.orders.retain(|order| order.order_id.is_some());
        if quantity <= 0.0 {
            level
                .orders
                .retain(|order| order.order_id.as_ref() != Some(order_id));
        } else if let Some(order) = level
            .orders
            .iter_mut()
            .find(|order| order.order_id.as_ref() == Some(order_id))
        {
            order.quantity = quantity;
        } else {
            level
                .orders
                .push(BookOrder::new(order_id.clone(), quantity));
        }

        level.orders.sort_by(|left, right| {
            left.order_id
                .as_ref()
                .cmp(&right.order_id.as_ref())
                .then_with(|| {
                    left.quantity
                        .partial_cmp(&right.quantity)
                        .unwrap_or(Ordering::Equal)
                })
        });
        level.orders.is_empty()
    };
    if remove_level {
        levels.retain(|level| level.price != price);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn books_sort_levels_best_to_worst() {
        let feed = Feed::from_levels(
            "KURU.MONUSDC",
            vec![
                FeedBookLevel::aggregate(99.0, 5.0),
                FeedBookLevel::aggregate(101.0, 2.0),
                FeedBookLevel::aggregate(100.0, 3.0),
            ],
            vec![
                FeedBookLevel::aggregate(103.0, 5.0),
                FeedBookLevel::aggregate(101.0, 2.0),
                FeedBookLevel::aggregate(102.0, 3.0),
            ],
        );

        assert_eq!(feed.buy_book().levels()[0].price, 101.0);
        assert_eq!(feed.sell_book().levels()[0].price, 101.0);
    }

    #[test]
    fn feed_updates_book_and_reports_before_after_quantities() {
        let mut feed = Feed::new("KURU.MONUSDC");

        assert_eq!(
            feed.update_level_quantity(1, Side::Buy, 100.0, 5.0),
            BookUpdate::new(1, Side::Buy, 100.0, 0.0, 5.0)
        );
        assert_eq!(
            feed.update_level_quantity(2, Side::Buy, 100.0, 7.0),
            BookUpdate::new(2, Side::Buy, 100.0, 5.0, 7.0)
        );
        assert_eq!(feed.buy_book().quantity_at(100.0), 7.0);
    }

    #[test]
    fn feed_updates_order_quantities_without_collapsing_level_orders() {
        let mut feed = Feed::new("KURU.MONUSDC");

        let first = feed.update_order_quantity(1, Side::Buy, 100.0, "1", 2.0);
        assert_eq!(
            first,
            BookUpdate::new(1, Side::Buy, 100.0, 0.0, 2.0).with_order_quantity("1", 2.0)
        );

        let second = feed.update_order_quantity(2, Side::Buy, 100.0, "2", 3.0);
        assert_eq!(
            second,
            BookUpdate::new(2, Side::Buy, 100.0, 2.0, 5.0).with_order_quantity("2", 3.0)
        );
        assert_eq!(
            feed.buy_book().levels()[0].orders,
            vec![BookOrder::new("1", 2.0), BookOrder::new("2", 3.0)]
        );

        feed.apply_book_update(
            &BookUpdate::new(3, Side::Buy, 100.0, 5.0, 3.0).with_order_quantity("1", 0.0),
        );
        assert_eq!(
            feed.buy_book().levels()[0].orders,
            vec![BookOrder::new("2", 3.0)]
        );
        assert_eq!(feed.buy_book().quantity_at(100.0), 3.0);

        feed.apply_book_update(
            &BookUpdate::new(4, Side::Buy, 101.0, 0.0, 3.0)
                .with_order_quantity("2", 3.0)
                .with_previous_order_location(Side::Buy, 100.0),
        );
        assert_eq!(feed.buy_book().quantity_at(100.0), 0.0);
        assert_eq!(
            feed.buy_book().levels()[0].orders,
            vec![BookOrder::new("2", 3.0)]
        );
        assert_eq!(feed.buy_book().levels()[0].price, 101.0);
    }

    #[test]
    fn levels_consist_of_orders_and_aggregate_quantity() {
        let level = FeedBookLevel::new(
            100.0,
            vec![BookOrder::new("o1", 2.0), BookOrder::new("o2", 3.0)],
        );

        assert_eq!(level.quantity(), 5.0);
    }
}
