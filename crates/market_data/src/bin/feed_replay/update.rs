use crate::{
    formatting::{
        FIELD_NAME_WIDTH, format_quantity, optional_display, optional_quantity, optional_side,
        side_label,
    },
    time::format_timestamp_pair,
};
use monte_core::Side;
use monte_engine::{
    AddOrderUpdate, BookSnapshot, CancelOrderUpdate, MarketDataUpdate, MarketDataUpdatePayload,
    OrderUpdate, TradeOrderUpdate,
};
use monte_feed::FeedBookLevel;

pub(crate) fn update_to_string(update: &MarketDataUpdate) -> String {
    let mut fields = Vec::new();
    fields.push(("update_type", update_type(update).to_owned()));
    fields.push(("instrument", update.instrument().to_string()));
    fields.push(("timestamp", format_timestamp_pair(update.timestamp())));
    fields.push((
        "venue_timestamp",
        update
            .header
            .venue_timestamp_ns
            .map(format_timestamp_pair)
            .unwrap_or_else(|| "-".to_owned()),
    ));
    fields.push((
        "source_event_type",
        format!("{:?}", update.header.source_event_type),
    ));

    if let Some(snapshot) = update.as_book_snapshot() {
        append_book_snapshot_fields(&mut fields, snapshot);
    }
    if let Some(update) = update.as_book_update() {
        fields.push(("side", side_label(update.side).to_owned()));
        fields.push(("price", format_quantity(update.price)));
        fields.push(("qty_before", format_quantity(update.qty_before)));
        fields.push(("qty_after", format_quantity(update.qty_after)));
        fields.push(("level", optional_display(update.level)));
        if let Some(attrs) = &update.blockchain_attrs {
            fields.push(("block_number", attrs.block_number.to_string()));
            fields.push((
                "transaction_index",
                optional_display(attrs.transaction_index),
            ));
            fields.push(("log_index", attrs.log_index.to_string()));
            fields.push((
                "transaction_hash",
                optional_display(attrs.transaction_hash.as_deref()),
            ));
        }
    }
    if let Some(update) = update.as_multi_level_book_update() {
        fields.push(("level_update_count", update.updates.len().to_string()));
    }
    if let Some(update) = update.as_order_book_update() {
        fields.push(("order_id", update.order_id.to_string()));
        fields.push(("order_qty_after", format_quantity(update.order_qty_after)));
        fields.push((
            "previous_order_side",
            optional_side(update.previous_order_side),
        ));
        fields.push((
            "previous_order_price",
            optional_quantity(update.previous_order_price),
        ));
    }
    if let Some(update) = update.as_trade_update() {
        fields.push(("trade_side", side_label(update.side).to_owned()));
        fields.push(("trade_price", format_quantity(update.price)));
        fields.push(("trade_size", format_quantity(update.size)));
    }
    append_source_leaf_fields(&mut fields, update);

    fields
        .into_iter()
        .map(|(name, value)| {
            let label = format!("{name}:");
            format!("  {label:<FIELD_NAME_WIDTH$} {value}")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn update_type(update: &MarketDataUpdate) -> &'static str {
    match &update.payload {
        MarketDataUpdatePayload::Snapshot(_) => "BookSnapshot",
        MarketDataUpdatePayload::Level(level) => match level {
            monte_engine::LevelUpdate::BookUpdate(_) => "LevelUpdate",
            monte_engine::LevelUpdate::MultiLevelBookUpdate(_) => "MultiLevelUpdate",
        },
        MarketDataUpdatePayload::Order(_) => "OrderUpdate",
        MarketDataUpdatePayload::TradeOrder(_) => "TradeOrderUpdate",
        MarketDataUpdatePayload::PublicTrade(_) => "PublicTradeUpdate",
        MarketDataUpdatePayload::AccountTrade(_) => "AccountTradeUpdate",
        MarketDataUpdatePayload::OrderLifecycle(_) => "OrderLifecycleUpdate",
    }
}

fn append_source_leaf_fields(fields: &mut Vec<(&'static str, String)>, update: &MarketDataUpdate) {
    match &update.payload {
        MarketDataUpdatePayload::Order(OrderUpdate::Add(AddOrderUpdate::Kuru(update))) => {
            fields.push(("owner", update.owner.clone()));
            fields.push(("price_raw", update.price_raw.to_string()));
            fields.push(("size_raw", update.size_raw.clone()));
            fields.push(("flipped_id", update.flipped_id.to_string()));
            fields.push(("flipped_price_raw", update.flipped_price_raw.to_string()));
            fields.push(("flipped_price", format_quantity(update.flipped_price)));
        }
        MarketDataUpdatePayload::Order(OrderUpdate::Cancel(CancelOrderUpdate::Kuru(update))) => {
            fields.push(("owner", update.owner.clone()));
            fields.push(("price_raw", update.price_raw.to_string()));
            fields.push(("size_raw", update.size_raw.clone()));
        }
        MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru(update)) => {
            fields.push(("maker", update.maker.clone()));
            fields.push(("taker", update.taker.clone()));
            fields.push(("maker_side", side_label(update.maker_side).to_owned()));
            fields.push(("taker_side", side_label(update.taker_side).to_owned()));
            fields.push(("price_raw", update.price_raw.clone()));
            fields.push(("filled_size_raw", update.filled_size_raw.clone()));
            fields.push(("remaining_size_raw", update.remaining_size_raw.clone()));
            fields.push(("remaining_size", format_quantity(update.remaining_size)));
            fields.push(("notional", format_quantity(update.notional)));
        }
        MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru2(update)) => {
            fields.push(("trade_id", update.trade_id.to_string()));
            fields.push(("maker_account_id", update.maker_account_id.to_string()));
            fields.push(("taker_account_id", update.taker_account_id.to_string()));
            fields.push(("maker_side", side_label(update.maker_side).to_owned()));
            fields.push(("taker_side", side_label(update.taker_side).to_owned()));
            fields.push(("price_raw", update.price_raw.to_string()));
            fields.push(("filled_size_raw", update.filled_size_raw.to_string()));
            fields.push(("remaining_size_raw", update.remaining_size_raw.to_string()));
            fields.push(("remaining_size", format_quantity(update.remaining_size)));
            fields.push(("notional", format_quantity(update.notional)));
            fields.push(("maker_fee_quote", format_quantity(update.maker_fee_quote)));
        }
        MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Perpl(update)) => {
            fields.push(("account_id", update.account_id.to_string()));
            fields.push(("maker_side", side_label(update.maker_side).to_owned()));
            fields.push(("taker_side", side_label(update.taker_side).to_owned()));
            fields.push(("price_raw", update.price_raw.clone()));
            fields.push(("filled_lot_raw", update.filled_lot_raw.clone()));
            fields.push(("remaining_lot", optional_quantity(update.remaining_lot)));
        }
        MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::AftermathPerps(update)) => {
            fields.push(("fill_index", update.fill_index.to_string()));
            fields.push(("maker_account_id", update.maker_account_id.to_string()));
            fields.push(("taker_account_id", update.taker_account_id.to_string()));
            fields.push(("maker_side", side_label(update.maker_side).to_owned()));
            fields.push(("taker_side", side_label(update.taker_side).to_owned()));
            fields.push(("price_raw", update.price_raw.to_string()));
            fields.push(("filled_size_raw", update.filled_size_raw.to_string()));
            fields.push(("remaining_size_raw", update.remaining_size_raw.to_string()));
            fields.push(("remaining_size", format_quantity(update.remaining_size)));
            fields.push(("notional", format_quantity(update.notional)));
            fields.push(("maker_fee_quote", format_quantity(update.maker_fee_quote)));
        }
        MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Crystal(update)) => {
            fields.push(("maker", update.maker.clone()));
            fields.push(("maker_side", side_label(update.maker_side).to_owned()));
            fields.push(("taker_side", side_label(update.taker_side).to_owned()));
            fields.push(("price_raw", update.price_raw.to_string()));
            fields.push(("filled_size_raw", update.filled_size_raw.to_string()));
            fields.push(("remaining_size_raw", update.remaining_size_raw.to_string()));
            fields.push(("remaining_size", format_quantity(update.remaining_size)));
            fields.push(("notional", format_quantity(update.notional)));
        }
        _ => {}
    }
}

fn append_book_snapshot_fields(fields: &mut Vec<(&'static str, String)>, snapshot: &BookSnapshot) {
    fields.push(("bid_levels", snapshot.bids.len().to_string()));
    fields.push(("ask_levels", snapshot.asks.len().to_string()));
    let best_bid = best_level(&snapshot.bids, Side::Buy);
    let best_ask = best_level(&snapshot.asks, Side::Sell);
    fields.push(("best_bid_price", best_price(best_bid)));
    fields.push(("best_bid_quantity", best_quantity(best_bid)));
    fields.push(("best_ask_price", best_price(best_ask)));
    fields.push(("best_ask_quantity", best_quantity(best_ask)));
}

/// A level venue's snapshot comes in the order the venue sent it, which need
/// not be book order.
fn best_level(levels: &[FeedBookLevel], side: Side) -> Option<&FeedBookLevel> {
    let better = |level: &&FeedBookLevel, best: &&FeedBookLevel| match side {
        Side::Buy => level.price > best.price,
        Side::Sell => level.price < best.price,
    };
    levels
        .iter()
        .reduce(|best, level| if better(&level, &best) { level } else { best })
}

fn best_price(level: Option<&FeedBookLevel>) -> String {
    level
        .map(|level| format_quantity(level.price))
        .unwrap_or_else(|| "-".to_owned())
}

fn best_quantity(level: Option<&FeedBookLevel>) -> String {
    level
        .map(|level| format_quantity(level.quantity()))
        .unwrap_or_else(|| "-".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn update_to_string_finds_the_best_levels_of_an_unsorted_snapshot() {
        let update = MarketDataUpdate::book_snapshot(BookSnapshot::new(
            1,
            "COINBASE.A",
            vec![
                FeedBookLevel::aggregate(9.0, 1.0),
                FeedBookLevel::aggregate(10.0, 2.0),
            ],
            vec![
                FeedBookLevel::aggregate(12.0, 4.0),
                FeedBookLevel::aggregate(11.0, 3.0),
            ],
        ));

        let text = update_to_string(&update);

        assert!(
            text.contains("best_bid_price:          10.000000"),
            "{text}"
        );
        assert!(text.contains("best_ask_quantity:       3.000000"), "{text}");
        assert!(text.contains("venue_timestamp:         -"), "{text}");
    }

    #[test]
    fn update_to_string_prints_venue_timestamp_when_present() {
        let mut update = MarketDataUpdate::book_snapshot(BookSnapshot::new(
            1_700_000_000_000_000_000,
            "COINBASE.A",
            vec![FeedBookLevel::aggregate(10.0, 2.0)],
            vec![FeedBookLevel::aggregate(11.0, 3.0)],
        ));
        update.header.venue_timestamp_ns = Some(1_700_000_000_123_456_789);

        let text = update_to_string(&update);

        assert!(
            text.contains(
                "venue_timestamp:         1700000000123456789 [2023-11-14T22:13:20.123456789Z]"
            ),
            "{text}"
        );
    }
}
