use super::*;
use crate::stale_orders::log_stale_order_removal;
use algo_mm_feed::{OrderKeyedBook, remove_orders_crossed_by};

pub(super) fn decode_order_created_payload(data_words: &[Vec<u8>]) -> Result<EventPayload> {
    ensure_words(data_words, 5, "OrderCreated")?;
    Ok(EventPayload::OrderCreated {
        source_event_type: SourceEventType::OrderCreated,
        order_id: uint_word_to_u64(&data_words[0])?,
        owner: word_to_address(&data_words[1])?,
        side: bool_word_to_side(&data_words[4])?,
        price_raw: word_to_u64(&data_words[3])?,
        size_raw: word_to_biguint(&data_words[2])?,
        flipped_id: 0,
        flipped_price_raw: 0,
    })
}

pub(super) fn decode_flip_order_created_payload(
    data_words: &[Vec<u8>],
    topic0: &str,
) -> Result<EventPayload> {
    let (label, source_event_type) = if topic0 == FLIP_ORDER_CREATED_TOPIC0 {
        ("FlipOrderCreated", SourceEventType::FlipOrderCreated)
    } else {
        ("FlippedOrderCreated", SourceEventType::FlippedOrderCreated)
    };
    ensure_words(data_words, 7, label)?;

    // Both flip creation events carry flippedId and flippedPrice, but the
    // active book order is represented by orderId, owner, size, price, isBuy.
    Ok(EventPayload::OrderCreated {
        source_event_type,
        order_id: uint_word_to_u64(&data_words[0])?,
        owner: word_to_address(&data_words[2])?,
        side: bool_word_to_side(&data_words[6])?,
        price_raw: word_to_u64(&data_words[4])?,
        size_raw: word_to_biguint(&data_words[3])?,
        flipped_id: uint_word_to_u64(&data_words[1])?,
        flipped_price_raw: word_to_u64(&data_words[5])?,
    })
}

/// Decode one market log into an event, using the block's timestamp. The
/// engine hands blocks over whole, so unlike the standalone writer this never
/// needs a second RPC call for a missing `blockTimestamp`.
pub(super) fn decoded_event(raw: &RpcLog, block_timestamp_ns: i64) -> Result<DecodedEvent> {
    let timestamp_ns = match raw.block_timestamp.as_deref() {
        Some(block_timestamp) => hex_seconds_to_ns(block_timestamp)?,
        None => block_timestamp_ns,
    };
    let data_words = abi_words(&raw.data)?;
    let topic0 = raw
        .topics
        .first()
        .map(|topic| topic.to_lowercase())
        .ok_or_else(|| anyhow!("log is missing topic0"))?;

    let payload = if topic0 == TRADE_TOPIC0 {
        ensure_words(&data_words, 8, "Trade")?;
        EventPayload::Trade {
            order_id: uint_word_to_u64(&data_words[0])?,
            side: bool_word_to_side(&data_words[2])?,
            maker: word_to_address(&data_words[1])?,
            taker: word_to_address(&data_words[5])?,
            price_raw: word_to_biguint(&data_words[3])?,
            filled_size_raw: word_to_biguint(&data_words[7])?,
            remaining_size_raw: word_to_biguint(&data_words[4])?,
        }
    } else if topic0 == ORDER_CREATED_TOPIC0 {
        decode_order_created_payload(&data_words)?
    } else if topic0 == FLIP_ORDER_CREATED_TOPIC0 || topic0 == FLIPPED_ORDER_CREATED_TOPIC0 {
        decode_flip_order_created_payload(&data_words, &topic0)?
    } else if topic0 == ORDER_CANCELED_TOPIC0 {
        ensure_words(&data_words, 5, "OrderCanceled")?;
        EventPayload::OrderCanceled {
            order_id: uint_word_to_u64(&data_words[0])?,
            owner: word_to_address(&data_words[1])?,
            side: bool_word_to_side(&data_words[4])?,
            price_raw: word_to_u64(&data_words[2])?,
            size_raw: word_to_biguint(&data_words[3])?,
        }
    } else {
        bail!("unsupported topic0 {topic0}");
    };

    Ok(DecodedEvent {
        block_number: parse_hex_u64(&raw.block_number)?,
        transaction_index: parse_hex_u64(&raw.transaction_index)?,
        log_index: parse_hex_u64(&raw.log_index)?,
        timestamp_ns,
        transaction_hash: parse_hash32(&raw.transaction_hash)?,
        block_hash: raw.block_hash.as_deref().map(parse_hash32).transpose()?,
        payload,
    })
}

/// Drop resting orders that `event` proves are no longer on the book, for
/// example a trade through their price, by the rule every consumer's feed
/// applies. See `crate::stale_orders`.
pub(super) fn remove_crossed_orders(
    orders: &mut HashMap<u64, ActiveOrder>,
    event: &DecodedEvent,
    params: &MarketParams,
    instrument: &str,
) -> Result<()> {
    let action = incremental_action_from_decoded_event(event, params)?;
    if let Some(evidence) = action.crossing_evidence() {
        let count = remove_orders_crossed_by(&mut ArchiveOrders { orders, params }, evidence);
        log_stale_order_removal(instrument, count, evidence);
    }
    Ok(())
}

/// The resting orders an archive snapshot is built from, priced as the
/// venue's updates price them.
struct ArchiveOrders<'a> {
    orders: &'a mut HashMap<u64, ActiveOrder>,
    params: &'a MarketParams,
}

impl OrderKeyedBook for ArchiveOrders<'_> {
    type OrderKey = u64;

    fn resting_orders(&self) -> impl Iterator<Item = (&u64, algo_mm_core::Side, f64)> {
        self.orders.iter().filter_map(|(id, order)| {
            let price = price_raw_to_f64(order.price_raw, self.params.price_precision).ok()?;
            Some((id, core_side(order.side), price))
        })
    }

    fn remove_stale_order(&mut self, key: &u64) {
        self.orders.remove(key);
    }
}

/// Apply one event to the resting orders a snapshot is built from.
pub(super) fn apply_event_to_orders(orders: &mut HashMap<u64, ActiveOrder>, event: &DecodedEvent) {
    match &event.payload {
        EventPayload::OrderCreated {
            order_id,
            owner,
            side,
            price_raw,
            size_raw,
            ..
        } => {
            orders.insert(
                *order_id,
                ActiveOrder {
                    order_id: *order_id,
                    owner: *owner,
                    side: *side,
                    price_raw: *price_raw,
                    size_raw: size_raw.clone(),
                    last_block_number: event.block_number,
                    last_transaction_hash: event.transaction_hash,
                    last_log_index: event.log_index,
                    last_timestamp_ns: event.timestamp_ns,
                },
            );
        }
        EventPayload::OrderCanceled { order_id, .. } => {
            if orders.remove(order_id).is_none() {
                eprintln!("orderCanceled for unknown Kuru order {order_id}");
            }
        }
        EventPayload::Trade {
            order_id,
            remaining_size_raw,
            ..
        } => match orders.get_mut(order_id) {
            Some(_) if remaining_size_raw.is_zero() => {
                orders.remove(order_id);
            }
            Some(order) => {
                order.size_raw = remaining_size_raw.clone();
                order.last_block_number = event.block_number;
                order.last_transaction_hash = event.transaction_hash;
                order.last_log_index = event.log_index;
                order.last_timestamp_ns = event.timestamp_ns;
            }
            None => eprintln!("trade for unknown Kuru maker order {order_id}"),
        },
    }
}
