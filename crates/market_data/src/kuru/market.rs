//! Per-market helpers shared by the Kuru venue: building the normalizer from
//! resting orders, and turning a decoded event into a normalized action.
use super::*;
use algo_mm_core::Side as CoreSide;

pub(super) fn normalizer_from_active_orders<'a>(
    orders: impl IntoIterator<Item = &'a ActiveOrder>,
    params: &MarketParams,
) -> Result<KuruBookState> {
    let orders = orders
        .into_iter()
        .map(|order| {
            Ok(KuruRestingOrder {
                order_id: i64::try_from(order.order_id)
                    .with_context(|| format!("Kuru order id {} exceeds i64", order.order_id))?,
                side: core_side(order.side),
                price: price_raw_to_f64(order.price_raw, params.price_precision)?,
                size: scaled_biguint_to_f64(&order.size_raw, &params.size_precision)?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(KuruBookState::from_orders(orders))
}

pub(super) fn incremental_action_from_decoded_event(
    event: &DecodedEvent,
    params: &MarketParams,
) -> Result<KuruIncrementalAction> {
    match &event.payload {
        EventPayload::OrderCreated {
            source_event_type,
            order_id,
            owner,
            side,
            price_raw,
            size_raw,
            flipped_id,
            flipped_price_raw,
        } => Ok(KuruIncrementalAction::OrderCreated(
            KuruOrderCreatedAction {
                source_event_type: engine_kuru_source_event_type(*source_event_type),
                resting_order: KuruRestingOrder {
                    order_id: i64::try_from(*order_id)
                        .with_context(|| format!("Kuru order id {order_id} exceeds i64"))?,
                    side: core_side(*side),
                    price: price_raw_to_f64(*price_raw, params.price_precision)?,
                    size: scaled_biguint_to_f64(size_raw, &params.size_precision)?,
                },
                owner: address_hex(owner),
                price_raw: i64::try_from(*price_raw)
                    .with_context(|| format!("Kuru price raw {price_raw} exceeds i64"))?,
                size_raw: size_raw.to_str_radix(10),
                flipped_id: i64::try_from(*flipped_id)
                    .with_context(|| format!("Kuru flipped id {flipped_id} exceeds i64"))?,
                flipped_price_raw: i64::try_from(*flipped_price_raw).with_context(|| {
                    format!("Kuru flipped price raw {flipped_price_raw} exceeds i64")
                })?,
                flipped_price: price_raw_to_f64(*flipped_price_raw, params.price_precision)?,
            },
        )),
        EventPayload::OrderCanceled {
            order_id,
            owner,
            side,
            price_raw,
            size_raw,
        } => Ok(KuruIncrementalAction::OrderCanceled(
            KuruOrderCanceledAction {
                order_id: i64::try_from(*order_id)
                    .with_context(|| format!("Kuru order id {order_id} exceeds i64"))?,
                owner: address_hex(owner),
                side: core_side(*side),
                price_raw: i64::try_from(*price_raw)
                    .with_context(|| format!("Kuru price raw {price_raw} exceeds i64"))?,
                price: price_raw_to_f64(*price_raw, params.price_precision)?,
                size_raw: size_raw.to_str_radix(10),
                size: scaled_biguint_to_f64(size_raw, &params.size_precision)?,
            },
        )),
        EventPayload::Trade {
            order_id,
            side,
            maker,
            taker,
            price_raw,
            filled_size_raw,
            remaining_size_raw,
        } => {
            let price_scale = pow10_biguint(18);
            let notional_scale = &params.size_precision * &price_scale;
            let notional_raw = filled_size_raw * price_raw;
            Ok(KuruIncrementalAction::Trade(KuruTradeAction {
                order_id: i64::try_from(*order_id)
                    .with_context(|| format!("Kuru order id {order_id} exceeds i64"))?,
                taker_side: core_side(*side),
                price: scaled_biguint_to_f64(price_raw, &price_scale)?,
                maker: address_hex(maker),
                taker: address_hex(taker),
                price_raw: price_raw.to_str_radix(10),
                filled_size_raw: filled_size_raw.to_str_radix(10),
                filled_size: scaled_biguint_to_f64(filled_size_raw, &params.size_precision)?,
                remaining_size_raw: remaining_size_raw.to_str_radix(10),
                remaining_size: scaled_biguint_to_f64(remaining_size_raw, &params.size_precision)?,
                notional: scaled_biguint_to_f64(&notional_raw, &notional_scale)?,
            }))
        }
    }
}

pub(super) fn blockchain_attrs_from_decoded_event(
    event: &DecodedEvent,
) -> algo_mm_feed::BlockchainAttrs {
    algo_mm_feed::BlockchainAttrs::new(event.block_number, event.transaction_index, event.log_index)
        .with_transaction_hash(hash_hex(&event.transaction_hash))
}

fn engine_kuru_source_event_type(
    source_event_type: SourceEventType,
) -> algo_mm_engine::KuruSourceEventType {
    match source_event_type {
        SourceEventType::OrderCreated => algo_mm_engine::KuruSourceEventType::OrderCreated,
        SourceEventType::FlipOrderCreated => algo_mm_engine::KuruSourceEventType::FlipOrderCreated,
        SourceEventType::FlippedOrderCreated => {
            algo_mm_engine::KuruSourceEventType::FlippedOrderCreated
        }
        SourceEventType::OrderCanceled => algo_mm_engine::KuruSourceEventType::OrderCanceled,
        SourceEventType::Trade => algo_mm_engine::KuruSourceEventType::Trade,
    }
}

pub(super) fn core_side(side: Side) -> CoreSide {
    match side {
        Side::Buy => CoreSide::Buy,
        Side::Sell => CoreSide::Sell,
    }
}
