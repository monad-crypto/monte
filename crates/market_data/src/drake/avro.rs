use std::sync::LazyLock;

static ORDER_EVENT: LazyLock<Schema> = LazyLock::new(|| {
    Schema::parse_str(include_str!("../../schemas/drake_order_event.avsc"))
        .expect("valid Drake order event schema")
});
static SNAPSHOT: LazyLock<Schema> = LazyLock::new(|| {
    Schema::parse_str(include_str!("../../schemas/drake_orderbook_snapshot.avsc"))
        .expect("valid Drake snapshot schema")
});

pub(super) fn order_event_schema() -> &'static Schema {
    &ORDER_EVENT
}

pub(super) fn snapshot_schema() -> &'static Schema {
    &SNAPSHOT
}

use super::*;
use crate::onchain::unreceived_field;

pub(super) fn build_order_event_avro(
    event: &DecodedEvent,
    book: &DrakeMarketState,
    config: &MarketConfig,
) -> Result<Value> {
    Ok(Value::Record(vec![
        ("eventType".to_string(), event_type_avro(&event.payload)),
        (
            "sourceContract".to_string(),
            match event.contract_kind {
                ContractKind::Trading => Value::Enum(0, "Trading".to_string()),
                ContractKind::OrderBook => Value::Enum(1, "OrderBook".to_string()),
            },
        ),
        (
            "sourceContractAddress".to_string(),
            Value::Fixed(20, event.contract_address.to_vec()),
        ),
        (
            "blockNumber".to_string(),
            Value::Long(event.block_number as i64),
        ),
        (
            "transactionIndex".to_string(),
            Value::Long(event.transaction_index as i64),
        ),
        ("logIndex".to_string(), Value::Long(event.log_index as i64)),
        ("timestampNs".to_string(), Value::Long(event.timestamp_ns)),
        (
            "transactionHash".to_string(),
            Value::Fixed(32, event.transaction_hash.to_vec()),
        ),
        ("marketId".to_string(), Value::Long(config.id as i64)),
        ("symbol".to_string(), Value::String(config.symbol.clone())),
        (
            "payload".to_string(),
            payload_avro(&event.payload, book, config)?,
        ),
        unreceived_field(),
    ]))
}

fn event_type_avro(payload: &EventPayload) -> Value {
    match payload {
        EventPayload::LimitOrderCreated(_) => Value::Enum(1, "LimitOrderCreated".to_string()),
        EventPayload::LimitOrderModified(_) => Value::Enum(2, "LimitOrderModified".to_string()),
        EventPayload::OrderCancelled(_) => Value::Enum(3, "OrderCancelled".to_string()),
        EventPayload::TakerOrderExecuted(_) => Value::Enum(4, "TakerOrderExecuted".to_string()),
        EventPayload::TriggerOrderCreated(_) => Value::Enum(5, "TriggerOrderCreated".to_string()),
        EventPayload::MakerOrderMatched(_) => Value::Enum(6, "MakerOrderMatched".to_string()),
        EventPayload::OrderRejectedAndRemoved(_) => {
            Value::Enum(7, "OrderRejectedAndRemoved".to_string())
        }
        EventPayload::OrderStateChanged(_) => Value::Enum(8, "OrderStateChanged".to_string()),
        EventPayload::OrderSkipped(_) => Value::Enum(9, "OrderSkipped".to_string()),
    }
}

fn payload_avro(
    payload: &EventPayload,
    book: &DrakeMarketState,
    config: &MarketConfig,
) -> Result<Value> {
    match payload {
        EventPayload::LimitOrderCreated(created) => {
            let mut fields = vec![
                (
                    "portfolio".to_string(),
                    Value::Fixed(20, created.portfolio.to_vec()),
                ),
                ("orderId".to_string(), Value::Long(created.order_id as i64)),
                ("side".to_string(), created.side.avro_enum()),
            ];
            push_raw_scaled(
                &mut fields,
                "totalSizeRaw",
                "totalSize",
                &created.total_size_raw,
                &config.size_scale,
            );
            push_raw_scaled(
                &mut fields,
                "postedSizeRaw",
                "postedSize",
                &created.posted_size_raw,
                &config.size_scale,
            );
            push_raw_scaled(
                &mut fields,
                "limitPriceRaw",
                "limitPrice",
                &created.limit_price_raw,
                &config.price_scale,
            );
            fields.push((
                "reduceOnly".to_string(),
                Value::Boolean(created.reduce_only),
            ));
            Ok(Value::Union(0, Box::new(Value::Record(fields))))
        }
        EventPayload::LimitOrderModified(modified) => {
            let prior = book.orders.get(&modified.order_id);
            let mut fields = vec![
                ("orderId".to_string(), Value::Long(modified.order_id as i64)),
                (
                    "portfolio".to_string(),
                    optional_address_value(prior.map(|order| order.portfolio)),
                ),
                (
                    "side".to_string(),
                    prior
                        .map(|order| Value::Union(1, Box::new(order.side.avro_enum())))
                        .unwrap_or_else(|| Value::Union(0, Box::new(Value::Null))),
                ),
                (
                    "previousLimitPriceRaw".to_string(),
                    optional_biguint_decimal(&prior.map(|order| order.price_raw.clone())),
                ),
                (
                    "previousRemainingSizeRaw".to_string(),
                    optional_biguint_decimal(&prior.map(|order| order.size_raw.clone())),
                ),
            ];
            push_raw_scaled(
                &mut fields,
                "newRemainingSizeRaw",
                "newRemainingSize",
                &modified.new_remaining_size_raw,
                &config.size_scale,
            );
            push_raw_scaled(
                &mut fields,
                "newLimitPriceRaw",
                "newLimitPrice",
                &modified.new_limit_price_raw,
                &config.price_scale,
            );
            Ok(Value::Union(1, Box::new(Value::Record(fields))))
        }
        EventPayload::OrderCancelled(cancelled) => {
            let prior = book.orders.get(&cancelled.order_id);
            Ok(Value::Union(
                2,
                Box::new(Value::Record(order_context_fields(
                    cancelled.order_id,
                    prior,
                ))),
            ))
        }
        EventPayload::TakerOrderExecuted(taker) => {
            let mut fields = vec![
                ("orderId".to_string(), Value::Long(taker.order_id as i64)),
                (
                    "portfolio".to_string(),
                    Value::Fixed(20, taker.portfolio.to_vec()),
                ),
                ("side".to_string(), taker.side.avro_enum()),
                (
                    "orderKind".to_string(),
                    Value::Long(taker.order_kind as i64),
                ),
            ];
            push_raw_scaled(
                &mut fields,
                "executionPriceRaw",
                "executionPrice",
                &taker.execution_price_raw,
                &config.price_scale,
            );
            push_raw_scaled(
                &mut fields,
                "orderbookVolumeRaw",
                "orderbookVolume",
                &taker.orderbook_volume_raw,
                &config.size_scale,
            );
            push_raw_scaled(
                &mut fields,
                "vaultVolumeRaw",
                "vaultVolume",
                &taker.vault_volume_raw,
                &config.size_scale,
            );
            Ok(Value::Union(3, Box::new(Value::Record(fields))))
        }
        EventPayload::TriggerOrderCreated(trigger) => {
            let mut fields = vec![
                (
                    "portfolio".to_string(),
                    Value::Fixed(20, trigger.portfolio.to_vec()),
                ),
                ("orderId".to_string(), Value::Long(trigger.order_id as i64)),
                (
                    "triggerKind".to_string(),
                    Value::Long(trigger.trigger_kind as i64),
                ),
                ("side".to_string(), trigger.side.avro_enum()),
            ];
            push_raw_scaled(
                &mut fields,
                "sizeRaw",
                "size",
                &trigger.size_raw,
                &config.size_scale,
            );
            push_raw_scaled(
                &mut fields,
                "stopLossTriggerPriceRaw",
                "stopLossTriggerPrice",
                &trigger.stop_loss_trigger_price_raw,
                &config.price_scale,
            );
            push_raw_scaled(
                &mut fields,
                "takeProfitTriggerPriceRaw",
                "takeProfitTriggerPrice",
                &trigger.take_profit_trigger_price_raw,
                &config.price_scale,
            );
            fields.push((
                "reduceOnly".to_string(),
                Value::Boolean(trigger.reduce_only),
            ));
            Ok(Value::Union(4, Box::new(Value::Record(fields))))
        }
        EventPayload::MakerOrderMatched(fill) => {
            let prior = book.orders.get(&fill.order_id);
            let remaining = prior.map(|order| {
                if fill.size_raw >= order.size_raw {
                    BigUint::zero()
                } else {
                    &order.size_raw - &fill.size_raw
                }
            });
            let mut fields = vec![
                ("orderId".to_string(), Value::Long(fill.order_id as i64)),
                (
                    "portfolio".to_string(),
                    Value::Fixed(20, fill.portfolio.to_vec()),
                ),
                (
                    "takerPortfolio".to_string(),
                    Value::Fixed(20, fill.taker_portfolio.to_vec()),
                ),
                ("orderSide".to_string(), fill.order_side.avro_enum()),
            ];
            push_raw_scaled(
                &mut fields,
                "sizeRaw",
                "size",
                &fill.size_raw,
                &config.size_scale,
            );
            push_raw_scaled(
                &mut fields,
                "priceRaw",
                "price",
                &fill.price_raw,
                &config.price_scale,
            );
            fields.push((
                "remainingSizeRaw".to_string(),
                optional_biguint_decimal(&remaining),
            ));
            fields.push((
                "remainingSize".to_string(),
                remaining
                    .as_ref()
                    .map(|raw| {
                        Value::Union(1, Box::new(scaled_decimal_value(raw, &config.size_scale)))
                    })
                    .unwrap_or_else(|| Value::Union(0, Box::new(Value::Null))),
            ));
            Ok(Value::Union(5, Box::new(Value::Record(fields))))
        }
        EventPayload::OrderRejectedAndRemoved(rejected) => {
            let prior = book.orders.get(&rejected.order_id);
            Ok(Value::Union(
                6,
                Box::new(Value::Record(order_context_fields(
                    rejected.order_id,
                    prior,
                ))),
            ))
        }
        EventPayload::OrderStateChanged(changed) => {
            let prior = book.orders.get(&changed.order_id);
            let mut fields = order_context_fields(changed.order_id, prior);
            fields.push((
                "newState".to_string(),
                Value::Long(changed.new_state as i64),
            ));
            Ok(Value::Union(7, Box::new(Value::Record(fields))))
        }
        EventPayload::OrderSkipped(skipped) => {
            let prior = book.orders.get(&skipped.order_id);
            let mut fields = order_context_fields(skipped.order_id, prior);
            fields.push((
                "revertReason".to_string(),
                Value::Bytes(skipped.revert_reason.clone()),
            ));
            Ok(Value::Union(8, Box::new(Value::Record(fields))))
        }
    }
}

fn order_context_fields(order_id: u64, order: Option<&ActiveOrder>) -> Vec<(String, Value)> {
    vec![
        ("orderId".to_string(), Value::Long(order_id as i64)),
        (
            "portfolio".to_string(),
            optional_address_value(order.map(|order| order.portfolio)),
        ),
        (
            "side".to_string(),
            order
                .map(|order| Value::Union(1, Box::new(order.side.avro_enum())))
                .unwrap_or_else(|| Value::Union(0, Box::new(Value::Null))),
        ),
    ]
}

pub(super) fn build_snapshot_avro(
    snapshot_timestamp_ns: i64,
    snapshot_block_number: u64,
    book: &DrakeMarketState,
    config: &MarketConfig,
) -> Result<Value> {
    let mut bids: Vec<&ActiveOrder> = book
        .orders
        .values()
        .filter(|order| order.side == Side::Buy)
        .collect();
    bids.sort_by(|left, right| {
        right
            .price_raw
            .cmp(&left.price_raw)
            .then_with(|| left.queue_sequence.cmp(&right.queue_sequence))
    });

    let mut asks: Vec<&ActiveOrder> = book
        .orders
        .values()
        .filter(|order| order.side == Side::Sell)
        .collect();
    asks.sort_by(|left, right| {
        left.price_raw
            .cmp(&right.price_raw)
            .then_with(|| left.queue_sequence.cmp(&right.queue_sequence))
    });

    let last_position = book.last_position.as_ref();
    Ok(Value::Record(vec![
        (
            "snapshotTimestampNs".to_string(),
            Value::Long(snapshot_timestamp_ns),
        ),
        (
            "snapshotBlockNumber".to_string(),
            Value::Union(1, Box::new(Value::Long(snapshot_block_number as i64))),
        ),
        ("marketId".to_string(), Value::Long(config.id as i64)),
        ("symbol".to_string(), Value::String(config.symbol.clone())),
        (
            "lastBlockNumber".to_string(),
            last_position
                .map(|position| {
                    Value::Union(1, Box::new(Value::Long(position.block_number as i64)))
                })
                .unwrap_or_else(|| Value::Union(0, Box::new(Value::Null))),
        ),
        (
            "lastTransactionHash".to_string(),
            match last_position {
                Some(position) => Value::Union(
                    1,
                    Box::new(Value::Fixed(
                        32,
                        parse_hash32(&position.transaction_hash_hex)?.to_vec(),
                    )),
                ),
                None => Value::Union(0, Box::new(Value::Null)),
            },
        ),
        (
            "lastLogIndex".to_string(),
            last_position
                .map(|position| Value::Union(1, Box::new(Value::Long(position.log_index as i64))))
                .unwrap_or_else(|| Value::Union(0, Box::new(Value::Null))),
        ),
        (
            "bids".to_string(),
            Value::Array(
                bids.into_iter()
                    .map(|order| snapshot_order_value(order, config))
                    .collect::<Result<Vec<_>>>()?,
            ),
        ),
        (
            "asks".to_string(),
            Value::Array(
                asks.into_iter()
                    .map(|order| snapshot_order_value(order, config))
                    .collect::<Result<Vec<_>>>()?,
            ),
        ),
    ]))
}

fn snapshot_order_value(order: &ActiveOrder, market: &MarketConfig) -> Result<Value> {
    let mut fields = vec![
        ("orderId".to_string(), Value::Long(order.order_id as i64)),
        (
            "portfolio".to_string(),
            Value::Fixed(20, order.portfolio.to_vec()),
        ),
    ];
    push_raw_scaled(
        &mut fields,
        "priceRaw",
        "price",
        &order.price_raw,
        &market.price_scale,
    );
    push_raw_scaled(
        &mut fields,
        "sizeRaw",
        "size",
        &order.size_raw,
        &market.size_scale,
    );
    fields.extend(vec![
        ("reduceOnly".to_string(), Value::Boolean(order.reduce_only)),
        (
            "queueSequence".to_string(),
            Value::Long(order.queue_sequence as i64),
        ),
        (
            "lastBlockNumber".to_string(),
            Value::Long(order.last_block_number as i64),
        ),
        (
            "lastLogIndex".to_string(),
            Value::Long(order.last_log_index as i64),
        ),
    ]);
    Ok(Value::Record(fields))
}

fn push_raw_scaled(
    fields: &mut Vec<(String, Value)>,
    raw_name: &str,
    scaled_name: &str,
    raw: &BigUint,
    scale: &Scale,
) {
    fields.push((raw_name.to_string(), decimal_value_from_biguint(raw)));
    fields.push((scaled_name.to_string(), scaled_decimal_value(raw, scale)));
}
