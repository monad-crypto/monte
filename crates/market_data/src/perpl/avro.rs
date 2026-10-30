use std::sync::LazyLock;

static ORDER_EVENT: LazyLock<Schema> = LazyLock::new(|| {
    Schema::parse_str(include_str!("../../schemas/perpl_order_event.avsc"))
        .expect("valid Perpl order event schema")
});
static SNAPSHOT: LazyLock<Schema> = LazyLock::new(|| {
    Schema::parse_str(include_str!("../../schemas/perpl_snapshot.avsc"))
        .expect("valid Perpl snapshot schema")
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
    config: &MarketConfig,
    payload: &NormalizedPayload,
) -> Result<Value> {
    Ok(Value::Record(vec![
        ("eventType".to_string(), event_type_avro(payload)),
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
        ("payload".to_string(), payload_avro(payload, &config)?),
        unreceived_field(),
    ]))
}

pub(super) fn event_type_avro(payload: &NormalizedPayload) -> Value {
    match payload {
        NormalizedPayload::OrderExpired { .. } => Value::Enum(14, "OrderExpired".to_string()),
        NormalizedPayload::OrderRequest(_) => Value::Enum(1, "OrderRequest".to_string()),
        NormalizedPayload::OrderPlaced(_) => Value::Enum(2, "OrderPlaced".to_string()),
        NormalizedPayload::OrderChanged(_) => Value::Enum(3, "OrderChanged".to_string()),
        NormalizedPayload::OrderCancelled { .. } => Value::Enum(4, "OrderCancelled".to_string()),
        NormalizedPayload::AuthorityCancelled { .. } => {
            Value::Enum(5, "OrderCancelledByAuthority".to_string())
        }
        NormalizedPayload::MakerOrderFilled(_) => Value::Enum(6, "MakerOrderFilled".to_string()),
        NormalizedPayload::TakerOrderFilled(_) => Value::Enum(7, "TakerOrderFilled".to_string()),
        NormalizedPayload::ClearingOrder { .. } => Value::Enum(8, "ClearingOrder".to_string()),
        NormalizedPayload::OrderPostFailed { .. } => Value::Enum(9, "OrderPostFailed".to_string()),
        NormalizedPayload::UnableToCancelOrder { .. } => {
            Value::Enum(10, "UnableToCancelOrder".to_string())
        }
        NormalizedPayload::MakerOrderSettlementFailed { .. } => {
            Value::Enum(11, "MakerOrderSettlementFailed".to_string())
        }
        NormalizedPayload::OrderBatchCompleted(_) => {
            Value::Enum(12, "OrderBatchCompleted".to_string())
        }
        NormalizedPayload::PositionClosed(_) => Value::Enum(13, "PositionClosed".to_string()),
    }
}

/// The payload as its schema union member. The member's index is the one
/// replay reads back through [`PayloadKind`], so the two must agree.
pub(super) fn payload_avro(payload: &NormalizedPayload, market: &MarketConfig) -> Result<Value> {
    let value = payload_union(payload, market)?;
    let expected = PayloadKind::of(payload).union_index();
    match &value {
        Value::Union(index, _) if *index as usize == expected => Ok(value),
        other => bail!("Perpl payload {other:?} is not union member {expected}"),
    }
}

fn payload_union(payload: &NormalizedPayload, market: &MarketConfig) -> Result<Value> {
    match payload {
        NormalizedPayload::OrderExpired {
            account_id,
            order_id,
        } => Ok(Value::Union(
            13,
            Box::new(Value::Record(vec![
                ("accountId".to_string(), Value::Long(*account_id as i64)),
                ("orderId".to_string(), Value::Long(*order_id as i64)),
            ])),
        )),
        NormalizedPayload::OrderRequest(request) => {
            let mut fields = vec![
                (
                    "accountId".to_string(),
                    Value::Long(request.account_id as i64),
                ),
                (
                    "orderDescId".to_string(),
                    Value::Long(request.order_desc_id as i64),
                ),
                ("orderId".to_string(), Value::Long(request.order_id as i64)),
                (
                    "orderType".to_string(),
                    request.order_type.request_avro_enum(),
                ),
                (
                    "side".to_string(),
                    request
                        .order_type
                        .side()
                        .map(|side| Value::Union(1, Box::new(side.avro_enum())))
                        .unwrap_or_else(|| Value::Union(0, Box::new(Value::Null))),
                ),
            ];
            push_raw_scaled(
                &mut fields,
                "priceRaw",
                "price",
                &request.price_pns,
                market.price_decimals,
            );
            push_raw_scaled(
                &mut fields,
                "lotRaw",
                "lot",
                &request.lot_lns,
                market.size_decimals,
            );
            fields.extend(vec![
                optional_u64_field("expiryBlock", request.expiry_block),
                ("postOnly".to_string(), Value::Boolean(request.post_only)),
                (
                    "fillOrKill".to_string(),
                    Value::Boolean(request.fill_or_kill),
                ),
                (
                    "immediateOrCancel".to_string(),
                    Value::Boolean(request.immediate_or_cancel),
                ),
                (
                    "maxMatches".to_string(),
                    Value::Long(request.max_matches as i64),
                ),
                (
                    "leverageHdths".to_string(),
                    Value::Long(request.leverage_hdths as i64),
                ),
                optional_u64_field("lastExecutionBlock", request.last_execution_block),
                (
                    "amountCNSRaw".to_string(),
                    decimal_value_from_bigint(&request.amount_cns),
                ),
                (
                    "maxNegPnlCollatBPS".to_string(),
                    Value::Long(request.max_neg_pnl_collat_bps as i64),
                ),
                ("gasLeft".to_string(), Value::Long(request.gas_left as i64)),
            ]);
            Ok(Value::Union(0, Box::new(Value::Record(fields))))
        }
        NormalizedPayload::OrderPlaced(order) => Ok(Value::Union(
            1,
            Box::new(Value::Record(order_payload_fields(order, market, true))),
        )),
        NormalizedPayload::OrderChanged(order) => Ok(Value::Union(
            2,
            Box::new(Value::Record(order_payload_fields(order, market, false))),
        )),
        NormalizedPayload::OrderCancelled {
            order_id,
            account_id,
            locked_balance_cns,
            amount_cns,
            balance_cns,
        } => Ok(Value::Union(
            3,
            Box::new(Value::Record(vec![
                ("orderId".to_string(), Value::Long(*order_id as i64)),
                ("accountId".to_string(), Value::Long(*account_id as i64)),
                (
                    "lockedBalanceCNSRaw".to_string(),
                    decimal_value_from_biguint(locked_balance_cns),
                ),
                (
                    "amountCNSRaw".to_string(),
                    decimal_value_from_bigint(amount_cns),
                ),
                (
                    "balanceCNSRaw".to_string(),
                    decimal_value_from_biguint(balance_cns),
                ),
            ])),
        )),
        NormalizedPayload::AuthorityCancelled {
            authority,
            account_id,
            order_id,
            locked_balance_cns,
        } => Ok(Value::Union(
            4,
            Box::new(Value::Record(vec![
                (
                    "authority".to_string(),
                    match authority {
                        CancelAuthority::Admin => Value::Enum(0, "Admin".to_string()),
                        CancelAuthority::Liquidator => Value::Enum(1, "Liquidator".to_string()),
                    },
                ),
                ("accountId".to_string(), Value::Long(*account_id as i64)),
                ("orderId".to_string(), Value::Long(*order_id as i64)),
                (
                    "lockedBalanceCNSRaw".to_string(),
                    decimal_value_from_biguint(locked_balance_cns),
                ),
            ])),
        )),
        NormalizedPayload::MakerOrderFilled(fill) => {
            let mut fields = vec![
                ("accountId".to_string(), Value::Long(fill.account_id as i64)),
                ("orderId".to_string(), Value::Long(fill.order_id as i64)),
            ];
            push_raw_scaled(
                &mut fields,
                "priceRaw",
                "price",
                &fill.price_raw,
                market.price_decimals,
            );
            push_raw_scaled(
                &mut fields,
                "filledLotRaw",
                "filledLot",
                &fill.filled_lot_raw,
                market.size_decimals,
            );
            fields.extend(vec![
                (
                    "feeCNSRaw".to_string(),
                    decimal_value_from_biguint(&fill.fee_cns),
                ),
                (
                    "lockedBalanceCNSRaw".to_string(),
                    decimal_value_from_biguint(&fill.locked_balance_cns),
                ),
                (
                    "amountCNSRaw".to_string(),
                    decimal_value_from_bigint(&fill.amount_cns),
                ),
                (
                    "balanceCNSRaw".to_string(),
                    decimal_value_from_biguint(&fill.balance_cns),
                ),
                (
                    "remainingLotRaw".to_string(),
                    optional_biguint_decimal(&fill.remaining_lot_raw),
                ),
            ]);
            Ok(Value::Union(5, Box::new(Value::Record(fields))))
        }
        NormalizedPayload::TakerOrderFilled(fill) => Ok(Value::Union(
            6,
            Box::new(Value::Record(vec![
                (
                    "entryPriceRaw".to_string(),
                    decimal_value_from_biguint(&fill.entry_price_pns),
                ),
                (
                    "collateralPriceRaw".to_string(),
                    decimal_value_from_biguint(&fill.collateral_price_pns),
                ),
                (
                    "pnlPriceRaw".to_string(),
                    decimal_value_from_biguint(&fill.pnl_price_pns),
                ),
                (
                    "filledLotRaw".to_string(),
                    decimal_value_from_biguint(&fill.lot_lns),
                ),
                (
                    "filledLot".to_string(),
                    scaled_decimal_value(&fill.lot_lns, market.size_decimals),
                ),
                (
                    "feeCNSRaw".to_string(),
                    decimal_value_from_biguint(&fill.fee_cns),
                ),
                (
                    "amountCNSRaw".to_string(),
                    decimal_value_from_bigint(&fill.amount_cns),
                ),
                (
                    "balanceCNSRaw".to_string(),
                    decimal_value_from_biguint(&fill.balance_cns),
                ),
            ])),
        )),
        NormalizedPayload::ClearingOrder {
            reason,
            account_id,
            order_id,
            price_raw,
            remaining_lot_raw,
            locked_balance_cns,
            excessive_locked_balance_cns,
            recycler_account_id,
            recycler_amount_cns,
            recycler_balance_cns,
        } => Ok(Value::Union(
            7,
            Box::new(Value::Record(vec![
                (
                    "reason".to_string(),
                    Value::String(reason.label().to_string()),
                ),
                ("accountId".to_string(), Value::Long(*account_id as i64)),
                ("orderId".to_string(), Value::Long(*order_id as i64)),
                ("priceRaw".to_string(), optional_biguint_decimal(price_raw)),
                (
                    "remainingLotRaw".to_string(),
                    optional_biguint_decimal(remaining_lot_raw),
                ),
                (
                    "lockedBalanceCNSRaw".to_string(),
                    decimal_value_from_biguint(locked_balance_cns),
                ),
                (
                    "excessiveLockedBalanceCNSRaw".to_string(),
                    optional_biguint_decimal(excessive_locked_balance_cns),
                ),
                optional_u64_field("recyclerAccountId", *recycler_account_id),
                (
                    "recyclerAmountCNSRaw".to_string(),
                    optional_bigint_decimal(recycler_amount_cns),
                ),
                (
                    "recyclerBalanceCNSRaw".to_string(),
                    optional_biguint_decimal(recycler_balance_cns),
                ),
            ])),
        )),
        NormalizedPayload::OrderPostFailed {
            reason,
            order_id,
            account_id,
        } => Ok(Value::Union(
            8,
            Box::new(Value::Record(vec![
                ("reason".to_string(), Value::Long(*reason as i64)),
                ("orderId".to_string(), Value::Long(*order_id as i64)),
                ("accountId".to_string(), Value::Long(*account_id as i64)),
            ])),
        )),
        NormalizedPayload::UnableToCancelOrder {
            order_id,
            account_id,
        } => Ok(Value::Union(
            9,
            Box::new(Value::Record(vec![
                ("orderId".to_string(), Value::Long(*order_id as i64)),
                ("accountId".to_string(), Value::Long(*account_id as i64)),
            ])),
        )),
        NormalizedPayload::MakerOrderSettlementFailed {
            account_id,
            order_id,
            order_type,
            price_raw,
            lot_raw,
            reason,
        } => Ok(Value::Union(
            10,
            Box::new(Value::Record(vec![
                ("accountId".to_string(), Value::Long(*account_id as i64)),
                ("orderId".to_string(), Value::Long(*order_id as i64)),
                ("orderType".to_string(), Value::Long(*order_type as i64)),
                (
                    "priceRaw".to_string(),
                    decimal_value_from_biguint(price_raw),
                ),
                ("lotRaw".to_string(), decimal_value_from_biguint(lot_raw)),
                ("reason".to_string(), Value::Long(*reason as i64)),
            ])),
        )),
        NormalizedPayload::OrderBatchCompleted(completed) => Ok(Value::Union(
            11,
            Box::new(Value::Record(vec![(
                "gasLeft".to_string(),
                Value::Long(completed.gas_left as i64),
            )])),
        )),
        NormalizedPayload::PositionClosed(position) => Ok(Value::Union(
            12,
            Box::new(Value::Record(vec![
                ("perpId".to_string(), Value::Long(position.perp_id as i64)),
                (
                    "accountId".to_string(),
                    Value::Long(position.account_id as i64),
                ),
                (
                    "positionType".to_string(),
                    Value::Long(position.position_type as i64),
                ),
                (
                    "priceRaw".to_string(),
                    decimal_value_from_biguint(&position.price_pns),
                ),
                (
                    "deltaPnlCNSRaw".to_string(),
                    decimal_value_from_bigint(&position.delta_pnl_cns),
                ),
                (
                    "fundingCNSRaw".to_string(),
                    decimal_value_from_bigint(&position.funding_cns),
                ),
            ])),
        )),
    }
}

pub(super) fn order_payload_fields(
    order: &NormalizedOrder,
    market: &MarketConfig,
    include_amount: bool,
) -> Vec<(String, Value)> {
    let mut fields = vec![
        ("orderId".to_string(), Value::Long(order.order_id as i64)),
        (
            "accountId".to_string(),
            Value::Long(order.account_id as i64),
        ),
        ("side".to_string(), order.side.avro_enum()),
    ];
    push_raw_scaled(
        &mut fields,
        "priceRaw",
        "price",
        &order.price_raw,
        market.price_decimals,
    );
    push_raw_scaled(
        &mut fields,
        "lotRaw",
        "lot",
        &order.lot_raw,
        market.size_decimals,
    );
    fields.push(optional_u64_field("expiryBlock", order.expiry_block));
    if include_amount {
        fields.push((
            "lockedBalanceCNSRaw".to_string(),
            decimal_value_from_biguint(
                order
                    .locked_balance_cns
                    .as_ref()
                    .unwrap_or(&BigUint::zero()),
            ),
        ));
        fields.push((
            "amountCNSRaw".to_string(),
            decimal_value_from_bigint(order.amount_cns.as_ref().unwrap_or(&BigInt::zero())),
        ));
        fields.push((
            "balanceCNSRaw".to_string(),
            decimal_value_from_biguint(order.balance_cns.as_ref().unwrap_or(&BigUint::zero())),
        ));
    } else {
        fields.push((
            "lockedBalanceCNSRaw".to_string(),
            decimal_value_from_biguint(
                order
                    .locked_balance_cns
                    .as_ref()
                    .unwrap_or(&BigUint::zero()),
            ),
        ));
        fields.push((
            "balanceCNSRaw".to_string(),
            decimal_value_from_biguint(order.balance_cns.as_ref().unwrap_or(&BigUint::zero())),
        ));
    }
    fields
}

pub(super) fn build_snapshot_avro(
    snapshot_timestamp_ns: i64,
    snapshot_block_number: u64,
    market: &PerplMarketState,
    config: &MarketConfig,
) -> Result<Value> {
    let mut bids: Vec<&ActiveOrder> = market
        .orders
        .values()
        .filter(|order| order.side == BookSide::Buy)
        .collect();
    bids.sort_by(|left, right| {
        right
            .price_raw
            .cmp(&left.price_raw)
            .then_with(|| left.queue_sequence.cmp(&right.queue_sequence))
    });
    let mut asks: Vec<&ActiveOrder> = market
        .orders
        .values()
        .filter(|order| order.side == BookSide::Sell)
        .collect();
    asks.sort_by(|left, right| {
        left.price_raw
            .cmp(&right.price_raw)
            .then_with(|| left.queue_sequence.cmp(&right.queue_sequence))
    });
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
            market
                .last_position
                .as_ref()
                .map(|position| {
                    Value::Union(1, Box::new(Value::Long(position.block_number as i64)))
                })
                .unwrap_or_else(|| Value::Union(0, Box::new(Value::Null))),
        ),
        (
            "lastTransactionHash".to_string(),
            match &market.last_position {
                // A book recovered from a snapshot that recorded no hash has
                // nothing to write back. Refusing here would fail the first
                // snapshot after every such resume.
                Some(position) if !position.transaction_hash_hex.is_empty() => Value::Union(
                    1,
                    Box::new(Value::Fixed(
                        32,
                        parse_hash32(&position.transaction_hash_hex)?.to_vec(),
                    )),
                ),
                _ => Value::Union(0, Box::new(Value::Null)),
            },
        ),
        (
            "lastLogIndex".to_string(),
            market
                .last_position
                .as_ref()
                .map(|position| Value::Union(1, Box::new(Value::Long(position.log_index as i64))))
                .unwrap_or_else(|| Value::Union(0, Box::new(Value::Null))),
        ),
        (
            "bids".to_string(),
            Value::Array(
                bids.into_iter()
                    .map(|order| snapshot_order_value(order, &config))
                    .collect::<Result<Vec<_>>>()?,
            ),
        ),
        (
            "asks".to_string(),
            Value::Array(
                asks.into_iter()
                    .map(|order| snapshot_order_value(order, &config))
                    .collect::<Result<Vec<_>>>()?,
            ),
        ),
    ]))
}

pub(super) fn snapshot_order_value(order: &ActiveOrder, market: &MarketConfig) -> Result<Value> {
    let mut fields = vec![
        ("orderId".to_string(), Value::Long(order.order_id as i64)),
        (
            "accountId".to_string(),
            Value::Long(order.account_id as i64),
        ),
        (
            "orderType".to_string(),
            order.order_type.book_order_avro_enum(),
        ),
    ];
    push_raw_scaled(
        &mut fields,
        "priceRaw",
        "price",
        &order.price_raw,
        market.price_decimals,
    );
    push_raw_scaled(
        &mut fields,
        "lotRaw",
        "lot",
        &order.lot_raw,
        market.size_decimals,
    );
    fields.extend(vec![
        optional_u64_field("expiryBlock", order.expiry_block),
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

pub(super) fn push_raw_scaled(
    fields: &mut Vec<(String, Value)>,
    raw_name: &str,
    scaled_name: &str,
    raw: &BigUint,
    decimals: u32,
) {
    fields.push((raw_name.to_string(), decimal_value_from_biguint(raw)));
    fields.push((scaled_name.to_string(), scaled_decimal_value(raw, decimals)));
}

pub(super) fn scaled_decimal_value(raw: &BigUint, decimals: u32) -> Value {
    let scale = pow10_biguint(decimals);
    decimal_value_from_biguint(&round_to_scale_6(raw, &scale))
}

pub(super) fn scaled_biguint_to_f64(raw: &BigUint, decimals: u32) -> Result<f64> {
    let scale = pow10_biguint(decimals);
    if scale.is_zero() {
        bail!("decimal scale must be positive");
    }
    let numerator = raw
        .to_f64()
        .ok_or_else(|| anyhow!("decimal numerator does not fit in f64"))?;
    let denominator = scale
        .to_f64()
        .ok_or_else(|| anyhow!("decimal scale does not fit in f64"))?;
    Ok(numerator / denominator)
}

pub(super) fn perpl_order_id(account_id: u64, order_id: u64) -> String {
    format!("{account_id}:{order_id}")
}

pub(super) fn decimal_value_from_biguint(value: &BigUint) -> Value {
    decimal_value_from_bigint(&BigInt::from_biguint(Sign::Plus, value.clone()))
}

pub(super) fn decimal_value_from_bigint(value: &BigInt) -> Value {
    Value::Decimal(Decimal::from(value.to_signed_bytes_be()))
}

pub(super) fn optional_biguint_decimal(value: &Option<BigUint>) -> Value {
    value
        .as_ref()
        .map(|value| Value::Union(1, Box::new(decimal_value_from_biguint(value))))
        .unwrap_or_else(|| Value::Union(0, Box::new(Value::Null)))
}

pub(super) fn optional_bigint_decimal(value: &Option<BigInt>) -> Value {
    value
        .as_ref()
        .map(|value| Value::Union(1, Box::new(decimal_value_from_bigint(value))))
        .unwrap_or_else(|| Value::Union(0, Box::new(Value::Null)))
}

pub(super) fn optional_u64_field(name: &str, value: Option<u64>) -> (String, Value) {
    (
        name.to_string(),
        value
            .map(|value| Value::Union(1, Box::new(Value::Long(value as i64))))
            .unwrap_or_else(|| Value::Union(0, Box::new(Value::Null))),
    )
}

pub(super) fn round_to_scale_6(raw: &BigUint, scale: &BigUint) -> BigUint {
    let precision = BigUint::from(1_000_000u64);
    if scale.is_zero() {
        return raw * precision;
    }
    let half = scale >> 1usize;
    ((raw * &precision) + half) / scale
}
