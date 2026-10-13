use super::*;

pub(super) fn decode_payload(topic0: &str, words: &[Vec<u8>]) -> Result<Option<RawPayload>> {
    match topic0 {
        ORDER_REQUEST_TOPIC0 | ORDER_REQUEST_V2_TOPIC0 => {
            if topic0 == ORDER_REQUEST_V2_TOPIC0 {
                validate_request_extension(words)?;
            }
            ensure_words(words, 17, "OrderRequest")?;
            Ok(Some(RawPayload::OrderRequest(OrderRequest {
                perp_id: word_to_u64(&words[0])?,
                account_id: word_to_u64(&words[1])?,
                order_desc_id: word_to_u64(&words[2])?,
                order_id: word_to_u64(&words[3])?,
                order_type: OrderType::parse(word_to_u64(&words[4])?),
                price_pns: word_to_biguint(&words[5])?,
                lot_lns: word_to_biguint(&words[6])?,
                expiry_block: nonzero_word_to_u64(&words[7])?,
                post_only: word_to_bool(&words[8])?,
                fill_or_kill: word_to_bool(&words[9])?,
                immediate_or_cancel: word_to_bool(&words[10])?,
                max_matches: word_to_u64(&words[11])?,
                leverage_hdths: word_to_u64(&words[12])?,
                last_execution_block: nonzero_word_to_u64(&words[13])?,
                amount_cns: BigInt::from_biguint(Sign::Plus, word_to_biguint(&words[14])?),
                max_neg_pnl_collat_bps: word_to_u64(&words[15])?,
                gas_left: word_to_u64(&words[16])?,
            })))
        }
        ORDER_PLACED_TOPIC0 => {
            ensure_words(words, 5, "OrderPlaced")?;
            Ok(Some(RawPayload::OrderPlaced(OrderPlaced {
                order_id: word_to_u64(&words[0])?,
                lot_lns: word_to_biguint(&words[1])?,
                locked_balance_cns: word_to_biguint(&words[2])?,
                amount_cns: word_to_bigint(&words[3])?,
                balance_cns: word_to_biguint(&words[4])?,
            })))
        }
        ORDER_CHANGED_TOPIC0 => {
            ensure_words(words, 6, "OrderChanged")?;
            Ok(Some(RawPayload::OrderChanged(OrderChanged {
                order_id: word_to_u64(&words[0])?,
                price_pns: word_to_biguint(&words[1])?,
                lot_lns: word_to_biguint(&words[2])?,
                expiry_block: nonzero_word_to_u64(&words[3])?,
                locked_balance_cns: word_to_biguint(&words[4])?,
                balance_cns: word_to_biguint(&words[5])?,
            })))
        }
        ORDER_CANCELLED_TOPIC0 => {
            ensure_words(words, 3, "OrderCancelled")?;
            Ok(Some(RawPayload::OrderCancelled(OrderCancelled {
                locked_balance_cns: word_to_biguint(&words[0])?,
                amount_cns: word_to_bigint(&words[1])?,
                balance_cns: word_to_biguint(&words[2])?,
            })))
        }
        ORDER_CANCELLED_BY_ADMIN_TOPIC0 | ORDER_CANCELLED_BY_LIQUIDATOR_TOPIC0 => {
            ensure_words(words, 4, "OrderCancelledByAuthority")?;
            Ok(Some(RawPayload::AuthorityCancelled(AuthorityCancelled {
                authority: if topic0 == ORDER_CANCELLED_BY_ADMIN_TOPIC0 {
                    CancelAuthority::Admin
                } else {
                    CancelAuthority::Liquidator
                },
                perp_id: word_to_u64(&words[0])?,
                account_id: word_to_u64(&words[1])?,
                order_id: word_to_u64(&words[2])?,
                locked_balance_cns: word_to_biguint(&words[3])?,
            })))
        }
        ORDER_BATCH_COMPLETED_TOPIC0 => {
            ensure_words(words, 1, "OrderBatchCompleted")?;
            Ok(Some(RawPayload::OrderBatchCompleted(OrderBatchCompleted {
                gas_left: word_to_u64(&words[0])?,
            })))
        }
        MAKER_ORDER_FILLED_TOPIC0 | MAKER_ORDER_FILLED_V2_TOPIC0 => {
            if topic0 == MAKER_ORDER_FILLED_V2_TOPIC0 {
                ensure_words(words, 11, "MakerOrderFilledV2")?;
            }
            ensure_words(words, 9, "MakerOrderFilled")?;
            Ok(Some(RawPayload::MakerOrderFilled(MakerOrderFilled {
                perp_id: word_to_u64(&words[0])?,
                account_id: word_to_u64(&words[1])?,
                order_id: word_to_u64(&words[2])?,
                price_pns: word_to_biguint(&words[3])?,
                lot_lns: word_to_biguint(&words[4])?,
                fee_cns: word_to_biguint(&words[5])?,
                locked_balance_cns: word_to_biguint(&words[6])?,
                amount_cns: word_to_bigint(&words[7])?,
                balance_cns: word_to_biguint(&words[8])?,
            })))
        }
        TAKER_ORDER_FILLED_TOPIC0 | TAKER_ORDER_FILLED_V2_TOPIC0 => {
            if topic0 == TAKER_ORDER_FILLED_V2_TOPIC0 {
                ensure_words(words, 9, "TakerOrderFilledV2")?;
            }
            ensure_words(words, 7, "TakerOrderFilled")?;
            Ok(Some(RawPayload::TakerOrderFilled(TakerOrderFilled {
                entry_price_pns: word_to_biguint(&words[0])?,
                collateral_price_pns: word_to_biguint(&words[1])?,
                pnl_price_pns: word_to_biguint(&words[2])?,
                lot_lns: word_to_biguint(&words[3])?,
                fee_cns: word_to_biguint(&words[4])?,
                amount_cns: word_to_bigint(&words[5])?,
                balance_cns: word_to_biguint(&words[6])?,
            })))
        }
        CLEARING_EXPIRED_ORDER_TOPIC0
        | CLEARING_FROZEN_ACCOUNT_ORDER_TOPIC0
        | CLEARING_INVALID_CLOSE_ORDER_TOPIC0
        | CLEARING_SELF_MATCHING_ORDER_TOPIC0 => {
            ensure_words(words, 7, "ClearingOrder")?;
            Ok(Some(RawPayload::ClearingOrder(ClearingOrder {
                reason: clearing_reason(topic0)?,
                perp_id: word_to_u64(&words[0])?,
                account_id: word_to_u64(&words[1])?,
                order_id: word_to_u64(&words[2])?,
                price_pns: None,
                remaining_lot_lns: None,
                locked_balance_cns: word_to_biguint(&words[3])?,
                excessive_locked_balance_cns: None,
                recycler_account_id: None,
                recycler_amount_cns: None,
                recycler_balance_cns: None,
            })))
        }
        CLEARING_REMAINING_LOCK_TOPIC0 => {
            ensure_words(words, 10, "ClearingRemainingOrderLockBeyondBalance")?;
            Ok(Some(RawPayload::ClearingOrder(ClearingOrder {
                reason: ClearingReason::RemainingLockBeyondBalance,
                perp_id: word_to_u64(&words[0])?,
                account_id: word_to_u64(&words[1])?,
                order_id: word_to_u64(&words[2])?,
                price_pns: Some(word_to_biguint(&words[3])?),
                remaining_lot_lns: Some(word_to_biguint(&words[4])?),
                locked_balance_cns: word_to_biguint(&words[5])?,
                excessive_locked_balance_cns: Some(word_to_biguint(&words[6])?),
                recycler_account_id: Some(word_to_u64(&words[7])?),
                recycler_amount_cns: Some(word_to_bigint(&words[8])?),
                recycler_balance_cns: Some(word_to_biguint(&words[9])?),
            })))
        }
        ORDER_POST_FAILED_TOPIC0 => {
            ensure_words(words, 1, "OrderPostFailed")?;
            Ok(Some(RawPayload::OrderPostFailed(OrderPostFailed {
                reason: word_to_u64(&words[0])?,
            })))
        }
        UNABLE_TO_CANCEL_ORDER_TOPIC0 => {
            ensure_words(words, 2, "UnableToCancelOrder")?;
            Ok(Some(RawPayload::UnableToCancelOrder(UnableToCancelOrder {
                perp_id: word_to_u64(&words[0])?,
                order_id: word_to_u64(&words[1])?,
            })))
        }
        MAKER_ORDER_SETTLEMENT_FAILED_TOPIC0 => {
            ensure_words(words, 12, "MakerOrderSettlementFailed")?;
            Ok(Some(RawPayload::MakerOrderSettlementFailed(
                MakerOrderSettlementFailed {
                    perp_id: word_to_u64(&words[0])?,
                    account_id: word_to_u64(&words[1])?,
                    order_id: word_to_u64(&words[2])?,
                    order_type: word_to_u64(&words[3])?,
                    price_pns: word_to_biguint(&words[4])?,
                    lot_lns: word_to_biguint(&words[5])?,
                    reason: word_to_u64(&words[7])?,
                },
            )))
        }
        POSITION_CLOSED_TOPIC0 => {
            ensure_words(words, 6, "PositionClosed")?;
            Ok(Some(RawPayload::PositionClosed(PositionClosed {
                perp_id: word_to_u64(&words[0])?,
                account_id: word_to_u64(&words[1])?,
                position_type: word_to_u64(&words[2])?,
                price_pns: word_to_biguint(&words[3])?,
                delta_pnl_cns: word_to_bigint(&words[4])?,
                funding_cns: word_to_bigint(&words[5])?,
            })))
        }
        _ => Ok(None),
    }
}

// V2 keeps the V1 book fields and appends builder attribution. Validate the
// dynamic request extension even though builder fees are not book quantities.
fn validate_request_extension(words: &[Vec<u8>]) -> Result<()> {
    ensure_words(words, 19, "OrderRequestV2")?;
    let offset = word_to_u64(&words[17])?;
    if offset != 18 * 32 {
        bail!("invalid OrderRequestV2 extension offset {offset}");
    }
    let length = word_to_u64(&words[18])?;
    if length > ((words.len() - 19) as u64) * 32 {
        bail!("truncated OrderRequestV2 extension");
    }
    Ok(())
}

/// Decode one instance log into an event, using the block's timestamp. The
/// engine hands blocks over whole, so unlike the standalone writer this never
/// needs a second RPC call for a missing `blockTimestamp`. `None` for a log
/// whose topic Perpl does not model.
pub(super) fn decoded_event(raw: &RpcLog, block_timestamp_ns: i64) -> Result<Option<DecodedEvent>> {
    let timestamp_ns = match raw.block_timestamp.as_deref() {
        Some(block_timestamp) => hex_seconds_to_ns(block_timestamp)?,
        None => block_timestamp_ns,
    };
    let topic0 = raw
        .topics
        .first()
        .map(|topic| topic.to_ascii_lowercase())
        .ok_or_else(|| anyhow!("Perpl log missing topic0"))?;
    let words = abi_words(&raw.data)?;
    let Some(payload) = decode_payload(&topic0, &words)? else {
        return Ok(None);
    };
    Ok(Some(DecodedEvent {
        block_number: parse_hex_u64(&raw.block_number)?,
        transaction_index: parse_hex_u64(&raw.transaction_index)?,
        log_index: parse_hex_u64(&raw.log_index)?,
        timestamp_ns,
        transaction_hash: parse_hash32(&raw.transaction_hash)?,
        payload,
    }))
}
