use super::*;
use crate::onchain::BlockRef;

/// Decode one log into an event, or `None` when its topic carries nothing the
/// book reacts to. The block supplies the timestamp, so no RPC is needed.
pub(super) fn decoded_event(
    raw: &RpcLog,
    trading_address: Address20,
    configs: &[MarketConfig],
    block: &BlockRef,
) -> Result<Option<DecodedEvent>> {
    let contract_address = parse_address(
        raw.address
            .as_deref()
            .ok_or_else(|| anyhow!("Drake log is missing address"))?,
    )?;
    let contract_kind = if contract_address == trading_address {
        ContractKind::Trading
    } else if configs
        .iter()
        .any(|config| config.order_book_address == contract_address)
    {
        ContractKind::OrderBook
    } else {
        bail!(
            "received Drake log for unconfigured contract {}",
            address_hex(&contract_address)
        );
    };
    let topic0 = raw
        .topics
        .first()
        .map(|topic| topic.to_ascii_lowercase())
        .ok_or_else(|| anyhow!("Drake log missing topic0"))?;
    let words = abi_words(&raw.data)?;
    let Some(payload) = decode_payload(contract_kind, &topic0, &raw.topics, &words)? else {
        return Ok(None);
    };
    // The log's own timestamp when the node sends one, else the block's.
    let timestamp_ns = match raw.block_timestamp.as_deref() {
        Some(block_timestamp) => hex_seconds_to_ns(block_timestamp)?,
        None => block.timestamp_ns,
    };
    Ok(Some(DecodedEvent {
        contract_kind,
        contract_address,
        block_number: parse_hex_u64(&raw.block_number)?,
        transaction_index: parse_hex_u64(&raw.transaction_index)?,
        log_index: parse_hex_u64(&raw.log_index)?,
        timestamp_ns,
        transaction_hash: parse_hash32(&raw.transaction_hash)?,
        payload,
    }))
}

pub(super) fn decode_payload(
    contract_kind: ContractKind,
    topic0: &str,
    topics: &[String],
    words: &[Vec<u8>],
) -> Result<Option<EventPayload>> {
    match contract_kind {
        ContractKind::Trading => decode_trading_payload(topic0, topics, words),
        ContractKind::OrderBook => decode_orderbook_payload(topic0, topics, words),
    }
}

fn decode_trading_payload(
    topic0: &str,
    topics: &[String],
    words: &[Vec<u8>],
) -> Result<Option<EventPayload>> {
    match topic0 {
        LIMIT_ORDER_CREATED_TOPIC0 => {
            ensure_words(words, 5, "LimitOrderCreated")?;
            Ok(Some(EventPayload::LimitOrderCreated(LimitOrderCreated {
                portfolio: topic_to_address(topics, 1, "LimitOrderCreated")?,
                order_id: topic_to_u64(topics, 2, "LimitOrderCreated")?,
                inst_id: topic_to_u64(topics, 3, "LimitOrderCreated")?,
                side: Side::parse(word_to_u64(&words[0])?),
                total_size_raw: word_to_biguint(&words[1])?,
                posted_size_raw: word_to_biguint(&words[2])?,
                limit_price_raw: word_to_biguint(&words[3])?,
                reduce_only: word_to_bool(&words[4])?,
            })))
        }
        LIMIT_ORDER_MODIFIED_TOPIC0 => {
            ensure_words(words, 2, "LimitOrderModified")?;
            Ok(Some(EventPayload::LimitOrderModified(LimitOrderModified {
                order_id: topic_to_u64(topics, 1, "LimitOrderModified")?,
                new_remaining_size_raw: word_to_biguint(&words[0])?,
                new_limit_price_raw: word_to_biguint(&words[1])?,
            })))
        }
        ORDER_CANCELLED_TOPIC0 => Ok(Some(EventPayload::OrderCancelled(OrderCancelled {
            order_id: topic_to_u64(topics, 1, "OrderCancelled")?,
        }))),
        TAKER_ORDER_EXECUTED_TOPIC0 => {
            ensure_words(words, 5, "TakerOrderExecuted")?;
            Ok(Some(EventPayload::TakerOrderExecuted(TakerOrderExecuted {
                order_id: topic_to_u64(topics, 1, "TakerOrderExecuted")?,
                portfolio: topic_to_address(topics, 2, "TakerOrderExecuted")?,
                inst_id: topic_to_u64(topics, 3, "TakerOrderExecuted")?,
                side: Side::parse(word_to_u64(&words[0])?),
                order_kind: word_to_u64(&words[1])?,
                execution_price_raw: word_to_biguint(&words[2])?,
                orderbook_volume_raw: word_to_biguint(&words[3])?,
                vault_volume_raw: word_to_biguint(&words[4])?,
            })))
        }
        TRIGGER_ORDER_CREATED_TOPIC0 => {
            ensure_words(words, 6, "TriggerOrderCreated")?;
            Ok(Some(EventPayload::TriggerOrderCreated(
                TriggerOrderCreated {
                    portfolio: topic_to_address(topics, 1, "TriggerOrderCreated")?,
                    order_id: topic_to_u64(topics, 2, "TriggerOrderCreated")?,
                    inst_id: topic_to_u64(topics, 3, "TriggerOrderCreated")?,
                    trigger_kind: word_to_u64(&words[0])?,
                    side: Side::parse(word_to_u64(&words[1])?),
                    size_raw: word_to_biguint(&words[2])?,
                    stop_loss_trigger_price_raw: word_to_biguint(&words[3])?,
                    take_profit_trigger_price_raw: word_to_biguint(&words[4])?,
                    reduce_only: word_to_bool(&words[5])?,
                },
            )))
        }
        _ => Ok(None),
    }
}

fn decode_orderbook_payload(
    topic0: &str,
    topics: &[String],
    words: &[Vec<u8>],
) -> Result<Option<EventPayload>> {
    match topic0 {
        MAKER_ORDER_MATCHED_TOPIC0 => {
            ensure_words(words, 4, "MakerOrderMatched")?;
            Ok(Some(EventPayload::MakerOrderMatched(MakerOrderMatched {
                order_id: topic_to_u64(topics, 1, "MakerOrderMatched")?,
                portfolio: topic_to_address(topics, 2, "MakerOrderMatched")?,
                taker_portfolio: topic_to_address(topics, 3, "MakerOrderMatched")?,
                inst_id: word_to_u64(&words[0])?,
                order_side: Side::parse(word_to_u64(&words[1])?),
                size_raw: word_to_biguint(&words[2])?,
                price_raw: word_to_biguint(&words[3])?,
            })))
        }
        ORDER_REJECTED_AND_REMOVED_TOPIC0 => Ok(Some(EventPayload::OrderRejectedAndRemoved(
            OrderRejectedAndRemoved {
                order_id: topic_to_u64(topics, 1, "OrderRejectedAndRemoved")?,
            },
        ))),
        ORDER_STATE_CHANGED_TOPIC0 => {
            Ok(Some(EventPayload::OrderStateChanged(OrderStateChanged {
                order_id: topic_to_u64(topics, 1, "OrderStateChanged")?,
                new_state: topic_to_u64(topics, 2, "OrderStateChanged")?,
            })))
        }
        ORDER_SKIPPED_TOPIC0 => Ok(Some(EventPayload::OrderSkipped(OrderSkipped {
            order_id: topic_to_u64(topics, 1, "OrderSkipped")?,
            revert_reason: decode_dynamic_bytes(words, 0, "OrderSkipped")?,
        }))),
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn topic(value: u64) -> String {
        format!("0x{value:064x}")
    }

    fn address_topic(value: &str) -> String {
        format!("0x{:0>64}", value.trim_start_matches("0x"))
    }

    fn data(words: &[u64]) -> Vec<Vec<u8>> {
        words
            .iter()
            .map(|value| {
                let mut out = vec![0u8; 32];
                out[24..32].copy_from_slice(&value.to_be_bytes());
                out
            })
            .collect()
    }

    #[test]
    fn decodes_limit_order_created_indexed_fields() {
        let topics = vec![
            LIMIT_ORDER_CREATED_TOPIC0.to_string(),
            address_topic("1111111111111111111111111111111111111111"),
            topic(42),
            topic(7),
        ];
        let payload = decode_payload(
            ContractKind::Trading,
            LIMIT_ORDER_CREATED_TOPIC0,
            &topics,
            &data(&[1, 100, 80, 12345, 1]),
        )
        .unwrap()
        .unwrap();
        let EventPayload::LimitOrderCreated(event) = payload else {
            panic!("unexpected payload");
        };
        assert_eq!(event.order_id, 42);
        assert_eq!(event.inst_id, 7);
        assert_eq!(event.side, Side::Buy);
        assert!(event.reduce_only);
        assert_eq!(event.posted_size_raw, BigUint::from(80u64));
    }

    #[test]
    fn decodes_maker_order_matched_indexed_fields() {
        let topics = vec![
            MAKER_ORDER_MATCHED_TOPIC0.to_string(),
            topic(42),
            address_topic("1111111111111111111111111111111111111111"),
            address_topic("2222222222222222222222222222222222222222"),
        ];
        let payload = decode_payload(
            ContractKind::OrderBook,
            MAKER_ORDER_MATCHED_TOPIC0,
            &topics,
            &data(&[7, 2, 10, 12345]),
        )
        .unwrap()
        .unwrap();
        let EventPayload::MakerOrderMatched(event) = payload else {
            panic!("unexpected payload");
        };
        assert_eq!(event.order_id, 42);
        assert_eq!(event.inst_id, 7);
        assert_eq!(event.order_side, Side::Sell);
        assert_eq!(event.size_raw, BigUint::from(10u64));
    }

    #[test]
    fn decodes_order_cancelled_and_state_changed_examples() {
        let cancelled_topics = vec![ORDER_CANCELLED_TOPIC0.to_string(), topic(39)];
        let cancelled = decode_payload(
            ContractKind::Trading,
            ORDER_CANCELLED_TOPIC0,
            &cancelled_topics,
            &[],
        )
        .unwrap()
        .unwrap();
        let EventPayload::OrderCancelled(cancelled) = cancelled else {
            panic!("unexpected payload");
        };
        assert_eq!(cancelled.order_id, 39);

        let state_topics = vec![ORDER_STATE_CHANGED_TOPIC0.to_string(), topic(39), topic(3)];
        let state = decode_payload(
            ContractKind::OrderBook,
            ORDER_STATE_CHANGED_TOPIC0,
            &state_topics,
            &[],
        )
        .unwrap()
        .unwrap();
        let EventPayload::OrderStateChanged(state) = state else {
            panic!("unexpected payload");
        };
        assert_eq!(state.order_id, 39);
        assert_eq!(state.new_state, 3);
    }

    #[test]
    fn decodes_taker_sell_close_examples() {
        let topics = vec![
            TAKER_ORDER_EXECUTED_TOPIC0.to_string(),
            topic(0),
            address_topic("075610eb370c1da4f483aa80102e4fdcf1d0b73b"),
            topic(4),
        ];
        let payload = decode_payload(
            ContractKind::Trading,
            TAKER_ORDER_EXECUTED_TOPIC0,
            &topics,
            &data(&[2, 1, 5_831_680, 0, 900_000]),
        )
        .unwrap()
        .unwrap();
        let EventPayload::TakerOrderExecuted(event) = payload else {
            panic!("unexpected payload");
        };
        assert_eq!(event.order_id, 0);
        assert_eq!(event.inst_id, 4);
        assert_eq!(event.side, Side::Sell);
        assert_eq!(event.execution_price_raw, BigUint::from(5_831_680u64));
        assert_eq!(event.orderbook_volume_raw, BigUint::from(0u64));
        assert_eq!(event.vault_volume_raw, BigUint::from(900_000u64));
    }

    #[test]
    fn decodes_btc_sell_limit_example() {
        let topics = vec![
            LIMIT_ORDER_CREATED_TOPIC0.to_string(),
            address_topic("075610eb370c1da4f483aa80102e4fdcf1d0b73b"),
            topic(40),
            topic(1),
        ];
        let payload = decode_payload(
            ContractKind::Trading,
            LIMIT_ORDER_CREATED_TOPIC0,
            &topics,
            &data(&[2, 10, 10, 70_000_000_000, 0]),
        )
        .unwrap()
        .unwrap();
        let EventPayload::LimitOrderCreated(event) = payload else {
            panic!("unexpected payload");
        };
        assert_eq!(event.order_id, 40);
        assert_eq!(event.inst_id, 1);
        assert_eq!(event.side, Side::Sell);
        assert_eq!(event.posted_size_raw, BigUint::from(10u64));
        assert_eq!(event.limit_price_raw, BigUint::from(70_000_000_000u64));
        assert!(!event.reduce_only);
    }
}
