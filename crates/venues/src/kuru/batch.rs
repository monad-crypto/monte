//! Kuru `batchUpdate`: one side's cancels and post-only limit orders in one
//! transaction.
//!
//! `batchUpdate` cancels first, then places, atomically. An already-filled
//! order is skipped and logged as id `0` in `OrdersCanceled`. A cancel of a
//! missing order, or a post-only order that would cross, reverts the whole
//! transaction. Rolled-back cancels trigger standalone cancellation recovery
//! before the strategy may place new limit orders on that side.

use super::*;
use algo_mm_execution::{CANCEL_BATCH_ROLLBACK_REASON, ORDER_ALREADY_FILLED_REASON};

const BATCH_UPDATE_SIGNATURE: &str =
    "batchUpdate(uint32[],uint96[],uint32[],uint96[],uint40[],bool)";

// About 30% above `eth_estimateGas` on MON/USDC (148k base, 53k per cancel,
// 162k per new price level). Monad charges the gas limit, not gas used.
const BATCH_BASE_GAS: u64 = 200_000;
const BATCH_CANCEL_GAS: u64 = 75_000;
const BATCH_SUBMIT_GAS: u64 = 210_000;

type Batch = (Vec<KuruCancelOrderRequest>, Vec<KuruLimitOrderRequest>);

/// A cancel or a post-only GTC limit: requests that never trade on arrival.
pub(super) fn can_batch(request: &OrderRequest) -> bool {
    match request {
        OrderRequest::Cancel(_) => true,
        OrderRequest::Submit(submit) => {
            submit.order_type == OrderType::Limit
                && submit.time_in_force == TimeInForce::Gtc
                && submit.post_only
        }
        // `KuruExecutionVenue::send_batch` splits replaces before batching.
        OrderRequest::Replace(_) => false,
    }
}

/// One side's requests as a batch: at least two, all `can_batch`, at least one
/// submit. Otherwise `None`, to send them one at a time. Cancel-only cycles, such
/// as shutdown, stay independent so one bad cancel cannot block the others.
pub(super) fn batchable(
    requests: &[OrderRequest],
    market: &KuruMarket,
) -> Result<Option<Batch>, KuruRequestError> {
    let has_submit = requests
        .iter()
        .any(|request| matches!(request, OrderRequest::Submit(_)));
    if requests.len() < 2 || !has_submit || !requests.iter().all(can_batch) {
        return Ok(None);
    }
    let (mut cancels, mut submits) = (Vec::new(), Vec::new());
    for request in requests {
        match request {
            OrderRequest::Cancel(cancel) => cancels.push(to_kuru_cancel_order(cancel, market)?),
            OrderRequest::Submit(submit) => submits.push(to_kuru_limit_order(submit, market)?),
            OrderRequest::Replace(_) => {} // excluded by `can_batch`
        }
    }
    Ok(Some((cancels, submits)))
}

/// Calldata, plus one pending leg per order in execution order: cancels, buys, sells.
pub(super) fn encode(
    cancels: &[KuruCancelOrderRequest],
    submits: &[KuruLimitOrderRequest],
    params: &KuruOrderBookParams,
) -> Result<(Vec<u8>, Vec<PendingKuruTransaction>), KuruClientError> {
    if submits.iter().any(|submit| !submit.post_only) {
        return Err(KuruClientError::new(
            "Kuru batchUpdate only places post-only orders",
        ));
    }
    let mut cancel_ids = Vec::new();
    let mut legs = Vec::new();
    for cancel in cancels {
        cancel_ids.push(u128::from(parse_kuru_order_id(&cancel.venue_order_id)?));
        legs.push(PendingKuruTransaction::cancel(
            cancel.internal_order_id.clone(),
        ));
    }
    let (mut buy_prices, mut buy_sizes, mut buy_legs) = (Vec::new(), Vec::new(), Vec::new());
    let (mut sell_prices, mut sell_sizes, mut sell_legs) = (Vec::new(), Vec::new(), Vec::new());
    for submit in submits {
        let price = scale_to_raw_u32("price", submit.price, u128::from(params.price_precision))?;
        let size = scale_to_raw_u128("size", submit.size, params.size_precision)?;
        ensure_u96("size", size)?;
        let leg =
            PendingKuruTransaction::submit_limit(submit.internal_order_id.clone(), submit.side);
        if submit.is_buy {
            buy_prices.push(u128::from(price));
            buy_sizes.push(size);
            buy_legs.push(leg);
        } else {
            sell_prices.push(u128::from(price));
            sell_sizes.push(size);
            sell_legs.push(leg);
        }
    }
    legs.extend(buy_legs);
    legs.extend(sell_legs);

    let arrays = [buy_prices, buy_sizes, sell_prices, sell_sizes, cancel_ids];
    let mut data = function_selector(BATCH_UPDATE_SIGNATURE).to_vec();
    let mut offset = 32 * (arrays.len() + 1);
    for array in &arrays {
        push_word_u128(&mut data, offset as u128);
        offset += 32 * (array.len() + 1);
    }
    push_word_bool(&mut data, true);
    for array in &arrays {
        push_word_u128(&mut data, array.len() as u128);
        for value in array {
            push_word_u128(&mut data, *value);
        }
    }
    Ok((data, legs))
}

pub(super) fn gas_limit(cancels: usize, submits: usize) -> u64 {
    BATCH_BASE_GAS + cancels as u64 * BATCH_CANCEL_GAS + submits as u64 * BATCH_SUBMIT_GAS
}

/// One event per leg; a reverted batch rejects every leg.
pub(super) fn events_from_receipt(
    legs: &[PendingKuruTransaction],
    receipt: &KuruTransactionReceipt,
) -> Vec<KuruOrderEvent> {
    let (timestamp, tx_hash) = (receipt.timestamp, receipt.tx_hash.clone());
    if !receipt.success {
        return legs
            .iter()
            .map(|leg| {
                let reason = if leg.action == KuruOnchainAction::Cancel {
                    CANCEL_BATCH_ROLLBACK_REASON
                } else {
                    revert::REVERTED_REASON
                };
                leg.rejected(timestamp, reason, tx_hash.clone())
            })
            .collect();
    }
    let canceled_ids = receipt
        .logs
        .iter()
        .find(|log| log_is(log, "OrdersCanceled(uint40[],address)"))
        .and_then(|log| orders_canceled_ids(&log.data));
    let mut created: Vec<(bool, u64)> = receipt
        .logs
        .iter()
        .filter(|log| log_is(log, "OrderCreated(uint40,address,uint96,uint32,bool)"))
        .filter_map(|log| order_created(&log.data))
        .collect();

    let mut cancel_index = 0;
    legs.iter()
        .map(|leg| {
            if leg.action == KuruOnchainAction::Cancel {
                let canceled = canceled_ids
                    .as_ref()
                    .is_none_or(|ids| ids.get(cancel_index).is_some_and(|id| *id != 0));
                cancel_index += 1;
                if canceled {
                    KuruOrderEvent::CancelAccepted {
                        timestamp,
                        internal_order_id: leg.internal_order_id.clone(),
                        transaction_hash: Some(tx_hash.clone()),
                        removed_quantity: None,
                    }
                } else {
                    // The fill arrives from market data against the old venue id.
                    leg.rejected(timestamp, ORDER_ALREADY_FILLED_REASON, tx_hash.clone())
                }
            } else {
                let is_buy = leg.side == Some(Side::Buy);
                match created
                    .iter()
                    .position(|(created_is_buy, _)| *created_is_buy == is_buy)
                {
                    Some(index) => KuruOrderEvent::Accepted {
                        timestamp,
                        internal_order_id: leg.internal_order_id.clone(),
                        venue_order_id: VenueOrderId::from(created.remove(index).1.to_string()),
                        transaction_hash: Some(tx_hash.clone()),
                    },
                    None => leg.rejected(
                        timestamp,
                        "transaction succeeded without OrderCreated event",
                        tx_hash.clone(),
                    ),
                }
            }
        })
        .collect()
}

fn log_is(log: &KuruTransactionLog, signature: &str) -> bool {
    log.topic0.eq_ignore_ascii_case(&event_topic_hex(signature))
}

/// `OrdersCanceled(uint40[] orderId, address owner)` data: offset, owner, array.
fn orders_canceled_ids(data: &[u8]) -> Option<Vec<u64>> {
    let words = abi_words_from_bytes(data).ok()?;
    let start = usize::try_from(word_to_u64(words.first()?)? / 32).ok()?;
    let len = usize::try_from(word_to_u64(words.get(start)?)?).ok()?;
    words
        .get(start + 1..start + 1 + len)?
        .iter()
        .map(|word| word_to_u64(word))
        .collect()
}

/// `OrderCreated(uint40 orderId, address owner, uint96 size, uint32 price, bool isBuy)`.
fn order_created(data: &[u8]) -> Option<(bool, u64)> {
    let words = abi_words_from_bytes(data).ok()?;
    Some((
        word_to_u64(words.get(4)?)? != 0,
        word_to_u64(words.first()?)?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use algo_mm_core::ActorId;

    const MARKET: &str = "0x065c9d28e428a0db40191a54d33d5b7c71a9c394";

    fn cancel(id: &str, venue_order_id: u64) -> KuruCancelOrderRequest {
        KuruCancelOrderRequest {
            timestamp: 1,
            internal_order_id: InternalOrderId::from(id),
            venue_order_id: VenueOrderId::from(venue_order_id.to_string()),
            instrument: InstrumentId::from("KURU.MONUSDC"),
            market_address: MARKET.to_owned(),
            side: Side::Buy,
            is_buy: true,
        }
    }

    fn limit(id: &str, side: Side, price: f64, size: f64) -> KuruLimitOrderRequest {
        KuruLimitOrderRequest {
            timestamp: 1,
            internal_order_id: InternalOrderId::from(id),
            instrument: InstrumentId::from("KURU.MONUSDC"),
            market_address: MARKET.to_owned(),
            side,
            is_buy: side == Side::Buy,
            price,
            size,
            post_only: true,
        }
    }

    #[test]
    fn encode_matches_reference_abi_encoding() {
        // Size precision 1e6 scales these sizes exactly.
        let params = KuruOrderBookParams::new(100_000_000, 1_000_000, 18, 6);
        let (data, legs) = encode(
            &[cancel("c1", 12345), cancel("c2", 67890)],
            &[
                limit("s1", Side::Sell, 0.05, 200.0),
                limit("b1", Side::Buy, 0.0238, 250.0),
            ],
            &params,
        )
        .unwrap();

        // eth_abi.encode(["uint32[]","uint96[]","uint32[]","uint96[]","uint40[]","bool"],
        //   [[2380000], [250000000], [5000000], [200000000], [12345, 67890], True])
        let expected = concat!(
            "5339c59f",
            "00000000000000000000000000000000000000000000000000000000000000c0",
            "0000000000000000000000000000000000000000000000000000000000000100",
            "0000000000000000000000000000000000000000000000000000000000000140",
            "0000000000000000000000000000000000000000000000000000000000000180",
            "00000000000000000000000000000000000000000000000000000000000001c0",
            "0000000000000000000000000000000000000000000000000000000000000001",
            "0000000000000000000000000000000000000000000000000000000000000001",
            "00000000000000000000000000000000000000000000000000000000002450e0",
            "0000000000000000000000000000000000000000000000000000000000000001",
            "000000000000000000000000000000000000000000000000000000000ee6b280",
            "0000000000000000000000000000000000000000000000000000000000000001",
            "00000000000000000000000000000000000000000000000000000000004c4b40",
            "0000000000000000000000000000000000000000000000000000000000000001",
            "000000000000000000000000000000000000000000000000000000000bebc200",
            "0000000000000000000000000000000000000000000000000000000000000002",
            "0000000000000000000000000000000000000000000000000000000000003039",
            "0000000000000000000000000000000000000000000000000000000000010932",
        );
        assert_eq!(hex::encode(&data), expected);
        let ids: Vec<&str> = legs
            .iter()
            .map(|leg| leg.internal_order_id.as_str())
            .collect();
        assert_eq!(ids, ["c1", "c2", "b1", "s1"]);
    }

    fn log(signature: &str, words: &[u128]) -> KuruTransactionLog {
        let mut data = Vec::new();
        for word in words {
            push_word_u128(&mut data, *word);
        }
        KuruTransactionLog {
            address: MARKET.to_owned(),
            topic0: event_topic_hex(signature),
            data,
            log_index: None,
        }
    }

    fn receipt(success: bool, logs: Vec<KuruTransactionLog>) -> KuruTransactionReceipt {
        KuruTransactionReceipt {
            tx_hash: "0xbatch".to_owned(),
            timestamp: 9,
            receipt_poll_start_ts: 8,
            chain_block_ts: None,
            success,
            logs,
            effective_gas_price: None,
        }
    }

    fn legs() -> Vec<PendingKuruTransaction> {
        vec![
            PendingKuruTransaction::cancel(InternalOrderId::from("c1")),
            PendingKuruTransaction::cancel(InternalOrderId::from("c2")),
            PendingKuruTransaction::submit_limit(InternalOrderId::from("b1"), Side::Buy),
            PendingKuruTransaction::submit_limit(InternalOrderId::from("s1"), Side::Sell),
        ]
    }

    #[test]
    fn receipt_maps_to_one_event_per_leg() {
        let created = "OrderCreated(uint40,address,uint96,uint32,bool)";
        let events = events_from_receipt(
            &legs(),
            &receipt(
                true,
                vec![
                    // Sell logged first: submits match by side, not position.
                    log(created, &[900, 0, 1, 1, 0]),
                    log(created, &[901, 0, 1, 1, 1]),
                    // Offset, owner, then [12345, 0]: c2 had already filled.
                    log("OrdersCanceled(uint40[],address)", &[64, 0, 2, 12345, 0]),
                ],
            ),
        );

        let summary: Vec<String> = events
            .iter()
            .map(|event| match event {
                KuruOrderEvent::CancelAccepted {
                    internal_order_id, ..
                } => {
                    format!("{internal_order_id} canceled")
                }
                KuruOrderEvent::CancelRejected {
                    internal_order_id,
                    reason,
                    ..
                } => {
                    format!("{internal_order_id} cancel rejected: {reason}")
                }
                KuruOrderEvent::Accepted {
                    internal_order_id,
                    venue_order_id,
                    ..
                } => {
                    format!("{internal_order_id} accepted as {venue_order_id}")
                }
                other => format!("{other:?}"),
            })
            .collect();
        assert_eq!(
            summary,
            [
                "c1 canceled",
                "c2 cancel rejected: order already filled",
                "b1 accepted as 901",
                "s1 accepted as 900",
            ]
        );
    }

    #[test]
    fn reverted_batch_rejects_every_leg() {
        let events = events_from_receipt(&legs(), &receipt(false, Vec::new()));

        assert!(
            matches!(&events[0], KuruOrderEvent::CancelRejected { reason, .. } if reason == CANCEL_BATCH_ROLLBACK_REASON)
        );
        assert!(matches!(&events[1], KuruOrderEvent::CancelRejected { .. }));
        assert!(
            matches!(&events[2], KuruOrderEvent::Rejected { reason, .. } if reason == "transaction reverted")
        );
        assert!(matches!(&events[3], KuruOrderEvent::Rejected { .. }));
    }

    #[test]
    fn only_cycles_of_cancels_and_post_only_limits_batch() {
        let market = KuruMarket::new("KURU.MONUSDC", MARKET);
        let submit = |post_only| {
            OrderRequest::Submit(SubmitOrderRequest {
                timestamp: 1,
                internal_order_id: InternalOrderId::from("new"),
                actor_id: ActorId::from("Quoter:q"),
                instrument: InstrumentId::from("KURU.MONUSDC"),
                side: Side::Sell,
                order_type: OrderType::Limit,
                time_in_force: TimeInForce::Gtc,
                price: 0.05,
                quantity: 200.0,
                post_only,
            })
        };
        let cancel = OrderRequest::Cancel(CancelOrderRequest {
            timestamp: 1,
            internal_order_id: InternalOrderId::from("old"),
            venue_order_id: Some(VenueOrderId::from("42")),
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from("KURU.MONUSDC"),
            side: Side::Sell,
        });

        let (cancels, submits) = batchable(&[cancel.clone(), submit(true)], &market)
            .unwrap()
            .unwrap();
        assert_eq!(cancels[0].venue_order_id.as_str(), "42");
        assert_eq!(submits[0].internal_order_id.as_str(), "new");
        assert_eq!(batchable(&[submit(true)], &market).unwrap(), None);
        assert_eq!(
            batchable(&[cancel.clone(), submit(false)], &market).unwrap(),
            None
        );
        assert_eq!(batchable(&[cancel.clone(), cancel], &market).unwrap(), None);
    }
}
