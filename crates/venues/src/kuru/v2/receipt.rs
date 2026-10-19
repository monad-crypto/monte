//! Reading a KURU2 receipt: each leg's result is the record its operation
//! index tags, and our own records settle the slot book.
use super::*;

/// What one operation produced, read from the receipt's tagged records.
#[derive(Default)]
struct OperationResult {
    outcome: Option<Outcome>,
    /// The order it left resting, if any.
    rested: Option<BookRecord>,
    /// The order a tagged delete removed, if any.
    removed: Option<BookRecord>,
    /// Its taker fills and each fill's share of the match's taker fee.
    fills: Vec<(TradeRecord, f64)>,
}

/// Raw quote atoms of one fill: a bid maker's floors both stages, an ask
/// maker's ceils (the contract's match-wide ceiling, to within an atom).
fn fill_quote_atoms(params: &KuruOrderBookParams, record: &TradeRecord) -> u128 {
    let scale = 10u128.pow(params.quote_asset_decimals);
    let price = u128::from(record.price);
    if record.maker_is_buy {
        quote_atoms(params, record.price, record.fill_size)
    } else {
        let numerator = price.saturating_mul(record.fill_size).saturating_mul(scale);
        numerator.div_ceil(params.size_precision * u128::from(params.price_precision))
    }
}

/// Group the receipt's records by operation, and apply what they say about
/// our own orders to the slot book.
fn read_receipt(
    params: &KuruOrderBookParams,
    ctx: &Kuru2Context,
    receipt: &KuruTransactionReceipt,
    slots: &mut SlotBook,
) -> BTreeMap<u8, OperationResult> {
    let mut results: BTreeMap<u8, OperationResult> = BTreeMap::new();
    let mut run: Vec<TradeRecord> = Vec::new();
    for log in &receipt.logs {
        if !log.address.eq_ignore_ascii_case(&ctx.market_address) {
            continue;
        }
        if log.topic0.eq_ignore_ascii_case(BOOK_UPDATES_PACKED_TOPIC0) {
            let Ok(updates) = decode_book_updates(&log.data) else {
                eprintln!(
                    "KURU2 receipt {}: undecodable BookUpdatesPacked",
                    receipt.tx_hash
                );
                continue;
            };
            for record in updates.records {
                if record.user_id == ctx.account_id {
                    match record.kind {
                        BookRecordKind::Live => slots.rested(record.slot_idx, record.order_id),
                        BookRecordKind::Delete => slots.gone(record.order_id),
                        BookRecordKind::Sentinel => {}
                    }
                }
                if record.outcome == Outcome::None {
                    continue;
                }
                let result = results.entry(record.operation_index).or_default();
                result.outcome = Some(record.outcome);
                match record.kind {
                    BookRecordKind::Live => result.rested = Some(record),
                    BookRecordKind::Delete => result.removed = Some(record),
                    BookRecordKind::Sentinel => {}
                }
            }
        } else if log.topic0.eq_ignore_ascii_case(TRADES_PACKED_TOPIC0) {
            let Ok(trades) = decode_trades(&log.data) else {
                eprintln!(
                    "KURU2 receipt {}: undecodable TradesPacked",
                    receipt.tx_hash
                );
                continue;
            };
            for record in trades.records {
                if record.user_id == ctx.account_id && record.updated_size == 0 {
                    slots.gone(record.order_id);
                }
                run.push(record);
                if !record.match_end {
                    continue;
                }
                // One match ends here: its taker fee is ceiled once.
                let quotes: Vec<u128> = run.iter().map(|r| fill_quote_atoms(params, r)).collect();
                let total: u128 = quotes.iter().sum();
                let fee_atoms =
                    (total * u128::from(trades.effective_taker_fee_pps)).div_ceil(PPS_DENOMINATOR);
                let scale = 10f64.powi(params.quote_asset_decimals as i32);
                let result = results.entry(record.operation_index).or_default();
                if record.outcome != Outcome::None {
                    result.outcome = Some(record.outcome);
                }
                for (fill, quote) in run.drain(..).zip(quotes) {
                    let share = match total {
                        0 => 0.0,
                        _ => fee_atoms as f64 * quote as f64 / total as f64 / scale,
                    };
                    result.fills.push((fill, share));
                }
            }
        }
    }
    results
}

fn filled_event(
    params: &KuruOrderBookParams,
    receipt: &KuruTransactionReceipt,
    leg: &PendingKuruTransaction,
    fill: &TradeRecord,
    fee_quote: f64,
) -> KuruOrderEvent {
    KuruOrderEvent::Filled {
        timestamp: receipt.timestamp,
        client_order_id: leg.client_order_id.clone(),
        fill_id: fill_id(fill.trade_id),
        side: leg.side.unwrap_or(if fill.maker_is_buy {
            Side::Sell
        } else {
            Side::Buy
        }),
        price: f64::from(fill.price) / params.price_precision as f64,
        quantity: fill.fill_size as f64 / params.size_precision as f64,
        fee_quote,
    }
}

/// Fill ids name the market-local trade id, the same one market data carries.
pub fn fill_id(trade_id: u64) -> String {
    format!("kuru2:{trade_id}")
}

/// The events for one leg, from its operation's result.
fn leg_events(
    params: &KuruOrderBookParams,
    receipt: &KuruTransactionReceipt,
    leg: &PendingKuruTransaction,
    kind: Kuru2Leg,
    result: Option<&OperationResult>,
) -> Vec<KuruOrderEvent> {
    let (timestamp, tx_hash) = (receipt.timestamp, receipt.tx_hash.clone());
    let Some(result) = result else {
        return vec![leg.rejected(
            timestamp,
            "transaction succeeded without a result for this order",
            tx_hash,
        )];
    };
    let fills = result
        .fills
        .iter()
        .map(|(fill, fee)| filled_event(params, receipt, leg, fill, *fee));
    let accepted = |venue_order_id: String| KuruOrderEvent::Accepted {
        timestamp,
        client_order_id: leg.client_order_id.clone(),
        venue_order_id: VenueOrderId::from(venue_order_id),
        transaction_hash: Some(tx_hash.clone()),
    };
    let expired = KuruOrderEvent::Expired {
        timestamp,
        client_order_id: leg.client_order_id.clone(),
        transaction_hash: Some(tx_hash.clone()),
    };
    match kind {
        Kuru2Leg::Cancel { order_id, .. } => match (result.outcome, result.removed) {
            (Some(Outcome::Cancelled), Some(removed)) if removed.order_id == order_id => {
                vec![KuruOrderEvent::CancelAccepted {
                    timestamp,
                    client_order_id: leg.client_order_id.clone(),
                    transaction_hash: Some(tx_hash),
                }]
            }
            (Some(Outcome::Cancelled), Some(removed)) => {
                eprintln!(
                    "KURU2 cancel {} for order {order_id} removed order {} instead",
                    leg.client_order_id, removed.order_id
                );
                vec![leg.rejected(timestamp, NOT_LIVE_REASON, tx_hash)]
            }
            // An empty slot: the order filled or was cancelled before this.
            _ => vec![leg.rejected(timestamp, NOT_LIVE_REASON, tx_hash)],
        },
        Kuru2Leg::Place { .. } => match result.outcome {
            Some(Outcome::PostOnlyNotPlaced) => {
                vec![leg.rejected(timestamp, POST_ONLY_CROSS_REASON, tx_hash)]
            }
            Some(Outcome::Rested) => match result.rested {
                Some(rested) => std::iter::once(accepted(rested.order_id.to_string()))
                    .chain(fills)
                    .collect(),
                None => vec![leg.rejected(timestamp, "rested without a live record", tx_hash)],
            },
            Some(Outcome::Filled) => std::iter::once(accepted(tx_hash.clone()))
                .chain(fills)
                .collect(),
            // Matching finished with something left that it would not rest.
            Some(_) => std::iter::once(accepted(tx_hash.clone()))
                .chain(fills)
                .chain(std::iter::once(expired))
                .collect(),
            None => vec![leg.rejected(timestamp, "no outcome for this order", tx_hash)],
        },
        Kuru2Leg::Ioc => std::iter::once(accepted(tx_hash.clone()))
            .chain(fills)
            .chain(std::iter::once(expired))
            .collect(),
    }
}

/// Every leg's events from a receipt, and settle the slots the transaction
/// named. A reverted transaction changed nothing, so its slots are as before.
pub(in crate::kuru) fn events_from_receipt(
    pending: &PendingKuruTransaction,
    receipt: &KuruTransactionReceipt,
    params: &KuruOrderBookParams,
    ctx: &Kuru2Context,
) -> Vec<KuruOrderEvent> {
    let legs: Vec<&PendingKuruTransaction> = match pending.batch.is_empty() {
        true => vec![pending],
        false => pending.batch.iter().collect(),
    };
    let mut slots = ctx.slots();
    let results = match receipt.success {
        true => Some(read_receipt(params, ctx, receipt, &mut slots)),
        false => None,
    };
    for leg in &legs {
        if let Some(slot) = leg.kuru2.and_then(Kuru2Leg::slot) {
            slots.settle(slot);
        }
    }
    drop(slots);
    let Some(results) = results else {
        let batch = legs.len() > 1;
        return legs
            .iter()
            .map(|leg| {
                let reason = match (batch, leg.action) {
                    (true, KuruOnchainAction::Cancel) => CANCEL_BATCH_ROLLBACK_REASON,
                    _ => revert::REVERTED_REASON,
                };
                leg.rejected(receipt.timestamp, reason, receipt.tx_hash.clone())
            })
            .collect();
    };
    legs.iter()
        .flat_map(|leg| {
            let kind = leg.kuru2.expect("KURU2 legs carry their op");
            leg_events(
                params,
                receipt,
                leg,
                kind,
                results.get(&kind.operation_index()),
            )
        })
        .collect()
}
