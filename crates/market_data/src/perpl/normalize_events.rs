//! Turning a raw Perpl log into a normalized event.
//!
//! A request log sets context that the payload logs after it in the same
//! transaction claim, so normalizing is stateful across logs but never across
//! blocks: a transaction cannot span one.
use super::*;

pub(super) struct EventNormalizer {
    current_transaction: Option<Hash32>,
    order_context: Option<PendingOrderContext>,
    unconfigured_market_diagnostics: SummarizedDiagnostics<u64>,
}

impl EventNormalizer {
    pub(super) fn new(summary_interval: Duration) -> Self {
        Self {
            current_transaction: None,
            order_context: None,
            unconfigured_market_diagnostics: SummarizedDiagnostics::new(summary_interval),
        }
    }

    /// A transaction never spans blocks, so each block starts clean. Without
    /// this, applying the same block twice, as the proposed channel and then
    /// the finalized path do, would carry the first pass's last order context
    /// into the second when both begin with the same transaction.
    pub(super) fn start_block(&mut self) {
        self.current_transaction = None;
        self.order_context = None;
    }

    /// Context belongs to one transaction; a new one starts clean.
    pub(super) fn enter_transaction(&mut self, transaction_hash: Hash32) {
        if self.current_transaction != Some(transaction_hash) {
            self.current_transaction = Some(transaction_hash);
            self.order_context = None;
        }
    }

    #[cfg(test)]
    pub(super) fn unconfigured_market_diagnostics(&mut self) -> &mut SummarizedDiagnostics<u64> {
        &mut self.unconfigured_market_diagnostics
    }

    #[cfg(test)]
    pub(super) fn order_context(&self) -> Option<&PendingOrderContext> {
        self.order_context.as_ref()
    }

    pub(super) fn record_unconfigured_market(&mut self, market_id: u64, event: &DecodedEvent) {
        let result = self.unconfigured_market_diagnostics.record(
            market_id,
            event.block_number,
            event.log_index,
        );
        if let Some(summary) = result.summary {
            report_unconfigured_market_summary(&summary);
        }
        if result.first_seen_key {
            eprintln!(
                "Perpl skipping unconfigured market {market_id} first seen at {}:{}; subsequent events summarized",
                event.block_number, event.log_index
            );
        }
    }

    pub(super) fn flush_diagnostics_due(&mut self) {
        if let Some(summary) = self.unconfigured_market_diagnostics.flush_due() {
            report_unconfigured_market_summary(&summary);
        }
    }

    pub(super) fn update_order_context(&mut self, event: &DecodedEvent) {
        match &event.payload {
            RawPayload::OrderRequest(request) => {
                self.order_context = Some(PendingOrderContext::new(request.clone()));
            }
            RawPayload::OrderBatchCompleted(_) => {
                self.order_context = None;
            }
            RawPayload::PositionClosed(_) => {
                if let Some(context) = self.order_context.as_mut() {
                    context.position_closed_at_log_index = Some(event.log_index);
                }
            }
            RawPayload::ClearingOrder(clearing)
                if matches!(clearing.reason, ClearingReason::RemainingLockBeyondBalance) =>
            {
                if let Some(context) = self.order_context.as_mut() {
                    context.clearing_remaining_order = true;
                }
            }
            _ => {}
        }
    }

    pub(super) fn normalize_event(
        &mut self,
        state: &PerplState,
        event: &DecodedEvent,
    ) -> Result<Option<NormalizedEvent>> {
        let context = self.order_context.clone();
        let context_request = context.as_ref().map(|context| context.request.clone());
        let payload = match &event.payload {
            RawPayload::OrderRequest(request) => NormalizedPayload::OrderRequest(request.clone()),
            RawPayload::OrderPlaced(placed) => {
                let Some(request) = context_request.clone() else {
                    eprintln!(
                        "Perpl OrderPlaced at {}:{} missing preceding OrderRequest",
                        event.block_number, event.log_index
                    );
                    return Ok(None);
                };
                let Some(side) = request.order_type.side() else {
                    return Ok(None);
                };
                NormalizedPayload::OrderPlaced(NormalizedOrder {
                    order_id: placed.order_id,
                    account_id: request.account_id,
                    order_type: request.order_type,
                    side,
                    price_raw: request.price_pns.clone(),
                    lot_raw: placed.lot_lns.clone(),
                    expiry_block: request.expiry_block,
                    locked_balance_cns: Some(placed.locked_balance_cns.clone()),
                    amount_cns: Some(placed.amount_cns.clone()),
                    balance_cns: Some(placed.balance_cns.clone()),
                })
            }
            RawPayload::OrderChanged(changed) => {
                let Some(request) = context_request.clone() else {
                    eprintln!(
                        "Perpl OrderChanged for unknown order {} at {}:{}",
                        changed.order_id, event.block_number, event.log_index
                    );
                    return Ok(None);
                };
                let Some((order_type, side)) =
                    state.order_change_book_attrs(&request, changed.order_id)
                else {
                    return Ok(None);
                };
                NormalizedPayload::OrderChanged(NormalizedOrder {
                    order_id: changed.order_id,
                    account_id: request.account_id,
                    order_type,
                    side,
                    price_raw: changed.price_pns.clone(),
                    lot_raw: changed.lot_lns.clone(),
                    expiry_block: changed.expiry_block,
                    locked_balance_cns: Some(changed.locked_balance_cns.clone()),
                    amount_cns: None,
                    balance_cns: Some(changed.balance_cns.clone()),
                })
            }
            RawPayload::OrderCancelled(cancelled) => {
                let Some(request) = context_request.clone() else {
                    eprintln!(
                        "Perpl OrderCancelled at {}:{} missing preceding OrderRequest",
                        event.block_number, event.log_index
                    );
                    return Ok(None);
                };
                NormalizedPayload::OrderCancelled {
                    order_id: request.order_id,
                    account_id: request.account_id,
                    locked_balance_cns: cancelled.locked_balance_cns.clone(),
                    amount_cns: cancelled.amount_cns.clone(),
                    balance_cns: cancelled.balance_cns.clone(),
                }
            }
            RawPayload::AuthorityCancelled(cancelled) => NormalizedPayload::AuthorityCancelled {
                authority: cancelled.authority,
                account_id: cancelled.account_id,
                order_id: cancelled.order_id,
                locked_balance_cns: cancelled.locked_balance_cns.clone(),
            },
            RawPayload::MakerOrderFilled(fill) => {
                let remaining = state
                    .by_id(fill.perp_id)
                    .and_then(|market| {
                        market
                            .orders
                            .get(&OrderKey::new(fill.account_id, fill.order_id))
                    })
                    .map(|order| {
                        if context.as_ref().is_some_and(|context| {
                            context.maker_fill_forces_removal(event.log_index, order.order_type)
                        }) {
                            BigUint::zero()
                        } else if order.lot_raw > fill.lot_lns {
                            &order.lot_raw - &fill.lot_lns
                        } else {
                            BigUint::zero()
                        }
                    });
                NormalizedPayload::MakerOrderFilled(NormalizedMakerFill {
                    account_id: fill.account_id,
                    order_id: fill.order_id,
                    price_raw: fill.price_pns.clone(),
                    filled_lot_raw: fill.lot_lns.clone(),
                    fee_cns: fill.fee_cns.clone(),
                    locked_balance_cns: fill.locked_balance_cns.clone(),
                    amount_cns: fill.amount_cns.clone(),
                    balance_cns: fill.balance_cns.clone(),
                    remaining_lot_raw: remaining,
                })
            }
            RawPayload::TakerOrderFilled(fill) => NormalizedPayload::TakerOrderFilled(fill.clone()),
            RawPayload::ClearingOrder(clearing) => NormalizedPayload::ClearingOrder {
                reason: clearing.reason,
                account_id: clearing.account_id,
                order_id: clearing.order_id,
                price_raw: clearing.price_pns.clone(),
                remaining_lot_raw: clearing.remaining_lot_lns.clone(),
                locked_balance_cns: clearing.locked_balance_cns.clone(),
                excessive_locked_balance_cns: clearing.excessive_locked_balance_cns.clone(),
                recycler_account_id: clearing.recycler_account_id,
                recycler_amount_cns: clearing.recycler_amount_cns.clone(),
                recycler_balance_cns: clearing.recycler_balance_cns.clone(),
            },
            RawPayload::OrderPostFailed(failed) => {
                let Some(request) = context_request.clone() else {
                    return Ok(None);
                };
                NormalizedPayload::OrderPostFailed {
                    reason: failed.reason,
                    account_id: request.account_id,
                    order_id: request.order_id,
                }
            }
            RawPayload::UnableToCancelOrder(unable) => {
                let account_id = context_request
                    .as_ref()
                    .map(|request| request.account_id)
                    .unwrap_or(0);
                NormalizedPayload::UnableToCancelOrder {
                    account_id,
                    order_id: unable.order_id,
                }
            }
            RawPayload::MakerOrderSettlementFailed(failed) => {
                NormalizedPayload::MakerOrderSettlementFailed {
                    account_id: failed.account_id,
                    order_id: failed.order_id,
                    order_type: failed.order_type,
                    price_raw: failed.price_pns.clone(),
                    lot_raw: failed.lot_lns.clone(),
                    reason: failed.reason,
                }
            }
            RawPayload::OrderBatchCompleted(completed) => {
                NormalizedPayload::OrderBatchCompleted(completed.clone())
            }
            RawPayload::PositionClosed(position) => {
                NormalizedPayload::PositionClosed(position.clone())
            }
        };

        let market_id = match &event.payload {
            RawPayload::OrderRequest(request) => request.perp_id,
            RawPayload::AuthorityCancelled(cancelled) => cancelled.perp_id,
            RawPayload::MakerOrderFilled(fill) => fill.perp_id,
            RawPayload::ClearingOrder(clearing) => clearing.perp_id,
            RawPayload::UnableToCancelOrder(unable) => unable.perp_id,
            RawPayload::MakerOrderSettlementFailed(failed) => failed.perp_id,
            RawPayload::OrderPlaced(_)
            | RawPayload::OrderChanged(_)
            | RawPayload::OrderCancelled(_)
            | RawPayload::OrderPostFailed(_)
            | RawPayload::TakerOrderFilled(_)
            | RawPayload::OrderBatchCompleted(_)
            | RawPayload::PositionClosed(_) => normalized_payload_market(&payload)
                .or_else(|| context_request.clone().map(|request| request.perp_id))
                .unwrap_or(0),
        };
        if state.by_id(market_id).is_none() {
            self.record_unconfigured_market(market_id, event);
            return Ok(None);
        }
        Ok(Some(NormalizedEvent { market_id, payload }))
    }
}

fn report_unconfigured_market_summary(summary: &DiagnosticSummary<u64>) {
    log_unconfigured_market_summary(summary);
    spool_diagnostic_summary("PERPL", "unconfigured_market", summary);
}

pub(super) fn log_unconfigured_market_summary(summary: &DiagnosticSummary<u64>) {
    let markets = summary
        .keys
        .iter()
        .map(|key| format!("market {}={}", key.key, key.count))
        .collect::<Vec<_>>()
        .join(", ");
    eprintln!(
        "Perpl skipped {} events for unconfigured markets over {}s: {}; blocks {}:{}..{}:{}",
        summary.total_count,
        summary.elapsed.as_secs(),
        markets,
        summary.first_block,
        summary.first_log_index,
        summary.last_block,
        summary.last_log_index
    );
}
