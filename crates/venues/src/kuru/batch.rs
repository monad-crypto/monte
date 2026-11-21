//! Which of a cycle's requests go to the client's `batch_update` together:
//! one side's cancels and post-only limit orders, which KURU2 sends as one
//! packed call.

use super::*;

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

#[cfg(test)]
mod tests {
    use super::*;
    use algo_mm_core::ActorId;

    const MARKET: &str = "0x065c9d28e428a0db40191a54d33d5b7c71a9c394";

    #[test]
    fn only_cycles_of_cancels_and_post_only_limits_batch() {
        let market = KuruMarket::new("KURU2.MONUSDC", MARKET);
        let submit = |post_only| {
            OrderRequest::Submit(SubmitOrderRequest {
                timestamp: 1,
                internal_order_id: InternalOrderId::from("new"),
                actor_id: ActorId::from("Quoter:q"),
                instrument: InstrumentId::from("KURU2.MONUSDC"),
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
            instrument: InstrumentId::from("KURU2.MONUSDC"),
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
