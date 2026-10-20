//! Per-order size caps every live venue enforces before sending.

use crate::{
    BatchSendError, CancelOrderRequest, ExecutionError, ExecutionVenue, OrderEvent, OrderRequest,
    ReplaceOrderRequest, SubmitOrderRequest, TimedActionLifecycle, TimedOrderEvent,
};
use algo_mm_core::InternalOrderId;
use serde::{Deserialize, Serialize};

/// Caps on a single order; `None` leaves that dimension unchecked.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ExecutionLimits {
    pub max_base_quantity: Option<f64>,
    pub max_quote_notional: Option<f64>,
}

impl ExecutionLimits {
    /// Reject a non-positive or non-finite order, or one over either cap.
    /// `venue` and `action` only shape the message, e.g. `"Kuru"`, `"replace"`.
    pub fn check(
        &self,
        venue: &str,
        action: &str,
        internal_order_id: &InternalOrderId,
        price: f64,
        base_quantity: f64,
    ) -> Result<(), String> {
        if !price.is_finite() || price <= 0.0 {
            return Err(format!(
                "{venue} {action} for {internal_order_id} has invalid price {price}"
            ));
        }
        if !base_quantity.is_finite() || base_quantity <= 0.0 {
            return Err(format!(
                "{venue} {action} for {internal_order_id} has invalid base quantity {base_quantity}"
            ));
        }

        if let Some(max_base_quantity) = self.max_base_quantity {
            if !max_base_quantity.is_finite() || max_base_quantity <= 0.0 {
                return Err(format!(
                    "{venue} execution limit max_base_quantity must be positive and finite; got {max_base_quantity}"
                ));
            }
            if base_quantity > max_base_quantity {
                return Err(format!(
                    "{venue} {action} for {internal_order_id} exceeds max_base_quantity: {base_quantity} > {max_base_quantity}"
                ));
            }
        }

        let quote_notional = price * base_quantity;
        if !quote_notional.is_finite() || quote_notional <= 0.0 {
            return Err(format!(
                "{venue} {action} for {internal_order_id} has invalid quote notional {quote_notional}"
            ));
        }
        if let Some(max_quote_notional) = self.max_quote_notional {
            if !max_quote_notional.is_finite() || max_quote_notional <= 0.0 {
                return Err(format!(
                    "{venue} execution limit max_quote_notional must be positive and finite; got {max_quote_notional}"
                ));
            }
            if quote_notional > max_quote_notional {
                return Err(format!(
                    "{venue} {action} for {internal_order_id} exceeds max_quote_notional: {quote_notional} > {max_quote_notional}"
                ));
            }
        }

        Ok(())
    }
}

/// An [`ExecutionVenue`] that checks [`ExecutionLimits`] before every submit
/// and replace. A breach is an error, not a rejection: the strategy asked for an
/// order the operator capped, so the runner should stop rather than retry.
pub struct GuardedExecutionVenue<V> {
    inner: V,
    venue: &'static str,
    limits: ExecutionLimits,
}

impl<V> GuardedExecutionVenue<V> {
    pub fn new(inner: V, venue: &'static str, limits: ExecutionLimits) -> Self {
        Self {
            inner,
            venue,
            limits,
        }
    }

    pub fn limits(&self) -> ExecutionLimits {
        self.limits
    }

    pub fn inner(&self) -> &V {
        &self.inner
    }

    pub fn inner_mut(&mut self) -> &mut V {
        &mut self.inner
    }

    fn check(
        &self,
        action: &str,
        internal_order_id: &InternalOrderId,
        price: f64,
        quantity: f64,
    ) -> Result<(), ExecutionError> {
        self.limits
            .check(self.venue, action, internal_order_id, price, quantity)
            .map_err(ExecutionError::new)
    }
}

impl<V: ExecutionVenue> ExecutionVenue for GuardedExecutionVenue<V> {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        self.check(
            "submit",
            &request.internal_order_id,
            request.price,
            request.quantity,
        )?;
        self.inner.submit(request)
    }

    fn replace(&mut self, request: ReplaceOrderRequest) -> Result<(), ExecutionError> {
        self.check(
            "replace",
            &request.submit.internal_order_id,
            request.submit.price,
            request.submit.quantity,
        )?;
        self.inner.replace(request)
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        self.inner.cancel(request)
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        self.inner.poll()
    }

    fn poll_with_timing(&mut self) -> Vec<TimedOrderEvent> {
        self.inner.poll_with_timing()
    }

    fn defers_action_records_until_timing(&self) -> bool {
        self.inner.defers_action_records_until_timing()
    }

    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        self.inner.poll_action_lifecycle_timestamps()
    }

    fn check_health(&mut self) -> Result<(), ExecutionError> {
        self.inner.check_health()
    }

    fn send_batch(&mut self, requests: &[OrderRequest]) -> Result<(), BatchSendError> {
        // Check the whole batch first so a breach sends nothing.
        for request in requests {
            match request {
                OrderRequest::Submit(submit) => self
                    .check(
                        "submit",
                        &submit.internal_order_id,
                        submit.price,
                        submit.quantity,
                    )
                    .map_err(BatchSendError::from)?,
                OrderRequest::Replace(replace) => self
                    .check(
                        "replace",
                        &replace.submit.internal_order_id,
                        replace.submit.price,
                        replace.submit.quantity,
                    )
                    .map_err(BatchSendError::from)?,
                OrderRequest::Cancel(_) => {}
            }
        }
        self.inner.send_batch(requests)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id() -> InternalOrderId {
        InternalOrderId::from("a|b|buy|1")
    }

    #[test]
    fn limits_name_the_venue_and_the_breached_cap() {
        let limits = ExecutionLimits {
            max_base_quantity: Some(1.0),
            max_quote_notional: Some(10.0),
        };
        assert!(limits.check("Crystal", "submit", &id(), 5.0, 1.0).is_ok());
        assert_eq!(
            limits
                .check("Crystal", "submit", &id(), 5.0, 2.0)
                .unwrap_err(),
            "Crystal submit for a|b|buy|1 exceeds max_base_quantity: 2 > 1"
        );
        assert!(
            limits
                .check("Kuru", "replace", &id(), 20.0, 1.0)
                .unwrap_err()
                .starts_with("Kuru replace for a|b|buy|1 exceeds max_quote_notional")
        );
        assert!(limits.check("Kuru", "submit", &id(), 0.0, 1.0).is_err());
        assert!(
            ExecutionLimits::default()
                .check("Kuru", "submit", &id(), 1.0, f64::NAN)
                .is_err()
        );
    }
}
