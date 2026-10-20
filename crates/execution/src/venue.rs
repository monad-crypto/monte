use crate::{
    BatchSendError, CancelOrderRequest, ExecutionError, GenericCancel, GenericOrder,
    GenericReplace, OrderEvent, OrderRequest, ReplaceOrderRequest, SubmitOrderRequest,
};
use algo_mm_core::{
    ActionLifecycleTimestamps, InternalOrderId, ResponseLifecycleTimestamps, Timestamp,
};
use std::collections::VecDeque;

#[derive(Clone, Debug, PartialEq)]
pub struct TimedOrderEvent {
    pub event: OrderEvent,
    pub timing: ResponseLifecycleTimestamps,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TimedActionLifecycle {
    pub internal_order_id: InternalOrderId,
    pub timing: ActionLifecycleTimestamps,
}

impl TimedActionLifecycle {
    pub fn new(internal_order_id: InternalOrderId, timing: ActionLifecycleTimestamps) -> Self {
        Self {
            internal_order_id,
            timing,
        }
    }
}

impl TimedOrderEvent {
    pub fn new(event: OrderEvent, timing: ResponseLifecycleTimestamps) -> Self {
        Self { event, timing }
    }

    pub fn untimed(event: OrderEvent) -> Self {
        Self {
            event,
            timing: ResponseLifecycleTimestamps::default(),
        }
    }
}

pub trait ExecutionVenue {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError>;
    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError>;
    /// Cancel the parent and submit its replacement. Venues with a native
    /// modify override this to send both as one request and report the outcome
    /// with [`crate::Replacement`]; the default sends the cancel, then the
    /// submit, and their events arrive as for any cancel and submit.
    fn replace(&mut self, request: ReplaceOrderRequest) -> Result<(), ExecutionError> {
        self.cancel(request.cancel)?;
        self.submit(request.submit)
    }
    fn poll(&mut self) -> Vec<OrderEvent>;
    fn poll_with_timing(&mut self) -> Vec<TimedOrderEvent> {
        self.poll()
            .into_iter()
            .map(TimedOrderEvent::untimed)
            .collect()
    }
    fn defers_action_records_until_timing(&self) -> bool {
        false
    }
    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        Vec::new()
    }
    fn check_health(&mut self) -> Result<(), ExecutionError> {
        Ok(())
    }

    fn send(&mut self, request: OrderRequest) -> Result<(), ExecutionError> {
        match request {
            OrderRequest::Submit(request) => self.submit(request),
            OrderRequest::Replace(request) => self.replace(request),
            OrderRequest::Cancel(request) => self.cancel(request),
        }
    }

    /// Send one strategy cycle's requests. Venues that can combine them, for
    /// example into one on-chain transaction, override this. On failure, report
    /// every request already queued or completed locally in `BatchSendError`.
    fn send_batch(&mut self, requests: &[OrderRequest]) -> Result<(), BatchSendError> {
        let mut sent_internal_order_ids = Vec::new();
        for request in requests {
            if let Err(error) = self.send(request.clone()) {
                return Err(BatchSendError {
                    error,
                    sent_internal_order_ids,
                });
            }
            sent_internal_order_ids.push(request.internal_order_id().clone());
        }
        Ok(())
    }
}

pub trait Gateway {
    type ExchangeOrder;
    type ExchangeReplace;
    type ExchangeCancel;

    fn submit_order(
        &mut self,
        timestamp: Timestamp,
        order: GenericOrder,
    ) -> Result<Self::ExchangeOrder, ExecutionError>;
    fn replace_order(
        &mut self,
        timestamp: Timestamp,
        replace: GenericReplace,
    ) -> Result<Self::ExchangeReplace, ExecutionError>;
    fn cancel_order(
        &mut self,
        timestamp: Timestamp,
        cancel: GenericCancel,
    ) -> Result<Self::ExchangeCancel, ExecutionError>;
    fn poll_order_events(&mut self) -> Vec<OrderEvent>;
}

#[derive(Default)]
pub struct RecordingExecutionVenue {
    requests: Vec<OrderRequest>,
    events: VecDeque<OrderEvent>,
}

impl RecordingExecutionVenue {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn requests(&self) -> &[OrderRequest] {
        &self.requests
    }

    pub fn push_event(&mut self, event: OrderEvent) {
        self.events.push_back(event);
    }
}

impl ExecutionVenue for RecordingExecutionVenue {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        self.requests.push(OrderRequest::Submit(request));
        Ok(())
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        self.requests.push(OrderRequest::Cancel(request));
        Ok(())
    }

    fn replace(&mut self, request: ReplaceOrderRequest) -> Result<(), ExecutionError> {
        self.requests.push(OrderRequest::Replace(request));
        Ok(())
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        self.events.drain(..).collect()
    }
}
