use crate::OrderStatus;
use algo_mm_core::InternalOrderId;
use std::fmt;

#[derive(Clone, Debug, PartialEq)]
pub enum OrderManagerError {
    InvalidOrder {
        field: &'static str,
        message: String,
    },
    UnknownOrder(InternalOrderId),
    InvalidTransition {
        internal_order_id: InternalOrderId,
        status: OrderStatus,
        event: &'static str,
    },
}

impl fmt::Display for OrderManagerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidOrder { field, message } => {
                write!(f, "invalid order field {field}: {message}")
            }
            Self::UnknownOrder(internal_order_id) => {
                write!(f, "unknown order {internal_order_id}")
            }
            Self::InvalidTransition {
                internal_order_id,
                status,
                event,
            } => {
                write!(
                    f,
                    "cannot apply {event} to order {internal_order_id} in status {status:?}"
                )
            }
        }
    }
}

impl std::error::Error for OrderManagerError {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecutionError {
    message: String,
}

impl ExecutionError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for ExecutionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.message.fmt(f)
    }
}

impl std::error::Error for ExecutionError {}

/// A failed batch may already have queued some requests. Keep their action
/// records until timing arrives. Locally completed requests (such as suppressed
/// cancels) also belong in `sent_internal_order_ids`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchSendError<E = ExecutionError> {
    pub error: E,
    pub sent_internal_order_ids: Vec<InternalOrderId>,
}

impl<E> From<E> for BatchSendError<E> {
    fn from(error: E) -> Self {
        Self {
            error,
            sent_internal_order_ids: Vec::new(),
        }
    }
}
