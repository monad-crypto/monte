pub use algo_mm_actors::{OrderSizeRules, StrategyMode};
mod cancel_identifier;
mod cancel_recovery;
pub mod engine;
mod feed_indices;
#[cfg(feature = "profiling")]
mod profile;
pub mod runner;
pub mod runtime;
pub mod state;
mod submit_reject_policy;

use algo_mm_core::{InstrumentId, SignalId};
pub use algo_mm_engine::*;
pub use cancel_identifier::{cancel_identifier_for_exchange, cancel_identifier_for_instrument};
pub use engine::*;
#[cfg(feature = "profiling")]
pub use profile::StrategyEngineProfile;
pub use runner::*;
pub use runtime::*;
pub use state::*;
use std::fmt;
pub use submit_reject_policy::{ConsecutiveRejectLimits, SubmitRejectPolicyConfig};

#[derive(Clone, Debug, PartialEq)]
pub enum StrategyBuildError {
    MissingField {
        owner: String,
        field: &'static str,
    },
    InvalidNumericField {
        owner: String,
        field: &'static str,
    },
    InvalidField {
        owner: String,
        field: &'static str,
        message: String,
    },
    UnknownActorType {
        owner: String,
        actor_type: String,
    },
    UnknownValuationSignal {
        owner: String,
        valuation: SignalId,
    },
    InvalidTickSize {
        instrument: InstrumentId,
        tick_size: f64,
    },
}

impl fmt::Display for StrategyBuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingField { owner, field } => {
                write!(f, "{owner}.{field}: missing required field")
            }
            Self::InvalidNumericField { owner, field } => {
                write!(f, "{owner}.{field}: must be a finite number")
            }
            Self::InvalidField {
                owner,
                field,
                message,
            } => {
                write!(f, "{owner}.{field}: {message}")
            }
            Self::UnknownActorType { owner, actor_type } => {
                write!(f, "{owner}.type: unknown actor type {actor_type}")
            }
            Self::UnknownValuationSignal { owner, valuation } => {
                write!(f, "{owner}.valuation: unknown signal {valuation}")
            }
            Self::InvalidTickSize {
                instrument,
                tick_size,
            } => {
                write!(
                    f,
                    "{instrument}: tick size must be positive and finite, got {tick_size}"
                )
            }
        }
    }
}

impl std::error::Error for StrategyBuildError {}

#[cfg(test)]
mod tests;
