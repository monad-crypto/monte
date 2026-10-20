#![doc = include_str!("../README.md")]

mod config;
mod csv;
mod multi;
mod orders;
mod records;
mod reject_reason;
mod simulator;
mod util;

pub use config::{OrderBookExchangeSimulatorConfig, OrderBookExchangeSimulatorConfigError};
pub use multi::MultiInstrumentOrderBookExchangeSimulator;
pub use orders::{
    SimulatedCancelRequest, SimulatedExchangeOrder, SimulatedOrder, SimulatedReplaceRequest,
};
pub use records::{SimulatedFillLogRecord, SimulatedOrderLogRecord};
pub use reject_reason::RejectReason;
pub use simulator::OrderBookExchangeSimulator;

#[cfg(test)]
mod tests;
