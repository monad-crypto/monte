//! Kuru's second-generation spot protocol, `KURU2`.
//!
//! Funds sit in an AccountCore account (a `uint40` id), and each market is an
//! OrderBook proxy that rests up to 62 orders per account in reusable slots.
//! The orderbook reports book changes and fills as packed events, decoded by
//! [`packed`]; recording and order entry both read them.
pub mod definition;
pub mod packed;
pub mod quote;
pub mod views;
