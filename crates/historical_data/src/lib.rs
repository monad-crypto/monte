//! Historical market data writers.
//!
//! Exchange-specific writers live in their own modules. Shared on-disk
//! contracts should stay exchange-agnostic at the crate boundary so additional
//! exchanges can be added without changing Strategy Runner or Signal Dump
//! consumers.

pub mod avro_files;
pub mod binance;
pub mod bybit;
pub mod coinbase;
pub mod hyperliquid;
pub mod kuru;
pub mod okx;
pub mod replay;
