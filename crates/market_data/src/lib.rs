//! Market data recording, persistence, and replay.
//!
//! Exchange-specific writers live in their own modules. Shared on-disk
//! contracts should stay exchange-agnostic at the crate boundary so additional
//! exchanges can be added without changing Strategy Runner or Signal Sampling
//! consumers.

pub mod archive_lock;
mod avro_decode;
pub mod avro_files;
mod background_avro_writer;
pub mod binance;
pub mod bybit;
pub mod clickhouse;
pub mod coinbase;
pub mod config_refresh;
pub mod crystal;
pub mod databento;
pub mod diagnostics;
pub mod drake;
mod evm_abi;
pub mod evm_rpc;
pub mod hellotrade;
pub mod hyperliquid;
pub mod instrument_metadata;
pub mod kraken;
pub mod kuru;
pub mod kuru2;
mod level_events;
pub mod lighter;
pub mod live_consume;
pub mod live_publish;
pub mod monad_blocks;
pub mod okx;
mod onchain;
pub mod perpl;
pub mod process_lock;
mod quantity_scaling;
pub mod recorded_instruments;
pub mod recorder_common;
pub mod replay;
mod rotating_writer;
pub mod segment_compaction;
mod stale_orders;
#[cfg(test)]
mod latency_bench;
#[cfg(test)]
mod test_env;
mod thread_priority;
