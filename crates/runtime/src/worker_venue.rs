//! Live venues whose order entry runs on a worker thread (Crystal, Perpl,
//! HelloTrade, Hyperliquid, Lighter): the one type the live runner drives for all of
//! them, and the size limits each sits behind.

use crate::{
    RuntimeBuildError, binance, bybit, coinbase, crystal, hellotrade, hyperliquid, kraken, lighter,
    okx, perpl,
};
use algo_mm_config::VenueConfig;
use algo_mm_execution::{ExecutionLimits, GuardedExecutionVenue};
use algo_mm_strategy::OrderSizeRules;
use algo_mm_venues::WorkerVenue;
use std::time::Duration;

/// A worker venue as the live runner drives it: off-thread, behind limits.
pub type WorkerLiveExecutionVenue = GuardedExecutionVenue<WorkerVenue>;

/// Connect `config`'s venue and start it, with how long graceful shutdown
/// should wait for its cancels and the size rules the strategy sizes
/// reducing orders by (none yet for Crystal).
pub fn build_worker_live_venue(
    config: &VenueConfig,
) -> Result<(WorkerLiveExecutionVenue, Duration, OrderSizeRules), RuntimeBuildError> {
    match config {
        VenueConfig::Crystal(venue) => Ok((
            crystal::build_crystal_live_venue(config)?,
            crystal::crystal_shutdown_grace(venue),
            OrderSizeRules::default(),
        )),
        VenueConfig::Perpl(venue) => {
            let (live, order_rules) = perpl::build_perpl_live_venue(config)?;
            Ok((live, perpl::perpl_shutdown_grace(venue), order_rules))
        }
        VenueConfig::HelloTrade(venue) => {
            let (live, order_rules) = hellotrade::build_hellotrade_live_venue(config)?;
            Ok((
                live,
                hellotrade::hellotrade_shutdown_grace(venue),
                order_rules,
            ))
        }
        VenueConfig::Hyperliquid(venue) => {
            let (live, order_rules) = hyperliquid::build_hyperliquid_live_venue(config)?;
            Ok((
                live,
                hyperliquid::hyperliquid_shutdown_grace(venue),
                order_rules,
            ))
        }
        VenueConfig::Kraken(venue) => {
            let (live, order_rules) = kraken::build_kraken_live_venue(config)?;
            Ok((live, kraken::kraken_shutdown_grace(venue), order_rules))
        }
        VenueConfig::Lighter(venue) => {
            let (live, order_rules) = lighter::build_lighter_live_venue(config)?;
            Ok((live, lighter::lighter_shutdown_grace(venue), order_rules))
        }
        VenueConfig::Okx(venue) => {
            let (live, order_rules) = okx::build_okx_live_venue(config)?;
            Ok((live, okx::okx_shutdown_grace(venue), order_rules))
        }
        VenueConfig::Binance(venue) => {
            let (live, order_rules) = binance::build_binance_live_venue(config)?;
            Ok((live, binance::binance_shutdown_grace(venue), order_rules))
        }
        VenueConfig::Bybit(venue) => {
            let (live, order_rules) = bybit::build_bybit_live_venue(config)?;
            Ok((live, bybit::bybit_shutdown_grace(venue), order_rules))
        }
        VenueConfig::Coinbase(venue) => {
            let (live, order_rules) = coinbase::build_coinbase_live_venue(config)?;
            Ok((live, coinbase::coinbase_shutdown_grace(venue), order_rules))
        }
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

/// Put `venue` behind the configured per-order caps.
pub(crate) fn guard(
    venue: WorkerVenue,
    max_order_quantity: Option<f64>,
    max_order_quote_notional: Option<f64>,
) -> WorkerLiveExecutionVenue {
    let name = venue.name();
    GuardedExecutionVenue::new(
        venue,
        name,
        ExecutionLimits {
            max_base_quantity: max_order_quantity,
            max_quote_notional: max_order_quote_notional,
        },
    )
}
