//! Live venues whose order entry runs on a worker thread (Crystal, Perpl,
//! HelloTrade, Hyperliquid): the one type the live runner drives for all of
//! them, and the size limits each sits behind.

use crate::{RuntimeBuildError, crystal, hellotrade, hyperliquid, order_rules, perpl};
use algo_mm_config::{RuntimeConfig, VenueConfig};
use algo_mm_execution::{ExecutionLimits, GuardedExecutionVenue};
use algo_mm_strategy::OrderSizeRules;
use algo_mm_venues::WorkerVenue;
use std::time::Duration;

/// A worker venue as the live runner drives it: off-thread, behind limits.
pub type WorkerLiveExecutionVenue = GuardedExecutionVenue<WorkerVenue>;

/// Connect the config's venue and start it, with how long graceful shutdown
/// should wait for its cancels and the size rules the strategy sizes
/// reducing orders by (none yet for Crystal and HelloTrade).
pub fn build_worker_live_venue(
    config: &RuntimeConfig,
) -> Result<(WorkerLiveExecutionVenue, Duration, OrderSizeRules), RuntimeBuildError> {
    match &config.venue {
        VenueConfig::Crystal(venue) => Ok((
            crystal::build_crystal_live_venue(config)?,
            crystal::crystal_shutdown_grace(venue),
            OrderSizeRules::default(),
        )),
        VenueConfig::Perpl(venue) => {
            let (live, order_rules) = perpl::build_perpl_live_venue(config)?;
            Ok((live, perpl::perpl_shutdown_grace(venue), order_rules))
        }
        VenueConfig::HelloTrade(venue) => Ok((
            hellotrade::build_hellotrade_live_venue(config)?,
            hellotrade::hellotrade_shutdown_grace(venue),
            OrderSizeRules::default(),
        )),
        VenueConfig::Hyperliquid(venue) => Ok((
            hyperliquid::build_hyperliquid_live_venue(config)?,
            hyperliquid::hyperliquid_shutdown_grace(venue),
            order_rules::hyperliquid_order_rules(),
        )),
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
