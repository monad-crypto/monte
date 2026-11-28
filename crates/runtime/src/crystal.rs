//! Assembling the Crystal live venue from runtime config and the environment.
//!
//! Market parameters come from chain; the config supplies only what the chain
//! cannot say. Secrets come from the environment (see [`crate::onchain`]).

use crate::RuntimeBuildError;
use crate::onchain::{self, OnchainSecrets};
use crate::worker_venue::{WorkerLiveExecutionVenue, guard};
use algo_mm_config::{CrystalVenueConfig, VenueConfig};
use algo_mm_venues::crystal::{
    CrystalExecutionVenue, CrystalLiveSettings, CrystalMarketParams, CrystalRpcConfig,
    DEFAULT_ROUTER, spawn_crystal_live_venue,
};
use std::time::Duration;

pub fn crystal_venue_config(venue: &VenueConfig) -> Result<&CrystalVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Crystal(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn crystal_shutdown_grace(venue: &CrystalVenueConfig) -> Duration {
    onchain::shutdown_grace(venue.shutdown_grace_secs)
}

/// Connect to Crystal and start the venue. Refuses an account with pending
/// transactions, and cancels the cloid orders it already rests in the market
/// before the strategy sends any.
pub fn build_crystal_live_venue(
    venue_config: &VenueConfig,
) -> Result<WorkerLiveExecutionVenue, RuntimeBuildError> {
    let venue = crystal_venue_config(venue_config)?;
    let instrument = venue
        .instrument
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.instrument"))?;
    let tick_size = venue
        .tick_size
        .ok_or(RuntimeBuildError::MissingField("venue.tick_size"))?;
    let market_address = venue
        .market_address
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.market_address"))?;
    let deposited_balances = venue
        .deposited_balances
        .ok_or(RuntimeBuildError::MissingField("venue.deposited_balances"))?;
    let router_address = venue
        .router_address
        .clone()
        .unwrap_or_else(|| DEFAULT_ROUTER.to_owned());
    let secrets = OnchainSecrets::claim("Crystal", venue_config.private_key_env())?;

    let params = CrystalMarketParams::fetch(
        &secrets.rpc_url,
        &router_address,
        &market_address,
        instrument,
    )
    .map_err(venue_error)?;
    check_tick_size(&params, tick_size)?;
    let rpc_config = CrystalRpcConfig {
        rpc_url: secrets.rpc_url,
        private_key_hex: secrets.private_key_hex,
        router_address,
        fees: secrets.fees,
        pending_timeout: onchain::pending_timeout(venue.pending_timeout_secs),
    };
    let execution = CrystalExecutionVenue::from_rpc(rpc_config, params, deposited_balances)
        .map_err(venue_error)?;
    let live =
        spawn_crystal_live_venue(execution, CrystalLiveSettings::default()).map_err(venue_error)?;
    Ok(guard(
        live,
        venue.max_order_quantity,
        venue.max_order_quote_notional,
    ))
}

/// Every price the strategy can quote is a multiple of `tick_size`, so the
/// tick itself must convert exactly onto the chain's price grid. Crystal also
/// limits prices to five significant figures, which depends on the price level
/// and can only be enforced per order.
fn check_tick_size(params: &CrystalMarketParams, tick_size: f64) -> Result<(), RuntimeBuildError> {
    params
        .raw_price(tick_size)
        .map(|_| ())
        .map_err(|error| RuntimeBuildError::InvalidField {
            field: "venue.tick_size",
            message: format!(
                "{tick_size} is not on this market's price grid ({error}); \
                 choose a multiple of the chain tick"
            ),
        })
}

fn venue_error(error: algo_mm_execution::ExecutionError) -> RuntimeBuildError {
    RuntimeBuildError::Venue(format!("Crystal: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use algo_mm_core::InstrumentId;

    fn mon_usdc() -> CrystalMarketParams {
        // Mainnet MON/USDC as getMarket reports it.
        CrystalMarketParams {
            instrument: InstrumentId::from("CRYSTAL.MONUSDC"),
            market_address: algo_mm_venues::crystal::MON_USDC_MARKET.to_owned(),
            base_decimals: 18,
            quote_decimals: 6,
            scale_factor: 1_000_000_000_000_000_000_000,
            tick_size: 1,
            max_price: 1_000_000_000_000_000,
            min_size: 5_000_000,
            market_type: 1,
        }
    }

    #[test]
    fn tick_size_must_land_on_the_chain_price_grid() {
        assert!(check_tick_size(&mon_usdc(), 0.000001).is_ok());
        let error = check_tick_size(&mon_usdc(), 0.0000000001).unwrap_err();
        assert!(error.to_string().contains("venue.tick_size"), "{error}");
    }
}
