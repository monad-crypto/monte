//! Assembling the Crystal live venue from runtime config and the environment.
//!
//! Market parameters come from chain; the config supplies only what the chain
//! cannot say. Secrets come from the environment (the `--secrets-env` file):
//!
//! - `CRYSTAL_RPC_URL`, else `RPC_URL`
//! - `STRATEGY_PRIVATE_KEY`: this strategy's own key. The venue stops if the
//!   account's nonce moves under it, and startup refuses a wallet another live
//!   strategy holds.
//! - `CRYSTAL_MAX_FEE_PER_GAS_WEI` and `CRYSTAL_MAX_PRIORITY_FEE_PER_GAS_WEI`

use crate::RuntimeBuildError;
use algo_mm_config::{CrystalVenueConfig, RuntimeConfig, VenueConfig};
use algo_mm_execution::{ExecutionLimits, GuardedExecutionVenue};
use algo_mm_venues::crystal::{
    CrystalExecutionVenue, CrystalLiveSettings, CrystalLiveVenue, CrystalMarketParams,
    CrystalRpcConfig, DEFAULT_ROUTER, spawn_crystal_live_venue,
};
use algo_mm_venues::strategy_key;
use std::env;
use std::time::Duration;

/// The Crystal venue as the live runner drives it: off-thread, behind limits.
pub type CrystalLiveExecutionVenue = GuardedExecutionVenue<CrystalLiveVenue>;

const DEFAULT_GAS_LIMIT_CAP: u64 = 1_000_000;
const DEFAULT_PENDING_TIMEOUT: Duration = Duration::from_secs(30);
/// Confirmations make cancels slower to land than on Kuru, so wait longer.
const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(30);

pub fn crystal_venue_config(
    config: &RuntimeConfig,
) -> Result<&CrystalVenueConfig, RuntimeBuildError> {
    match &config.venue {
        VenueConfig::Crystal(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn crystal_execution_limits(venue: &CrystalVenueConfig) -> ExecutionLimits {
    ExecutionLimits {
        max_base_quantity: venue.max_order_quantity,
        max_quote_notional: venue.max_order_quote_notional,
    }
}

pub fn crystal_shutdown_grace(venue: &CrystalVenueConfig) -> Duration {
    venue
        .shutdown_grace_secs
        .map_or(DEFAULT_SHUTDOWN_GRACE, Duration::from_secs)
}

/// Connect to Crystal and start the venue. Read-only until the strategy sends
/// an order: the startup checks refuse an account with resting cloid orders or
/// pending transactions.
pub fn build_crystal_live_venue(
    config: &RuntimeConfig,
) -> Result<CrystalLiveExecutionVenue, RuntimeBuildError> {
    let venue = crystal_venue_config(config)?;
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
    let confirmations = venue
        .confirmations
        .ok_or(RuntimeBuildError::MissingField("venue.confirmations"))?;
    let router_address = venue
        .router_address
        .clone()
        .unwrap_or_else(|| DEFAULT_ROUTER.to_owned());
    let secrets = CrystalSecrets::from_env()?;
    let address = strategy_key::address(&secrets.private_key_hex)
        .map_err(|error| RuntimeBuildError::Venue(format!("Crystal: {error}")))?;
    crate::wallet_lock::claim(&address)?;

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
        confirmations,
        gas_limit_cap: venue.gas_limit_cap.unwrap_or(DEFAULT_GAS_LIMIT_CAP),
        max_fee_per_gas: secrets.max_fee_per_gas,
        max_priority_fee_per_gas: secrets.max_priority_fee_per_gas,
        pending_timeout: venue
            .pending_timeout_secs
            .map_or(DEFAULT_PENDING_TIMEOUT, Duration::from_secs),
    };
    let execution = CrystalExecutionVenue::from_rpc(rpc_config, params, deposited_balances)
        .map_err(venue_error)?;
    let live =
        spawn_crystal_live_venue(execution, CrystalLiveSettings::default()).map_err(venue_error)?;
    Ok(GuardedExecutionVenue::new(
        live,
        "Crystal",
        crystal_execution_limits(venue),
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

/// Deliberately no `Debug`: it holds the signing key.
struct CrystalSecrets {
    rpc_url: String,
    private_key_hex: String,
    max_fee_per_gas: u128,
    max_priority_fee_per_gas: u128,
}

impl CrystalSecrets {
    fn from_env() -> Result<Self, RuntimeBuildError> {
        Ok(Self {
            rpc_url: env_any(&["CRYSTAL_RPC_URL", "RPC_URL"])?,
            private_key_hex: strategy_key::from_env()
                .map_err(|error| RuntimeBuildError::Venue(format!("Crystal: {error}")))?,
            max_fee_per_gas: env_wei("CRYSTAL_MAX_FEE_PER_GAS_WEI")?,
            max_priority_fee_per_gas: env_wei("CRYSTAL_MAX_PRIORITY_FEE_PER_GAS_WEI")?,
        })
    }
}

fn env_any(keys: &[&'static str]) -> Result<String, RuntimeBuildError> {
    keys.iter()
        .find_map(|key| env::var(key).ok().filter(|value| !value.trim().is_empty()))
        .ok_or_else(|| {
            RuntimeBuildError::Venue(format!(
                "Crystal: {} is not set; add it to the --secrets-env file",
                keys.join(" or ")
            ))
        })
}

fn env_wei(key: &'static str) -> Result<u128, RuntimeBuildError> {
    let value = env_any(&[key])?;
    value
        .trim()
        .parse::<u128>()
        .map_err(|_| RuntimeBuildError::InvalidField {
            field: key,
            message: format!("must be an integer number of wei, got {value}"),
        })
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
