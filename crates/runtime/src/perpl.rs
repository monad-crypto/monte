//! Assembling the Perpl live venue from runtime config and the environment.
//!
//! The market ID comes from the market list recording uses, so order entry
//! trades the book the strategy's data comes from; its units come from chain.
//! The config supplies only the tick, the leverage, and limits. Secrets come
//! from the environment (see [`crate::onchain`]). The key's wallet needs a
//! Perpl account with collateral deposited.

use crate::RuntimeBuildError;
use crate::onchain::{self, OnchainSecrets};
use crate::worker_venue::{WorkerLiveExecutionVenue, guard};
use algo_mm_config::{PerplVenueConfig, VenueConfig};
use algo_mm_strategy::OrderSizeRules;
use algo_mm_venues::perpl::{
    DEFAULT_EXCHANGE, PerplExecutionVenue, PerplLiveSettings, PerplMarketParams,
    PerplMinimumAmounts, PerplRpcConfig, spawn_perpl_live_venue,
};
use std::time::Duration;

pub fn perpl_venue_config(venue: &VenueConfig) -> Result<&PerplVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Perpl(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn perpl_shutdown_grace(venue: &PerplVenueConfig) -> Duration {
    onchain::shutdown_grace(venue.shutdown_grace_secs)
}

/// Connect to Perpl and start the venue. Refuses an account that is missing,
/// frozen, or has pending transactions, and cancels the orders it already
/// rests on the perpetual before the strategy sends any. Returns the venue
/// and the perpetual's size rules.
pub fn build_perpl_live_venue(
    venue_config: &VenueConfig,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let venue = perpl_venue_config(venue_config)?;
    let instrument = venue
        .instrument
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.instrument"))?;
    let tick_size = venue
        .tick_size
        .ok_or(RuntimeBuildError::MissingField("venue.tick_size"))?;
    let leverage_hdths = leverage_hdths(
        venue
            .leverage
            .ok_or(RuntimeBuildError::MissingField("venue.leverage"))?,
    )?;
    let perp_id = algo_mm_market_data::perpl::market_id(instrument.as_str()).ok_or_else(|| {
        RuntimeBuildError::InvalidField {
            field: "venue.instrument",
            message: format!("{instrument} is not in Perpl's market list"),
        }
    })?;
    let exchange_address = venue
        .exchange_address
        .clone()
        .unwrap_or_else(|| DEFAULT_EXCHANGE.to_owned());
    let secrets = OnchainSecrets::claim("Perpl", venue_config.private_key_env())?;

    let params = PerplMarketParams::fetch(&secrets.rpc_url, &exchange_address, perp_id, instrument)
        .map_err(venue_error)?;
    check_tick_size(&params, tick_size)?;
    let order_rules = crate::order_rules::perpl_order_rules(&params);
    warn_of_minimum_amounts(
        PerplMinimumAmounts::fetch(&secrets.rpc_url, &params, &exchange_address)
            .map_err(venue_error)?,
    );
    let rpc_config = PerplRpcConfig {
        rpc_url: secrets.rpc_url,
        private_key_hex: secrets.private_key_hex,
        exchange_address,
        fees: secrets.fees,
        pending_timeout: onchain::pending_timeout(venue.pending_timeout_secs),
    };
    let execution =
        PerplExecutionVenue::from_rpc(rpc_config, params, leverage_hdths).map_err(venue_error)?;
    let live =
        spawn_perpl_live_venue(execution, PerplLiveSettings::default()).map_err(venue_error)?;
    Ok((
        guard(
            live,
            venue.max_order_quantity,
            venue.max_order_quote_notional,
        ),
        order_rules,
    ))
}

/// The strategy sizes no order by Perpl's minimum amounts, which differ for
/// orders that open and close a position and were zero when this was
/// written. Say so if the exchange sets one, as its orders may then be
/// refused.
fn warn_of_minimum_amounts(minimums: PerplMinimumAmounts) {
    if minimums.post > 0.0 || minimums.settle > 0.0 {
        eprintln!(
            "Perpl sets a minimum order amount (post {}, settle {} collateral) the strategy does \
             not size orders by; orders under it will be refused",
            minimums.post, minimums.settle
        );
    }
}

/// The exchange takes leverage in hundredths.
fn leverage_hdths(leverage: f64) -> Result<u128, RuntimeBuildError> {
    let hdths = (leverage * 100.0).round();
    if !leverage.is_finite() || hdths < 1.0 || (hdths - leverage * 100.0).abs() > 1e-6 {
        return Err(RuntimeBuildError::InvalidField {
            field: "venue.leverage",
            message: format!("{leverage} is not a positive whole number of hundredths"),
        });
    }
    Ok(hdths as u128)
}

/// Every price the strategy can quote is a multiple of `tick_size`, so the
/// tick itself must land on the market's price grid.
fn check_tick_size(params: &PerplMarketParams, tick_size: f64) -> Result<(), RuntimeBuildError> {
    params
        .raw_price(tick_size)
        .map(|_| ())
        .map_err(|error| RuntimeBuildError::InvalidField {
            field: "venue.tick_size",
            message: format!(
                "{tick_size} is not on this market's price grid of {} decimals ({error})",
                params.price_decimals
            ),
        })
}

fn venue_error(error: algo_mm_execution::ExecutionError) -> RuntimeBuildError {
    RuntimeBuildError::Venue(format!("Perpl: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use algo_mm_core::InstrumentId;

    fn mon() -> PerplMarketParams {
        // Mainnet MON as getPerpetualInfo reports it.
        PerplMarketParams {
            instrument: InstrumentId::from("PERPL.MONAUSDP"),
            perp_id: 10,
            price_decimals: 6,
            lot_decimals: 0,
            collateral_decimals: 6,
        }
    }

    #[test]
    fn tick_size_must_land_on_the_price_grid() {
        assert!(check_tick_size(&mon(), 0.000001).is_ok());
        assert!(check_tick_size(&mon(), 0.00001).is_ok());
        let error = check_tick_size(&mon(), 0.0000001).unwrap_err();
        assert!(error.to_string().contains("venue.tick_size"), "{error}");
    }

    #[test]
    fn leverage_is_sent_in_hundredths() {
        assert_eq!(leverage_hdths(5.0).unwrap(), 500);
        assert_eq!(leverage_hdths(2.5).unwrap(), 250);
        assert!(leverage_hdths(2.505).is_err());
        assert!(leverage_hdths(0.0).is_err());
    }
}
