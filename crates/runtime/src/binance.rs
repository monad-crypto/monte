//! Assembling the Binance live venue (Spot or USD-M perpetual) from runtime
//! config and the environment.
//!
//! Market filters (`PRICE_FILTER`, `LOT_SIZE`, `NOTIONAL` / `MIN_NOTIONAL`)
//! are read from Binance's `exchangeInfo` at startup. Secrets come from
//! `api_key_env` (default `BINANCE_API_KEY`) and `api_secret_env` (default
//! `BINANCE_API_SECRET`) in `--secrets-env`; both HMAC-SHA256 secrets and
//! Ed25519 PKCS#8 PEM keys are supported. Startup claims a process lock on the
//! API key's SHA-256 hash so two live strategies cannot share one key.

use crate::RuntimeBuildError;
use crate::worker_venue::{WorkerLiveExecutionVenue, guard};
use algo_mm_config::{
    BinanceCategoryConfig, BinanceNetworkConfig, BinanceVenueConfig, VenueConfig,
};
use algo_mm_market_data::replay::units_per_step;
use algo_mm_strategy::OrderSizeRules;
use algo_mm_venues::binance::{
    BinanceLiveConfig, BinanceNetwork, Category, MarketDefinition, connect_binance_live_venue,
};
use algo_mm_venues::strategy_key;
use std::time::Duration;

/// Cancels are acknowledged within a round trip, with no chain to wait on.
const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

pub fn binance_venue_config(
    venue: &VenueConfig,
) -> Result<&BinanceVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Binance(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn binance_shutdown_grace(venue: &BinanceVenueConfig) -> Duration {
    venue
        .shutdown_grace_secs
        .map_or(DEFAULT_SHUTDOWN_GRACE, Duration::from_secs)
}

pub fn binance_network(venue: &BinanceVenueConfig) -> BinanceNetwork {
    match venue.network.unwrap_or_default() {
        BinanceNetworkConfig::Mainnet => BinanceNetwork::Mainnet,
        BinanceNetworkConfig::Testnet => BinanceNetwork::Testnet,
    }
}

pub fn binance_category(venue: &BinanceVenueConfig) -> Result<Category, String> {
    match venue.resolved_category() {
        Some(BinanceCategoryConfig::Spot) => Ok(Category::Spot),
        Some(BinanceCategoryConfig::Perp) => Ok(Category::Perp),
        None => Err("venue.category or a valid BINANCE.<symbol> instrument is required".to_owned()),
    }
}

/// Safe non-secret account label for wallet telemetry (`binance:<category>:<fp>`),
/// after confirming both API key and secret env vars are set.
pub fn binance_account_label(venue: &BinanceVenueConfig) -> Result<String, String> {
    let api_key = strategy_key::from_env_named(venue.api_key_env())?;
    let _api_secret = strategy_key::from_env_named(venue.api_secret_env())?;
    let category = binance_category(venue)?;
    let fp = strategy_key::api_key_fingerprint(&api_key);
    Ok(format!("binance:{}:{fp}", category.as_str()))
}

/// Binance order size rules from the market definition read at startup,
/// matching what simulation reads from recorded segments.
pub fn binance_order_rules(definition: &MarketDefinition) -> Result<OrderSizeRules, String> {
    let step: f64 = definition
        .step_size
        .parse()
        .map_err(|e| format!("invalid step_size {:?}: {e}", definition.step_size))?;
    let size_units = Some(
        units_per_step(step)
            .ok_or_else(|| format!("step_size {step} is not one over a whole number"))?,
    );
    let number = |text: &Option<String>| {
        text.as_deref()
            .and_then(|s| s.parse::<f64>().ok())
            .filter(|v| v.is_finite() && *v >= 0.0)
            .unwrap_or(0.0)
    };
    Ok(OrderSizeRules {
        size_units,
        min_notional: number(&definition.min_notional),
        min_quantity: number(&definition.min_qty),
    })
}

/// Connect to Binance (Spot or USD-M perpetual) and start the worker venue.
pub fn build_binance_live_venue(
    venue_config: &VenueConfig,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let venue = binance_venue_config(venue_config)?;
    let instrument = venue
        .instrument
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.instrument"))?;
    let tick_size = venue
        .tick_size
        .ok_or(RuntimeBuildError::MissingField("venue.tick_size"))?;
    let symbol = venue
        .symbol
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.symbol"))?;
    let category = binance_category(venue).map_err(venue_error)?;
    let leverage = match category {
        Category::Perp => Some(
            venue
                .leverage
                .ok_or(RuntimeBuildError::MissingField("venue.leverage"))? as u32,
        ),
        Category::Spot => None,
    };
    let network = binance_network(venue);
    let api_key = strategy_key::from_env_named(venue.api_key_env()).map_err(venue_error)?;
    let api_secret = strategy_key::from_env_named(venue.api_secret_env()).map_err(venue_error)?;

    // Claim an exclusive lock on this API key so two strategies cannot share it.
    crate::wallet_lock::claim_binance_api_key(&api_key)?;
    let rest_url = network.rest_url(category).to_owned();
    // Claim the account too, so two keys on one account cannot both trade it.
    // Only Spot's `/api/v3/account` names the account (`uid`); USD-M's account
    // endpoint does not, so a perp reads the same `uid` there with its key.
    // Spot and USD-M wallets are separate, so each category has its own lock.
    match category {
        Category::Spot => {
            if let Some(uid) =
                algo_mm_venues::binance::fetch_spot_account_uid(&rest_url, &api_key, &api_secret)
                    .map_err(venue_error)?
            {
                crate::wallet_lock::claim_binance_account("spot", uid)?;
            }
        }
        Category::Perp => match algo_mm_venues::binance::fetch_spot_account_uid(
            network.rest_url(Category::Spot),
            &api_key,
            &api_secret,
        ) {
            Ok(Some(uid)) => crate::wallet_lock::claim_binance_account("perp", uid)?,
            // A futures-only key (such as a USD-M testnet key) cannot read
            // the Spot account; the API key lock still holds.
            Ok(None) | Err(_) => eprintln!(
                "Binance: cannot read the account uid with this key, so only the API key \
                 is locked; do not run another key on this account"
            ),
        },
    }

    let (live, definition) = connect_binance_live_venue(BinanceLiveConfig {
        instrument,
        category,
        symbol,
        tick_size,
        leverage,
        rest_url,
        ws_api_url: network.ws_api_url(category).to_owned(),
        usdm_user_stream_url: (category == Category::Perp)
            .then(|| network.usdm_user_stream_url().to_owned()),
        api_key,
        api_secret,
    })
    .map_err(|error| venue_error(error.to_string()))?;

    let order_rules = binance_order_rules(&definition).map_err(venue_error)?;
    Ok((
        guard(
            live,
            venue.max_order_quantity,
            venue.max_order_quote_notional,
        ),
        order_rules,
    ))
}

fn venue_error(message: String) -> RuntimeBuildError {
    RuntimeBuildError::Venue(format!("Binance: {message}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn order_rules_come_from_market_definition() {
        let def = MarketDefinition {
            schema_version: 2,
            instrument: "BINANCE.BTCUSDT".into(),
            category: Category::Spot,
            symbol: "BTCUSDT".into(),
            base: "BTC".into(),
            quote: "USDT".into(),
            tick_size: "0.01000000".into(),
            step_size: "0.00001000".into(),
            min_qty: Some("0.00001000".into()),
            min_notional: Some("5.00000000".into()),
        };
        let rules = binance_order_rules(&def).unwrap();
        assert_eq!(rules.size_units, Some(100_000.0));
        assert_eq!(rules.min_quantity, 0.00001);
        assert_eq!(rules.min_notional, 5.0);
        assert!(!rules.meets_minimum(0.00001, 100_000.0));
        assert!(rules.meets_minimum(0.0001, 100_000.0));
    }
}
