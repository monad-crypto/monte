//! Assembling the Kraken Spot live venue from runtime config and the
//! environment.
//!
//! The pair's precisions, tick size, and minimums (`ordermin`, `costmin`) come
//! from Kraken's `AssetPairs`; the config names the instrument, its websocket
//! v2 pair (`native_id`), its tick, and `target_base_quantity`. The two
//! credentials come from the `--secrets-env` file: the public API key
//! (`api_key_env`, default `KRAKEN_API_KEY`) and the base64 API secret
//! (`private_key_env`, default `STRATEGY_PRIVATE_KEY`). Startup refuses an API
//! key another live strategy already holds.

use crate::RuntimeBuildError;
use crate::order_rules::kraken_order_rules;
use crate::worker_venue::{WorkerLiveExecutionVenue, guard};
use algo_mm_config::{KrakenVenueConfig, VenueConfig};
use algo_mm_strategy::OrderSizeRules;
use algo_mm_venues::kraken::{
    DEFAULT_REST_URL, DEFAULT_WS_AUTH_URL, KrakenCredentials, KrakenLiveConfig,
    api_key_fingerprint, connect_kraken_live_venue,
};
use algo_mm_venues::strategy_key;
use std::time::Duration;

/// Cancels are acknowledged within a WebSocket round trip.
const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

pub fn kraken_venue_config(venue: &VenueConfig) -> Result<&KrakenVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Kraken(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn kraken_shutdown_grace(venue: &KrakenVenueConfig) -> Duration {
    venue
        .shutdown_grace_secs
        .map_or(DEFAULT_SHUTDOWN_GRACE, Duration::from_secs)
}

/// Read and validate Kraken's API key and base64 API secret from the
/// environment variables configured on `venue_config`.
pub fn kraken_credentials(venue_config: &VenueConfig) -> Result<KrakenCredentials, String> {
    let VenueConfig::Kraken(venue) = venue_config else {
        return Err(format!("expected Kraken venue, got {}", venue_config.venue_type()));
    };
    let api_key = strategy_key::from_env_named(venue.api_key_env())?;
    let api_secret = strategy_key::from_env_named(venue_config.private_key_env())?;
    KrakenCredentials::new(&api_key, &api_secret)
}

/// Non-secret account identifier for wallet telemetry and locks: a short
/// SHA-256 fingerprint of the API key.
pub fn kraken_account(venue_config: &VenueConfig) -> Result<String, String> {
    let creds = kraken_credentials(venue_config)?;
    Ok(format!("kraken:{}", api_key_fingerprint(creds.api_key())))
}

/// Connect to Kraken Spot and start the venue. Startup checks the pair and
/// tick, cancels any orders resting on the pair, reads the starting base
/// balance, and subscribes to `executions`; it places no order.
pub fn build_kraken_live_venue(
    venue_config: &VenueConfig,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let venue = kraken_venue_config(venue_config)?;
    let instrument = venue
        .instrument
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.instrument"))?;
    let tick_size = venue
        .tick_size
        .ok_or(RuntimeBuildError::MissingField("venue.tick_size"))?;
    let pair = venue
        .native_id
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.native_id"))?;
    let api_key = strategy_key::from_env_named(venue.api_key_env()).map_err(venue_error)?;
    let api_secret_b64 =
        strategy_key::from_env_named(venue_config.private_key_env()).map_err(venue_error)?;
    // Validate credentials before claiming the lock or connecting.
    KrakenCredentials::new(&api_key, &api_secret_b64).map_err(venue_error)?;
    let fingerprint = api_key_fingerprint(&api_key);
    crate::wallet_lock::claim_kraken_api_key(&fingerprint)?;

    let (live, definition) = connect_kraken_live_venue(KrakenLiveConfig {
        instrument,
        pair,
        tick_size,
        rest_url: DEFAULT_REST_URL.to_owned(),
        websocket_url: DEFAULT_WS_AUTH_URL.to_owned(),
        api_key,
        api_secret_b64,
    })
    .map_err(|error| venue_error(error.to_string()))?;
    let order_rules = kraken_order_rules(&definition);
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
    RuntimeBuildError::Venue(format!("Kraken: {message}"))
}
