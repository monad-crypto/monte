//! What the market definition resolvers share: a JSON GET of a venue's public
//! API that keeps the venue's own error body, and the character rule every
//! instrument symbol follows.

/// GET `url` and parse its JSON body. A failed status reports the body,
/// where these venues say which symbol they refused. Some venues refuse a
/// request without a user agent, so this sends a generic one.
pub(crate) async fn get_json<T: serde::de::DeserializeOwned>(
    http: &reqwest::Client,
    venue: &str,
    url: &str,
) -> Result<T, String> {
    let response = http
        .get(url)
        .header(reqwest::header::USER_AGENT, "algo-mm-market-data")
        .send()
        .await
        .map_err(|error| format!("{venue} request {url} failed: {error}"))?;
    let status = response.status();
    let body = response
        .text()
        .await
        .map_err(|error| format!("{venue} request {url} failed: {error}"))?;
    if !status.is_success() {
        return Err(format!("{venue} request {url} failed: {status}: {body}"));
    }
    serde_json::from_str(&body).map_err(|error| format!("bad {venue} response from {url}: {error}"))
}

/// Whether `symbol` is a non-empty run of uppercase ASCII letters and digits,
/// which is all an instrument symbol may hold.
pub(crate) fn is_symbol(symbol: &str) -> bool {
    !symbol.is_empty()
        && symbol
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
}

/// The part of an instrument ID after its first dot, or the whole ID if it
/// has none: `BTCUSDT` for `BINANCE.BTCUSDT`.
pub(crate) fn instrument_symbol(instrument: &str) -> &str {
    instrument
        .split_once('.')
        .map_or(instrument, |(_, symbol)| symbol)
}

/// One part of an instrument symbol, from a venue's spelling.
pub(crate) use crate::evm::market_definition::symbol_part;

/// Refuses two markets resolving to one instrument ID.
pub(crate) use crate::evm::market_definition::DistinctNames;
