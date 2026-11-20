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

/// `value` uppercased, keeping only ASCII letters and digits: one part of an
/// instrument symbol. Refuses a value with none.
pub(crate) fn symbol_part(venue: &str, value: &str) -> Result<String, String> {
    let part: String = value
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .map(|ch| ch.to_ascii_uppercase())
        .collect();
    if part.is_empty() {
        return Err(format!("{venue} name {value:?} has no letters or digits"));
    }
    Ok(part)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_symbol_part_is_uppercase_letters_and_digits() {
        assert_eq!(symbol_part("V", "weETH").unwrap(), "WEETH");
        assert_eq!(symbol_part("V", "BRK.B").unwrap(), "BRKB");
        assert_eq!(symbol_part("V", "1000PEPE").unwrap(), "1000PEPE");
        assert!(symbol_part("V", "/-").is_err());
    }
}
