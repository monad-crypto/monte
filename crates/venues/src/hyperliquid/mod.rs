//! Hyperliquid market definitions: what a coin is, looked up from the venue's
//! info API, and the instrument ID every installation gives it.
//!
//! A host names the markets it wants by Hyperliquid coin: `MON` and `BTC` for
//! perps on the main dex, `xyz:ANT` for a perp on a builder-deployed dex, and
//! `@107` or `PURR/USDC` for a spot pair. Everything else, including the
//! instrument ID, is derived here, so a host never configures a name and two
//! installations sharing a bucket always agree on one.
//!
//! The naming rule:
//!
//! - a main-dex perp is base, collateral token, `P`: `MON` is `MONUSDCP`;
//! - a builder-dex perp is the same under its dex as a namespace: `flx:TSLA`
//!   is `FLX.TSLAUSDCP`, so the same ticker listed on several dexes never
//!   shares a name. The instrument ID is then `HYPERLIQUID.FLX.TSLAUSDCP`:
//!   its symbol is everything after the first dot;
//! - a spot pair is base token, quote token: `@107` (HYPE/USDC) is `HYPEUSDC`.
//!
//! Every part is uppercased and keeps only ASCII letters and digits; the dot
//! after a dex is the only other character a symbol holds. The rule has no
//! exceptions: every market already recorded, including the builder-dex ones,
//! is named by it, which a test pins.
//!
//! Order entry lives in the submodules: `live` runs the session, `orders`
//! holds the order state, `units` writes prices and sizes, and `signing` and
//! `wire` sign actions as the exchange verifies them.

mod live;
#[cfg(test)]
mod order_entry_tests;
mod orders;
mod signing;
mod units;
mod wire;

pub use live::{HyperliquidLiveConfig, connect_hyperliquid_live_venue};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

/// The instrument ID prefix.
pub const VENUE: &str = "HYPERLIQUID";
/// The production info API.
pub const DEFAULT_INFO_URL: &str = "https://api.hyperliquid.xyz/info";

/// A Hyperliquid deployment: mainnet is production.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HyperliquidNetwork {
    #[default]
    Mainnet,
    Testnet,
}

impl HyperliquidNetwork {
    /// The API root, serving `/info` and `/exchange`.
    pub fn api_url(self) -> &'static str {
        match self {
            Self::Mainnet => "https://api.hyperliquid.xyz",
            Self::Testnet => "https://api.hyperliquid-testnet.xyz",
        }
    }

    pub fn info_url(self) -> String {
        format!("{}/info", self.api_url())
    }

    pub fn websocket_url(self) -> &'static str {
        match self {
            Self::Mainnet => "wss://api.hyperliquid.xyz/ws",
            Self::Testnet => "wss://api.hyperliquid-testnet.xyz/ws",
        }
    }
}
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketKind {
    Perp,
    Spot,
}

/// Everything needed to read one Hyperliquid market's recording, as the info
/// API described it when the market was resolved. Recorders write it into
/// each segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `HYPERLIQUID.<symbol>`.
    pub instrument: String,
    /// The coin as the websocket and info API name it.
    pub coin: String,
    pub kind: MarketKind,
    /// The builder dex a perp lists on; `None` for the main dex and spot.
    pub dex: Option<String>,
    /// The base token or perp asset name, as the venue spells it.
    pub base: String,
    /// The spot quote token, or the perp dex's collateral token.
    pub quote: String,
    /// Decimals a size may have.
    pub sz_decimals: u32,
    /// Decimals a price may have: 6 less `sz_decimals` for perps, 8 less for
    /// spot. Prices are also limited to five significant figures.
    pub max_price_decimals: u32,
}

impl MarketDefinition {
    /// The part of the instrument ID after the first dot, dex included:
    /// `XYZ.TSLAUSDCP`.
    pub fn symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }
}

/// The builder dex a coin names, if any: `xyz` for `xyz:ANT`.
pub fn coin_dex(coin: &str) -> Option<&str> {
    coin.split_once(':').map(|(dex, _)| dex)
}

/// Whether a coin names a spot pair: `@107`, or `PURR/USDC`.
pub fn is_spot_coin(coin: &str) -> bool {
    coin.starts_with('@') || coin.contains('/')
}

/// A perp dex's `meta` response: its assets and its collateral token.
#[derive(Clone, Debug, Deserialize)]
pub struct PerpMeta {
    pub universe: Vec<PerpAsset>,
    #[serde(rename = "collateralToken", default)]
    pub collateral_token: u32,
}

#[derive(Clone, Debug, Deserialize)]
pub struct PerpAsset {
    pub name: String,
    #[serde(rename = "szDecimals")]
    pub sz_decimals: u32,
    /// The most leverage the venue allows on it. Order entry reads it; it is
    /// not part of the market's definition.
    #[serde(rename = "maxLeverage", default)]
    pub max_leverage: Option<u32>,
    #[serde(rename = "isDelisted", default)]
    pub is_delisted: bool,
}

/// The `spotMeta` response.
#[derive(Clone, Debug, Deserialize)]
pub struct SpotMeta {
    pub universe: Vec<SpotPair>,
    pub tokens: Vec<SpotToken>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct SpotPair {
    pub name: String,
    pub tokens: [u32; 2],
}

#[derive(Clone, Debug, Deserialize)]
pub struct SpotToken {
    pub name: String,
    pub index: u32,
    #[serde(rename = "szDecimals")]
    pub sz_decimals: u32,
}

impl SpotMeta {
    fn token(&self, index: u32) -> Result<&SpotToken, String> {
        self.tokens
            .iter()
            .find(|token| token.index == index)
            .ok_or_else(|| format!("Hyperliquid spotMeta has no token {index}"))
    }
}

/// The definitions of `coins`, in order, from the info API responses: the
/// `spotMeta` and the `meta` of every dex the coins name (`""` for the main
/// dex). Refuses a coin the venue does not list and two coins given one name.
pub fn resolve(
    coins: &[String],
    spot: &SpotMeta,
    perps: &BTreeMap<String, PerpMeta>,
) -> Result<Vec<MarketDefinition>, String> {
    let mut names = crate::market_rest::DistinctNames::new("Hyperliquid coins");
    coins
        .iter()
        .map(|coin| {
            let definition = if is_spot_coin(coin) {
                resolve_spot(coin, spot)?
            } else {
                resolve_perp(coin, spot, perps)?
            };
            names.insert(&definition.instrument, coin)?;
            Ok(definition)
        })
        .collect()
}

fn resolve_perp(
    coin: &str,
    spot: &SpotMeta,
    perps: &BTreeMap<String, PerpMeta>,
) -> Result<MarketDefinition, String> {
    let dex = coin_dex(coin);
    let meta = perps
        .get(dex.unwrap_or(""))
        .ok_or_else(|| format!("no Hyperliquid meta for the dex of {coin}"))?;
    let asset = meta
        .universe
        .iter()
        .find(|asset| asset.name == coin)
        .ok_or_else(|| format!("Hyperliquid lists no perp {coin}"))?;
    let base = coin.split_once(':').map_or(coin, |(_, base)| base);
    let quote = spot.token(meta.collateral_token)?.name.clone();
    let mut symbol = format!("{}{}P", symbol_part(base)?, symbol_part(&quote)?);
    if let Some(dex) = dex {
        symbol = format!("{}.{symbol}", symbol_part(dex)?);
    }
    Ok(MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: format!("{VENUE}.{symbol}"),
        coin: coin.to_owned(),
        kind: MarketKind::Perp,
        dex: dex.map(str::to_owned),
        base: base.to_owned(),
        quote,
        sz_decimals: asset.sz_decimals,
        max_price_decimals: 6u32.saturating_sub(asset.sz_decimals),
    })
}

fn resolve_spot(coin: &str, spot: &SpotMeta) -> Result<MarketDefinition, String> {
    let pair = spot
        .universe
        .iter()
        .find(|pair| pair.name == coin)
        .ok_or_else(|| format!("Hyperliquid lists no spot pair {coin}"))?;
    let base = spot.token(pair.tokens[0])?;
    let quote = spot.token(pair.tokens[1])?;
    let symbol = format!("{}{}", symbol_part(&base.name)?, symbol_part(&quote.name)?);
    Ok(MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: format!("{VENUE}.{symbol}"),
        coin: coin.to_owned(),
        kind: MarketKind::Spot,
        dex: None,
        base: base.name.clone(),
        quote: quote.name.clone(),
        sz_decimals: base.sz_decimals,
        max_price_decimals: 8u32.saturating_sub(base.sz_decimals),
    })
}

fn symbol_part(value: &str) -> Result<String, String> {
    crate::market_rest::symbol_part("Hyperliquid", value)
}

/// Look `coins` up on the info API at `info_url` and resolve them.
pub async fn fetch_definitions(
    http: &reqwest::Client,
    info_url: &str,
    coins: &[String],
) -> Result<Vec<MarketDefinition>, String> {
    let (spot, perps) = fetch_metas(http, info_url, coins).await?;
    resolve(coins, &spot, &perps)
}

/// The info API responses [`resolve`] reads for `coins`: the `spotMeta`, and
/// the `meta` of every dex they name (`""` for the main dex).
pub async fn fetch_metas(
    http: &reqwest::Client,
    info_url: &str,
    coins: &[String],
) -> Result<(SpotMeta, BTreeMap<String, PerpMeta>), String> {
    let spot: SpotMeta = post_info(http, info_url, json!({ "type": "spotMeta" })).await?;
    let dexes: BTreeSet<&str> = coins
        .iter()
        .filter(|coin| !is_spot_coin(coin))
        .map(|coin| coin_dex(coin).unwrap_or(""))
        .collect();
    let mut perps = BTreeMap::new();
    for dex in dexes {
        let request = if dex.is_empty() {
            json!({ "type": "meta" })
        } else {
            json!({ "type": "meta", "dex": dex })
        };
        perps.insert(dex.to_owned(), post_info(http, info_url, request).await?);
    }
    Ok((spot, perps))
}

async fn post_info<T: serde::de::DeserializeOwned>(
    http: &reqwest::Client,
    info_url: &str,
    request: Value,
) -> Result<T, String> {
    let response = http
        .post(info_url)
        .json(&request)
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(|error| format!("Hyperliquid info request {request} failed: {error}"))?;
    response
        .json()
        .await
        .map_err(|error| format!("bad Hyperliquid info response to {request}: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each market recorded before definitions were resolved, with the name
    /// (symbol) its segments carry: test data, from the retired
    /// checked-in config, which this pins every name to.
    fn recorded_config() -> Value {
        json!({
            "markets": [
                {"coin": "MON", "symbol": "MONUSDCP"},
                {"coin": "BTC", "symbol": "BTCUSDCP"},
                {"coin": "ETH", "symbol": "ETHUSDCP"},
                {"coin": "@107", "symbol": "HYPEUSDC"},
                {"coin": "HYPE", "symbol": "HYPEUSDCP"},
                {"coin": "SOL", "symbol": "SOLUSDCP"},
                {"coin": "xyz:GOLD", "symbol": "XYZ.GOLDUSDCP"},
                {"coin": "xyz:ANT", "symbol": "XYZ.ANTUSDCP"}
            ]
        })
    }

    /// Trimmed from the live `spotMeta`, `meta`, and `meta` for `xyz`.
    fn spot() -> SpotMeta {
        serde_json::from_value(json!({
            "universe": [
                {"name": "PURR/USDC", "tokens": [1, 0], "index": 0, "isCanonical": true},
                {"name": "@107", "tokens": [150, 0], "index": 107, "isCanonical": false}
            ],
            "tokens": [
                {"name": "USDC", "szDecimals": 8, "weiDecimals": 8, "index": 0},
                {"name": "PURR", "szDecimals": 0, "weiDecimals": 5, "index": 1},
                {"name": "HYPE", "szDecimals": 2, "weiDecimals": 8, "index": 150}
            ]
        }))
        .unwrap()
    }

    fn perps() -> BTreeMap<String, PerpMeta> {
        let main = json!({
            "universe": [
                {"szDecimals": 5, "name": "BTC", "maxLeverage": 40},
                {"szDecimals": 4, "name": "ETH", "maxLeverage": 25},
                {"szDecimals": 2, "name": "SOL", "maxLeverage": 20},
                {"szDecimals": 2, "name": "HYPE", "maxLeverage": 10},
                {"szDecimals": 0, "name": "MON", "maxLeverage": 5},
                {"szDecimals": 0, "name": "kPEPE", "maxLeverage": 10}
            ],
            "collateralToken": 0
        });
        let xyz = json!({
            "universe": [
                {"szDecimals": 3, "name": "xyz:TSLA", "maxLeverage": 20},
                {"szDecimals": 4, "name": "xyz:GOLD", "maxLeverage": 25},
                {"szDecimals": 2, "name": "xyz:ANT", "maxLeverage": 10}
            ],
            "collateralToken": 0
        });
        BTreeMap::from([
            (String::new(), serde_json::from_value(main).unwrap()),
            ("xyz".to_owned(), serde_json::from_value(xyz).unwrap()),
        ])
    }

    fn instruments(coins: &[&str]) -> Result<Vec<String>, String> {
        let coins: Vec<String> = coins.iter().map(|coin| (*coin).to_owned()).collect();
        Ok(resolve(&coins, &spot(), &perps())?
            .into_iter()
            .map(|definition| definition.instrument)
            .collect())
    }

    /// Every market recorded before definitions were resolved keeps its name.
    /// These are the entries of the retired Hyperliquid config.
    #[test]
    fn markets_recorded_before_the_rule_keep_their_names() {
        let config: Value = recorded_config();
        for market in config["markets"].as_array().unwrap() {
            let coin = market["coin"].as_str().unwrap();
            let symbol = market["symbol"].as_str().unwrap();
            assert_eq!(
                instruments(&[coin]).unwrap(),
                vec![format!("HYPERLIQUID.{symbol}")],
                "{coin}"
            );
        }
    }

    #[test]
    fn builder_dex_perps_carry_their_dex() {
        assert_eq!(
            instruments(&["xyz:TSLA", "kPEPE"]).unwrap(),
            vec!["HYPERLIQUID.XYZ.TSLAUSDCP", "HYPERLIQUID.KPEPEUSDCP"]
        );
    }

    #[test]
    fn spot_pairs_are_named_for_their_tokens() {
        assert_eq!(
            instruments(&["PURR/USDC"]).unwrap(),
            vec!["HYPERLIQUID.PURRUSDC"]
        );
    }

    #[test]
    fn a_definition_records_what_reading_the_market_needs() {
        let coins = vec!["xyz:ANT".to_owned(), "@107".to_owned()];
        let definitions = resolve(&coins, &spot(), &perps()).unwrap();
        assert_eq!(
            definitions[0],
            MarketDefinition {
                schema_version: 1,
                instrument: "HYPERLIQUID.XYZ.ANTUSDCP".to_owned(),
                coin: "xyz:ANT".to_owned(),
                kind: MarketKind::Perp,
                dex: Some("xyz".to_owned()),
                base: "ANT".to_owned(),
                quote: "USDC".to_owned(),
                sz_decimals: 2,
                max_price_decimals: 4,
            }
        );
        assert_eq!(definitions[1].kind, MarketKind::Spot);
        assert_eq!(definitions[1].sz_decimals, 2);
        assert_eq!(definitions[1].max_price_decimals, 6);
        assert_eq!(definitions[1].symbol(), "HYPEUSDC");
    }

    #[test]
    fn an_unlisted_coin_is_refused() {
        for coin in ["NOPE", "xyz:NOPE", "@9999", "abc:TSLA"] {
            assert!(instruments(&[coin]).is_err(), "{coin}");
        }
    }

    #[test]
    fn two_coins_given_one_name_are_refused() {
        let error = instruments(&["MON", "MON"]).unwrap_err();
        assert!(
            error.contains("would both be HYPERLIQUID.MONUSDCP"),
            "{error}"
        );
    }

    /// The live info API still names every recorded market as before. Run
    /// with `cargo test -p algo-mm-venues -- --ignored live_api`.
    #[tokio::test]
    #[ignore = "calls the live Hyperliquid API"]
    async fn live_api_names_recorded_markets_as_before() {
        let config: Value = recorded_config();
        let markets = config["markets"].as_array().unwrap();
        let coins: Vec<String> = markets
            .iter()
            .map(|market| market["coin"].as_str().unwrap().to_owned())
            .collect();
        let definitions = fetch_definitions(&reqwest::Client::new(), DEFAULT_INFO_URL, &coins)
            .await
            .unwrap();
        for (market, definition) in markets.iter().zip(&definitions) {
            assert_eq!(definition.symbol(), market["symbol"].as_str().unwrap());
        }
    }
}
