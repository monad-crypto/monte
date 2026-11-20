//! Binance market definitions: what a spot or USD-M perpetual symbol is,
//! looked up from the venue's `exchangeInfo`, and the instrument ID every
//! installation gives it.
//!
//! A host names the markets it wants by category and Binance symbol:
//! `{"category": "spot", "symbol": "BTCUSDT"}`, or `"perp"` for the USD-M
//! perpetual. The symbol alone does not name a market, since spot and USD-M
//! list the same symbols.
//!
//! The naming rule: a spot market is its symbol, a perpetual its symbol and
//! `P`: spot `BTCUSDT` is `BINANCE.BTCUSDT`, the perpetual `BINANCE.BTCUSDTP`.
//! A symbol must be uppercase ASCII letters and digits. The rule has no
//! exceptions; a test pins every market already recorded.

use crate::market_rest::{get_json, is_symbol};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// The instrument ID prefix.
pub const VENUE: &str = "BINANCE";
pub const DEFAULT_SPOT_REST_URL: &str = "https://api.binance.com";
pub const DEFAULT_USDM_REST_URL: &str = "https://fapi.binance.com";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

/// Which Binance market a symbol names: spot, or the USD-M perpetual.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Category {
    Spot,
    Perp,
}

impl Category {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::Perp => "perp",
        }
    }
}

/// A market as a host lists it: one entry of a Binance recorder's recorded
/// instruments file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketId {
    pub category: Category,
    /// As Binance spells it: `BTCUSDT`.
    pub symbol: String,
}

/// Everything needed to read one Binance market's recording, as
/// `exchangeInfo` described it when the market was resolved. Recorders write
/// it into each segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `BINANCE.<symbol>`.
    pub instrument: String,
    /// The market's kind; with `symbol`, its native ID.
    pub category: Category,
    pub symbol: String,
    pub base: String,
    pub quote: String,
    /// The `PRICE_FILTER` tick size, as Binance writes it.
    pub tick_size: String,
    /// The `LOT_SIZE` step size, in base units on spot and USD-M alike.
    pub step_size: String,
}

impl MarketDefinition {
    /// The part of the instrument ID after the dot.
    pub fn instrument_symbol(&self) -> &str {
        self.instrument
            .split_once('.')
            .map_or(self.instrument.as_str(), |(_, symbol)| symbol)
    }
}

/// The instrument ID the naming rule gives a market.
pub fn instrument_id(market: &MarketId) -> Result<String, String> {
    if !is_symbol(&market.symbol) {
        return Err(format!(
            "Binance symbol {:?} is not uppercase ASCII letters and digits",
            market.symbol
        ));
    }
    Ok(match market.category {
        Category::Spot => format!("{VENUE}.{}", market.symbol),
        Category::Perp => format!("{VENUE}.{}P", market.symbol),
    })
}

/// An `exchangeInfo` response, spot (`/api/v3`) or USD-M (`/fapi/v1`).
#[derive(Clone, Debug, Deserialize)]
pub struct ExchangeInfo {
    pub symbols: Vec<SymbolInfo>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SymbolInfo {
    pub symbol: String,
    pub base_asset: String,
    pub quote_asset: String,
    /// USD-M only: `PERPETUAL`, or a delivery contract's quarter.
    #[serde(default)]
    pub contract_type: Option<String>,
    /// USD-M only.
    #[serde(default)]
    pub margin_asset: Option<String>,
    #[serde(default)]
    pub filters: Vec<serde_json::Value>,
}

impl SymbolInfo {
    fn filter(&self, filter_type: &str, field: &str) -> Result<String, String> {
        self.filters
            .iter()
            .find(|filter| filter["filterType"] == filter_type)
            .and_then(|filter| filter[field].as_str())
            .map(str::to_owned)
            .ok_or_else(|| format!("Binance {} has no {filter_type} {field}", self.symbol))
    }
}

/// The definitions of `markets`, in order, from the spot and USD-M
/// `exchangeInfo` responses. Refuses a market the venue does not list, a
/// USD-M symbol that is not a perpetual, and two markets given one name.
pub fn resolve(
    markets: &[MarketId],
    spot: &ExchangeInfo,
    perp: &ExchangeInfo,
) -> Result<Vec<MarketDefinition>, String> {
    let mut names = BTreeMap::new();
    markets
        .iter()
        .map(|market| {
            let instrument = instrument_id(market)?;
            let listing = match market.category {
                Category::Spot => spot,
                Category::Perp => perp,
            };
            let info = listing
                .symbols
                .iter()
                .find(|info| info.symbol == market.symbol)
                .ok_or_else(|| {
                    format!(
                        "Binance lists no {} symbol {}",
                        market.category.as_str(),
                        market.symbol
                    )
                })?;
            if market.category == Category::Perp {
                if info.contract_type.as_deref() != Some("PERPETUAL") {
                    return Err(format!(
                        "Binance USD-M {} is a {:?} contract, not a perpetual",
                        market.symbol, info.contract_type
                    ));
                }
                if info.margin_asset.as_deref() != Some(info.quote_asset.as_str()) {
                    return Err(format!(
                        "Binance USD-M {} margins in {:?}, not its quote {}",
                        market.symbol, info.margin_asset, info.quote_asset
                    ));
                }
            }
            if let Some(other) = names.insert(instrument.clone(), market.clone()) {
                return Err(format!(
                    "Binance markets {other:?} and {market:?} would both be {instrument}"
                ));
            }
            Ok(MarketDefinition {
                schema_version: DEFINITION_SCHEMA_VERSION,
                instrument,
                category: market.category,
                symbol: market.symbol.clone(),
                base: info.base_asset.clone(),
                quote: info.quote_asset.clone(),
                tick_size: info.filter("PRICE_FILTER", "tickSize")?,
                step_size: info.filter("LOT_SIZE", "stepSize")?,
            })
        })
        .collect()
}

/// Look `markets` up on `exchangeInfo` at the spot and USD-M REST roots and
/// resolve them. Spot asks for just the listed symbols; USD-M serves only its
/// whole listing.
pub async fn fetch_definitions(
    http: &reqwest::Client,
    spot_rest_url: &str,
    usdm_rest_url: &str,
    markets: &[MarketId],
) -> Result<Vec<MarketDefinition>, String> {
    for market in markets {
        instrument_id(market)?;
    }
    let symbols = |category| {
        markets
            .iter()
            .filter(move |market| market.category == category)
            .map(|market| market.symbol.as_str())
            .collect::<Vec<_>>()
    };
    let empty = ExchangeInfo {
        symbols: Vec::new(),
    };
    let spot_symbols = symbols(Category::Spot);
    let spot = if spot_symbols.is_empty() {
        empty.clone()
    } else {
        // `symbols=["BTCUSDT","ETHUSDT"]`, URL-encoded. Symbols are checked
        // to be letters and digits above, so need no escaping themselves.
        let list = spot_symbols
            .iter()
            .map(|symbol| format!("%22{symbol}%22"))
            .collect::<Vec<_>>()
            .join("%2C");
        let url = format!(
            "{}/api/v3/exchangeInfo?symbols=%5B{list}%5D",
            spot_rest_url.trim_end_matches('/')
        );
        get_json(http, "Binance", &url).await?
    };
    let perp = if symbols(Category::Perp).is_empty() {
        empty
    } else {
        let url = format!(
            "{}/fapi/v1/exchangeInfo",
            usdm_rest_url.trim_end_matches('/')
        );
        get_json(http, "Binance", &url).await?
    };
    resolve(markets, &spot, &perp)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Live `exchangeInfo` responses (2026-11-20), trimmed to the recorded
    /// symbols and the fields resolution reads. Spot lists no `MONUSDT` or
    /// `HYPEUSDT`.
    fn spot() -> ExchangeInfo {
        serde_json::from_str(include_str!("testdata/binance_spot_exchange_info.json")).unwrap()
    }

    fn perp() -> ExchangeInfo {
        serde_json::from_str(include_str!("testdata/binance_usdm_exchange_info.json")).unwrap()
    }

    fn market(category: Category, symbol: &str) -> MarketId {
        MarketId {
            category,
            symbol: symbol.to_owned(),
        }
    }

    /// Each market recorded before definitions were resolved, and the name
    /// its segments carry.
    const RECORDED: &[(Category, &str, &str)] = &[
        (Category::Spot, "BTCUSDT", "BINANCE.BTCUSDT"),
        (Category::Spot, "ETHUSDT", "BINANCE.ETHUSDT"),
        (Category::Spot, "SOLUSDT", "BINANCE.SOLUSDT"),
        (Category::Spot, "USDCUSDT", "BINANCE.USDCUSDT"),
        (Category::Spot, "XAUTUSDT", "BINANCE.XAUTUSDT"),
        (Category::Perp, "BTCUSDT", "BINANCE.BTCUSDTP"),
        (Category::Perp, "ETHUSDT", "BINANCE.ETHUSDTP"),
        (Category::Perp, "HYPEUSDT", "BINANCE.HYPEUSDTP"),
        (Category::Perp, "MONUSDT", "BINANCE.MONUSDTP"),
        (Category::Perp, "SOLUSDT", "BINANCE.SOLUSDTP"),
        (Category::Perp, "XAUTUSDT", "BINANCE.XAUTUSDTP"),
    ];

    /// Every market recorded before definitions were resolved keeps the name
    /// its segments carry.
    #[test]
    fn markets_recorded_before_the_rule_keep_their_names() {
        let markets: Vec<MarketId> = RECORDED
            .iter()
            .map(|(category, symbol, _)| market(*category, symbol))
            .collect();
        let instruments: Vec<String> = resolve(&markets, &spot(), &perp())
            .unwrap()
            .into_iter()
            .map(|definition| definition.instrument)
            .collect();
        let expected: Vec<String> = RECORDED
            .iter()
            .map(|(_, _, instrument)| (*instrument).to_owned())
            .collect();
        assert_eq!(instruments, expected);
    }

    #[test]
    fn a_definition_records_what_reading_the_market_needs() {
        let markets = [market(Category::Perp, "MONUSDT")];
        let definition = resolve(&markets, &spot(), &perp()).unwrap().remove(0);
        assert_eq!(
            definition,
            MarketDefinition {
                schema_version: 1,
                instrument: "BINANCE.MONUSDTP".to_owned(),
                category: Category::Perp,
                symbol: "MONUSDT".to_owned(),
                base: "MON".to_owned(),
                quote: "USDT".to_owned(),
                tick_size: "0.0000100".to_owned(),
                step_size: "1".to_owned(),
            }
        );
        assert_eq!(definition.instrument_symbol(), "MONUSDTP");
        let json = serde_json::to_string(&definition).unwrap();
        assert_eq!(
            serde_json::from_str::<MarketDefinition>(&json).unwrap(),
            definition
        );
    }

    #[test]
    fn an_unlisted_market_is_refused() {
        for (category, symbol, error) in [
            (Category::Spot, "NOPEUSDT", "lists no spot symbol NOPEUSDT"),
            // Listed on spot only.
            (Category::Spot, "MONUSDT", "lists no spot symbol MONUSDT"),
            (Category::Perp, "NOPEUSDT", "lists no perp symbol NOPEUSDT"),
            (Category::Perp, "BTCUSDT_261225", "not uppercase"),
            (Category::Spot, "btcusdt", "not uppercase"),
        ] {
            let result = resolve(&[market(category, symbol)], &spot(), &perp());
            let message = result.unwrap_err();
            assert!(message.contains(error), "{symbol}: {message}");
        }
        let mut quarterly = perp();
        assert_eq!(quarterly.symbols[0].symbol, "BTCUSDT");
        quarterly.symbols[0].contract_type = Some("CURRENT_QUARTER".to_owned());
        let error = resolve(&[market(Category::Perp, "BTCUSDT")], &spot(), &quarterly).unwrap_err();
        assert!(error.contains("not a perpetual"), "{error}");
    }

    #[test]
    fn two_entries_for_one_market_are_refused() {
        let markets = [
            market(Category::Perp, "BTCUSDT"),
            market(Category::Perp, "BTCUSDT"),
        ];
        let error = resolve(&markets, &spot(), &perp()).unwrap_err();
        assert!(error.contains("would both be BINANCE.BTCUSDTP"), "{error}");
    }

    #[test]
    fn an_entry_is_a_category_and_a_symbol() {
        let entry: MarketId =
            serde_json::from_value(json!({"category": "perp", "symbol": "BTCUSDT"})).unwrap();
        assert_eq!(entry, market(Category::Perp, "BTCUSDT"));
        for refused in [
            json!({"category": "usdm", "symbol": "BTCUSDT"}),
            json!({"symbol": "BTCUSDT"}),
            json!({"category": "spot", "symbol": "BTCUSDT", "instrument": "BINANCE.BTCUSDT"}),
        ] {
            assert!(
                serde_json::from_value::<MarketId>(refused.clone()).is_err(),
                "{refused}"
            );
        }
    }

    /// The live venue still names every market recorded before definitions
    /// as before. Binance refuses some regions (HTTP 451). Run with
    /// `cargo test -p algo-mm-venues -- --ignored binance::tests::live_api`.
    #[tokio::test]
    #[ignore = "calls the live Binance API"]
    async fn live_api_names_recorded_markets_as_before() {
        let markets: Vec<MarketId> = RECORDED
            .iter()
            .map(|(category, symbol, _)| market(*category, symbol))
            .collect();
        let definitions = fetch_definitions(
            &reqwest::Client::new(),
            DEFAULT_SPOT_REST_URL,
            DEFAULT_USDM_REST_URL,
            &markets,
        )
        .await
        .unwrap();
        for (market, definition) in markets.iter().zip(&definitions) {
            assert_eq!(definition.instrument, instrument_id(market).unwrap());
            assert_eq!(
                format!("{}{}", definition.base, definition.quote),
                market.symbol
            );
        }
    }
}
