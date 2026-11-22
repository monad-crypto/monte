//! HelloTrade market definitions: what a perp is, read from the market-data
//! `instruments` channel, and the instrument ID every installation gives it.
//!
//! A host names the markets it wants by HelloTrade symbol, `BTC`, the
//! `native_id` order entry trades. The naming rule: symbol, quote currency,
//! `P`, uppercased, keeping only ASCII letters and digits: `BTC` quoted in
//! USDC is `BTCUSDCP`. Every market already recorded is named by it, which a
//! test pins.
//!
//! The channel sends one message per listed instrument, then one whose data is
//! `{"lastMessage": "Y"}`; [`InstrumentListing`] collects them up to there.

use super::Instrument;
use super::live::{connect, next_json, send_json};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::Duration;

/// The instrument ID prefix.
pub const VENUE: &str = "HELLOTRADE";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;
/// Fields that would mean a quantity is not in units of the underlying.
const CONTRACT_SIZE_FIELDS: &[&str] = &["contractSize", "contractMultiplier", "multiplier"];

/// Everything needed to read one HelloTrade perp's recording, as the
/// `instruments` channel described it when the market was resolved. Recorders
/// write it into each segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `HELLOTRADE.<symbol>`.
    pub instrument: String,
    /// The symbol the market-data channels and order entry use, `BTC`.
    pub raw_symbol: String,
    /// The numeric ID orders sign as `market`.
    pub id: i64,
    /// Always `perp`: HelloTrade lists only perpetuals.
    pub kind: String,
    pub base: String,
    /// The quote and margin currency, `USDC`.
    pub quote: String,
    /// Decimals of a price.
    pub price_precision: i32,
    /// Decimals of a quantity, in units of the underlying.
    pub quantity_precision: i32,
    /// The order limits the listing gives, as decimal text as the venue sent
    /// them: the least and most an order may be, the step its quantity is a
    /// whole number of, and the most an order may be worth in quote. Each is
    /// absent where the venue gives none, and from segments recorded before
    /// they were written.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_quantity: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_quantity: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quantity_increment: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_order_value: Option<String>,
}

impl MarketDefinition {
    /// The part of the instrument ID after the first dot: `BTCUSDCP`.
    pub fn symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }
}

/// The instruments the channel listed, by symbol, as each message's `data`.
#[derive(Clone, Debug, Default)]
pub struct InstrumentListing {
    rows: BTreeMap<String, Value>,
    complete: bool,
}

impl InstrumentListing {
    /// Take one websocket message. Returns whether the listing is complete;
    /// messages on other channels, and any after the end, are ignored.
    pub fn push(&mut self, message: &Value) -> Result<bool, String> {
        if message["type"] == "error" {
            return Err(format!(
                "HelloTrade instruments subscription failed: {message}"
            ));
        }
        if self.complete || message["type"] != "marketData" || message["channel"] != "instruments" {
            return Ok(self.complete);
        }
        let data = &message["data"];
        if data["lastMessage"] == "Y" {
            self.complete = true;
        } else if let Some(symbol) = data["symbol"].as_str() {
            self.rows.insert(symbol.to_owned(), data.clone());
        }
        Ok(self.complete)
    }

    pub fn is_complete(&self) -> bool {
        self.complete
    }
}

/// The definitions of `raw_symbols`, in order, from the `instruments`
/// listing. Refuses a symbol the venue does not list, one sized in contracts,
/// and two symbols given one name.
pub fn resolve(
    raw_symbols: &[String],
    listing: &InstrumentListing,
) -> Result<Vec<MarketDefinition>, String> {
    let mut names = crate::market_rest::DistinctNames::new("HelloTrade symbols");
    raw_symbols
        .iter()
        .map(|raw_symbol| {
            let row = listing
                .rows
                .get(raw_symbol)
                .ok_or_else(|| format!("HelloTrade lists no instrument {raw_symbol}"))?;
            if let Some(field) = CONTRACT_SIZE_FIELDS
                .iter()
                .find(|field| !row[**field].is_null())
            {
                return Err(format!(
                    "HelloTrade {raw_symbol} has {field}; its quantities may not be in the \
                     underlying"
                ));
            }
            let instrument = Instrument::parse(row)
                .map_err(|error| format!("HelloTrade {raw_symbol} metadata: {error}"))?;
            let symbol = format!(
                "{}{}P",
                symbol_part(raw_symbol)?,
                symbol_part(&instrument.quote_currency)?
            );
            let instrument_id = format!("{VENUE}.{symbol}");
            names.insert(&instrument_id, raw_symbol)?;
            Ok(MarketDefinition {
                schema_version: DEFINITION_SCHEMA_VERSION,
                instrument: instrument_id,
                raw_symbol: raw_symbol.clone(),
                id: instrument.id,
                kind: "perp".to_owned(),
                base: raw_symbol.clone(),
                quote: instrument.quote_currency,
                price_precision: instrument.price_precision,
                quantity_precision: instrument.quantity_precision,
                min_quantity: limit_text(row, "minQuantity"),
                max_quantity: limit_text(row, "maxQuantity"),
                quantity_increment: limit_text(row, "quantityIncrement"),
                max_order_value: limit_text(row, "maxOrderValue"),
            })
        })
        .collect()
}

/// A limit as the listing wrote it: its text, or a JSON number's. The value
/// itself was checked when the row was parsed ([`Instrument::parse`]).
fn limit_text(row: &Value, key: &str) -> Option<String> {
    match &row[key] {
        Value::String(text) => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

fn symbol_part(value: &str) -> Result<String, String> {
    crate::market_rest::symbol_part("HelloTrade", value)
}

/// Read the `instruments` listing from the market-data websocket at `url`,
/// on a connection of its own, and resolve `raw_symbols` from it.
pub async fn fetch_definitions(
    url: &str,
    raw_symbols: &[String],
) -> Result<Vec<MarketDefinition>, String> {
    let mut socket = connect(url).await?;
    send_json(
        &mut socket,
        &json!({"type": "subscribe", "channel": "instruments"}),
    )
    .await
    .map_err(|error| error.to_string())?;
    let mut listing = InstrumentListing::default();
    let read = tokio::time::timeout(Duration::from_secs(15), async {
        while !listing.push(&next_json(&mut socket).await?)? {}
        Ok::<_, String>(())
    })
    .await
    .map_err(|_| "timed out waiting for the HelloTrade instrument list".to_owned());
    let _ = socket.close(None).await;
    read??;
    resolve(raw_symbols, &listing)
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
                {"raw_symbol": "BTC", "symbol": "BTCUSDCP"},
                {"raw_symbol": "ETH", "symbol": "ETHUSDCP"},
                {"raw_symbol": "SOL", "symbol": "SOLUSDCP"},
                {"raw_symbol": "QQQ", "symbol": "QQQUSDCP"},
                {"raw_symbol": "SPY", "symbol": "SPYUSDCP"},
                {"raw_symbol": "NVDA", "symbol": "NVDAUSDCP"},
                {"raw_symbol": "TSLA", "symbol": "TSLAUSDCP"},
                {"raw_symbol": "EWY", "symbol": "EWYUSDCP"},
                {"raw_symbol": "AMZN", "symbol": "AMZNUSDCP"},
                {"raw_symbol": "XAU", "symbol": "XAUUSDCP"},
                {"raw_symbol": "XAG", "symbol": "XAGUSDCP"}
            ]
        })
    }

    /// The instrument messages of the recorded HelloTrade session the signal
    /// sampling fixture holds: every instrument it listed, then the end.
    fn listing() -> InstrumentListing {
        let mut listing = InstrumentListing::default();
        for line in include_str!("../../../../tests/fixtures/hellotrade/messages.jsonl").lines() {
            let row: Value = serde_json::from_str(line).unwrap();
            listing.push(&row["message"]).unwrap();
        }
        assert!(listing.is_complete());
        listing
    }

    fn instruments(raw_symbols: &[&str]) -> Result<Vec<String>, String> {
        let raw: Vec<String> = raw_symbols.iter().map(|s| (*s).to_owned()).collect();
        Ok(resolve(&raw, &listing())?
            .into_iter()
            .map(|definition| definition.instrument)
            .collect())
    }

    /// Every market recorded before definitions were resolved keeps its name.
    /// These are the entries of the retired HelloTrade config.
    #[test]
    fn markets_recorded_before_the_rule_keep_their_names() {
        let config: Value = recorded_config();
        for market in config["markets"].as_array().unwrap() {
            let raw_symbol = market["raw_symbol"].as_str().unwrap();
            let symbol = market["symbol"].as_str().unwrap();
            assert_eq!(
                instruments(&[raw_symbol]).unwrap(),
                vec![format!("HELLOTRADE.{symbol}")],
                "{raw_symbol}"
            );
        }
    }

    #[test]
    fn a_definition_records_what_reading_the_market_needs() {
        let definition = resolve(&["BTC".to_owned()], &listing()).unwrap().remove(0);
        assert_eq!(
            definition,
            MarketDefinition {
                schema_version: 1,
                instrument: "HELLOTRADE.BTCUSDCP".to_owned(),
                raw_symbol: "BTC".to_owned(),
                id: 4,
                kind: "perp".to_owned(),
                base: "BTC".to_owned(),
                quote: "USDC".to_owned(),
                price_precision: 8,
                quantity_precision: 8,
                min_quantity: Some("0.00000001".to_owned()),
                max_quantity: Some("1000000".to_owned()),
                quantity_increment: Some("0.00000001".to_owned()),
                // The listing gives no maximum value for BTC.
                max_order_value: None,
            }
        );
        assert_eq!(definition.symbol(), "BTCUSDCP");
    }

    /// Segments recorded before the limits were written carry none: their
    /// definitions still parse, and write back the same JSON.
    #[test]
    fn a_definition_recorded_without_its_limits_still_reads() {
        let mut definition = resolve(&["BTC".to_owned()], &listing()).unwrap().remove(0);
        definition.min_quantity = None;
        definition.max_quantity = None;
        definition.quantity_increment = None;
        let json = serde_json::to_string(&definition).unwrap();
        assert!(!json.contains("quantity\":"), "{json}");
        let read: MarketDefinition = serde_json::from_str(&json).unwrap();
        assert_eq!(read, definition);
    }

    #[test]
    fn a_symbol_the_venue_does_not_list_is_refused() {
        for raw_symbol in ["NOPE", "btc", "BTCUSDCP"] {
            let error = instruments(&[raw_symbol]).unwrap_err();
            assert!(
                error.contains("lists no instrument"),
                "{raw_symbol}: {error}"
            );
        }
    }

    #[test]
    fn two_symbols_given_one_name_are_refused() {
        let error = instruments(&["ETH", "ETH"]).unwrap_err();
        assert!(
            error.contains("would both be HELLOTRADE.ETHUSDCP"),
            "{error}"
        );
    }

    #[test]
    fn an_instrument_sized_in_contracts_is_refused() {
        let mut listing = InstrumentListing::default();
        let mut data: Value = listing_row("BTC");
        data["contractSize"] = json!("0.001");
        listing
            .push(&json!({"type": "marketData", "channel": "instruments", "data": data}))
            .unwrap();
        let error = resolve(&["BTC".to_owned()], &listing).unwrap_err();
        assert!(error.contains("contractSize"), "{error}");
    }

    #[test]
    fn the_listing_ends_at_its_last_message() {
        let mut listing = InstrumentListing::default();
        let message =
            |data: Value| json!({"type": "marketData", "channel": "instruments", "data": data});
        assert!(!listing.push(&message(listing_row("BTC"))).unwrap());
        assert!(
            !listing
                .push(&json!({"type": "marketData", "channel": "orderbook", "data": {}}))
                .unwrap()
        );
        assert!(listing.push(&message(json!({"lastMessage": "Y"}))).unwrap());
        // An update after the listing does not change what was resolved.
        assert!(listing.push(&message(listing_row("ETH"))).unwrap());
        assert!(resolve(&["ETH".to_owned()], &listing).is_err());
        assert!(
            listing
                .push(&json!({"type": "error", "message": "nope"}))
                .is_err()
        );
    }

    fn listing_row(symbol: &str) -> Value {
        listing().rows["BTC"]
            .clone()
            .as_object()
            .cloned()
            .map_or(Value::Null, |mut row| {
                row.insert("symbol".to_owned(), json!(symbol));
                Value::Object(row)
            })
    }

    /// The live channel still names every recorded market as before. Run
    /// with `cargo test -p algo-mm-venues -- --ignored live_api`.
    #[tokio::test]
    #[ignore = "calls the live HelloTrade market-data websocket"]
    async fn live_api_names_recorded_markets_as_before() {
        let config: Value = recorded_config();
        let markets = config["markets"].as_array().unwrap();
        let raw: Vec<String> = markets
            .iter()
            .map(|market| market["raw_symbol"].as_str().unwrap().to_owned())
            .collect();
        let definitions = fetch_definitions(
            super::super::HelloTradeNetwork::Mainnet.market_data_url(),
            &raw,
        )
        .await
        .unwrap();
        for (market, definition) in markets.iter().zip(&definitions) {
            assert_eq!(definition.symbol(), market["symbol"].as_str().unwrap());
        }
    }
}
