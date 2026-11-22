//! Crystal market definitions: what a market trades, read from the router's
//! `getMarket`, and the instrument ID every installation gives it.
//!
//! A host names a market by its address. The router reports its tokens and
//! scales; the tokens report their own `symbol()` and `decimals()`.
//!
//! The naming rule is base token symbol, quote token symbol, each uppercased
//! with only ASCII letters and digits kept. The router trades the native
//! token through its wrapped form, the token its `weth()` view names, so
//! that token is named for the native token: WMON/USDC is `MONUSDC`, as
//! Crystal itself lists it. A test pins that the rule reproduces every market
//! recorded before it existed.

use crate::evm::abi::address_word;
use crate::evm::hex::{address_hex, parse_contract_address};
use crate::evm::market_definition::{
    MarketKind, NATIVE_SYMBOL, Token, ViewCall, fetch_token, symbol_part, view, word_address,
    word_u128,
};
use serde::{Deserialize, Serialize};

/// The instrument ID prefix.
pub const VENUE: &str = "CRYSTAL";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

/// The router's `getMarket(market)` view, and the words of its return data
/// that definitions, order entry, and balances read. One layout for all of
/// them: a field read from the wrong word gives a plausible-looking scale or
/// token that silently misprices every order.
pub mod get_market {
    pub const SIGNATURE: &str = "getMarket(address)";
    /// The words a market's return data holds.
    pub const WORDS: usize = 14;
    pub const QUOTE_TOKEN: usize = 0;
    pub const BASE_TOKEN: usize = 1;
    pub const MARKET_TYPE: usize = 2;
    pub const SCALE_FACTOR: usize = 5;
    pub const TICK_SIZE: usize = 6;
    pub const MAX_PRICE: usize = 7;
    pub const MIN_SIZE: usize = 8;
}

/// Everything needed to read one Crystal market's recording, as the router
/// described it when the market was resolved. Recorders write it into each
/// segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `CRYSTAL.<symbol>`.
    pub instrument: String,
    /// The market, lowercase hex.
    pub market_address: String,
    pub kind: MarketKind,
    /// The base token's symbol, or `MON` for the router's wrapped native token.
    pub base: String,
    pub base_token: String,
    pub quote: String,
    pub quote_token: String,
    pub base_decimals: u32,
    pub quote_decimals: u32,
    /// Raw price units per quote unit per base unit, scaled by the tokens'
    /// decimals. Decimal string: it is a `uint256`.
    pub scale_factor: String,
    /// Raw price units per tick. Decimal string.
    pub tick_size: String,
    /// The highest raw price an order may have. Decimal string. Absent from
    /// segments recorded before it was written.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_price: Option<String>,
    /// The least quote collateral an order must lock, in quote atoms: its
    /// minimum value. Decimal string. Absent from segments recorded before it
    /// was written.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_size: Option<String>,
}

impl MarketDefinition {
    /// The part of the instrument ID after the dot.
    pub fn symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }
}

/// What the router reports for one market.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChainMarket {
    pub base: Token,
    pub quote: Token,
    pub scale_factor: u128,
    pub tick_size: u128,
    pub max_price: u128,
    pub min_size: u128,
    /// The router's wrapped native token, from `weth()`.
    pub wrapped_native: String,
}

/// The definition of the market at `market_address` from what the router
/// reports for it.
pub fn resolve(market_address: &str, chain: &ChainMarket) -> Result<MarketDefinition, String> {
    let address = address_hex(
        &parse_contract_address(market_address)
            .map_err(|error| format!("Crystal market address {market_address:?}: {error}"))?,
    );
    if chain.scale_factor == 0 || chain.tick_size == 0 {
        return Err(format!("Crystal {address} has a zero scale factor or tick"));
    }
    let display = |token: &Token| -> String {
        if token.address.eq_ignore_ascii_case(&chain.wrapped_native) {
            NATIVE_SYMBOL.to_owned()
        } else {
            token.symbol.clone()
        }
    };
    let symbol = format!(
        "{}{}",
        symbol_part(VENUE, &display(&chain.base))?,
        symbol_part(VENUE, &display(&chain.quote))?
    );
    Ok(MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: format!("{VENUE}.{symbol}"),
        market_address: address,
        kind: MarketKind::Spot,
        base: display(&chain.base),
        base_token: chain.base.address.clone(),
        quote: display(&chain.quote),
        quote_token: chain.quote.address.clone(),
        base_decimals: chain.base.decimals,
        quote_decimals: chain.quote.decimals,
        scale_factor: chain.scale_factor.to_string(),
        tick_size: chain.tick_size.to_string(),
        max_price: Some(chain.max_price.to_string()),
        min_size: Some(chain.min_size.to_string()),
    })
}

/// Read what `router` reports for the market at `market_address`. The router
/// answers an address it does not list with zeros, which is refused.
pub async fn fetch_chain_market(
    call: &impl ViewCall,
    router: &str,
    market_address: &str,
) -> Result<ChainMarket, String> {
    let market = parse_contract_address(market_address)
        .map_err(|error| format!("Crystal market address {market_address:?}: {error}"))?;
    let data = view(
        call,
        router,
        get_market::SIGNATURE,
        &[address_word(&market)],
    )
    .await?;
    let quote = word_address(&data, get_market::QUOTE_TOKEN, "getMarket quote token")
        .map_err(|_| format!("Crystal router {router} lists no market {market_address}"))?;
    let base = word_address(&data, get_market::BASE_TOKEN, "getMarket base token")?;
    if quote == [0; 20] || base == [0; 20] {
        return Err(format!(
            "Crystal router {router} lists no market {market_address}"
        ));
    }
    let wrapped_native = word_address(&view(call, router, "weth()", &[]).await?, 0, "weth()")?;
    Ok(ChainMarket {
        base: fetch_token(call, base).await?,
        quote: fetch_token(call, quote).await?,
        scale_factor: word_u128(&data, get_market::SCALE_FACTOR, "getMarket scale factor")?,
        tick_size: word_u128(&data, get_market::TICK_SIZE, "getMarket tick size")?,
        max_price: word_u128(&data, get_market::MAX_PRICE, "getMarket max price")?,
        min_size: word_u128(&data, get_market::MIN_SIZE, "getMarket min size")?,
        wrapped_native: address_hex(&wrapped_native),
    })
}

/// Look the market at `market_address` up on `router` and resolve it.
pub async fn fetch_definition(
    call: &impl ViewCall,
    router: &str,
    market_address: &str,
) -> Result<MarketDefinition, String> {
    resolve(
        market_address,
        &fetch_chain_market(call, router, market_address).await?,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crystal::{DEFAULT_ROUTER, MON_USDC_MARKET};
    use crate::evm::abi::Word;
    use crate::evm::market_definition::testing::{MONAD_RPC, RecordedViews, live};
    use serde_json::{Value, json};

    /// Each market recorded before definitions were resolved, with the name
    /// (symbol) its segments carry: test data, from the retired
    /// checked-in config, which this pins every name to.
    fn recorded_config() -> Value {
        json!({
            "router_address": "0x508254c838B2e936B0631440c5C6E3AB3a4a98BD",
            "markets": [
                {"symbol": "MONUSDC", "address": "0x39fAE95717cfD4bdA22317F1c124660A166b6BEc", "base_decimals": 18, "quote_decimals": 6, "scale_factor": "1000000000000000000000", "distance": 100, "max_levels": 100}
            ]
        })
    }

    const USDC: &str = "0x754704bc059f8c67012fed69bc8a327a5aafb603";
    const WMON: &str = "0x3bd359c1119da7da1d913d1c4d2b7c461115433a";

    /// `getMarket(MON/USDC)` as mainnet answered it: quote, base, market type,
    /// two prices, scale factor, tick, max price, min size, then the rest.
    const GET_MARKET: &str = "0x\
        000000000000000000000000754704bc059f8c67012fed69bc8a327a5aafb603\
        0000000000000000000000003bd359c1119da7da1d913d1c4d2b7c461115433a\
        0000000000000000000000000000000000000000000000000000000000000001\
        0000000000000000000000000000000000000000000000000000000000c94b40\
        00000000000000000000000000000000000000000000000000000000017f4148\
        00000000000000000000000000000000000000000000003635c9adc5dea00000\
        0000000000000000000000000000000000000000000000000000000000000001\
        00000000000000000000000000000000000000000000000000038d7ea4c68000\
        00000000000000000000000000000000000000000000000000000000004c4b40\
        00000000000000000000000000000000000000000000000000000000000186a0\
        000000000000000000000000000000000000000000000000000000000001869b\
        0000000000000000000000000000000000000000000000000000000000000000\
        0000000000000000000000000000000000000000000000000000000000000000\
        0000000000000000000000000000000000000000000000000000000000000000";
    const WETH: &str = "0x0000000000000000000000003bd359c1119da7da1d913d1c4d2b7c461115433a";
    const USDC_SYMBOL: &str = "0x\
        0000000000000000000000000000000000000000000000000000000000000020\
        0000000000000000000000000000000000000000000000000000000000000004\
        5553444300000000000000000000000000000000000000000000000000000000";
    const WMON_SYMBOL: &str = "0x\
        0000000000000000000000000000000000000000000000000000000000000020\
        0000000000000000000000000000000000000000000000000000000000000004\
        574d4f4e00000000000000000000000000000000000000000000000000000000";
    const SIX: &str = "0x0000000000000000000000000000000000000000000000000000000000000006";
    const EIGHTEEN: &str = "0x0000000000000000000000000000000000000000000000000000000000000012";

    fn recorded() -> RecordedViews {
        let none: &[Word] = &[];
        let market = [address_word(
            &parse_contract_address(MON_USDC_MARKET).unwrap(),
        )];
        RecordedViews::new(&[
            (DEFAULT_ROUTER, "getMarket(address)", &market, GET_MARKET),
            (DEFAULT_ROUTER, "weth()", none, WETH),
            (USDC, "symbol()", none, USDC_SYMBOL),
            (USDC, "decimals()", none, SIX),
            (WMON, "symbol()", none, WMON_SYMBOL),
            (WMON, "decimals()", none, EIGHTEEN),
        ])
    }

    fn block_on<T>(future: impl std::future::Future<Output = T>) -> T {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(future)
    }

    fn assert_matches_config(definition: &MarketDefinition, market: &Value) {
        assert_eq!(definition.symbol(), market["symbol"].as_str().unwrap());
        assert_eq!(
            definition.market_address,
            market["address"].as_str().unwrap().to_ascii_lowercase()
        );
        assert_eq!(
            u64::from(definition.base_decimals),
            market["base_decimals"].as_u64().unwrap()
        );
        assert_eq!(
            u64::from(definition.quote_decimals),
            market["quote_decimals"].as_u64().unwrap()
        );
        assert_eq!(
            definition.scale_factor,
            market["scale_factor"].as_str().unwrap()
        );
    }

    /// Every market recorded before definitions were resolved keeps its name.
    /// The retired config's one market is the one recorded here.
    #[test]
    fn markets_recorded_before_the_rule_keep_their_names() {
        let config = recorded_config();
        assert_eq!(config["router_address"].as_str().unwrap(), DEFAULT_ROUTER);
        let markets = config["markets"].as_array().unwrap();
        assert_eq!(markets.len(), 1);
        assert_eq!(markets[0]["address"].as_str().unwrap(), MON_USDC_MARKET);
        let definition = block_on(fetch_definition(
            &recorded(),
            DEFAULT_ROUTER,
            MON_USDC_MARKET,
        ))
        .unwrap();
        assert_matches_config(&definition, &markets[0]);
        assert_eq!(definition.base, "MON");
        assert_eq!(definition.base_token, WMON);
        assert_eq!(definition.quote, "USDC");
        assert_eq!(definition.tick_size, "1");
        assert_eq!(definition.kind, MarketKind::Spot);
        // Words 7 and 8: a max price of 1e15 raw units, and a minimum of 5
        // USDC.
        assert_eq!(definition.max_price.as_deref(), Some("1000000000000000"));
        assert_eq!(definition.min_size.as_deref(), Some("5000000"));
    }

    /// Segments recorded before the limits were written carry neither: their
    /// definitions still parse, and write back the same JSON.
    #[test]
    fn a_definition_recorded_without_its_limits_still_reads() {
        let mut definition =
            block_on(fetch_definition(&recorded(), DEFAULT_ROUTER, MON_USDC_MARKET)).unwrap();
        definition.max_price = None;
        definition.min_size = None;
        let json = serde_json::to_string(&definition).unwrap();
        assert!(!json.contains("max_price") && !json.contains("min_size"), "{json}");
        let read: MarketDefinition = serde_json::from_str(&json).unwrap();
        assert_eq!(read, definition);
    }

    #[test]
    fn only_the_routers_wrapped_native_token_is_named_mon() {
        let chain = ChainMarket {
            base: Token {
                address: format!("0x{}", "44".repeat(20)),
                symbol: "WMON".to_owned(),
                decimals: 18,
            },
            quote: Token {
                address: USDC.to_owned(),
                symbol: "USDC".to_owned(),
                decimals: 6,
            },
            scale_factor: 1,
            tick_size: 1,
            max_price: 1,
            min_size: 1,
            wrapped_native: WMON.to_owned(),
        };
        let definition = resolve(MON_USDC_MARKET, &chain).unwrap();
        assert_eq!(definition.instrument, "CRYSTAL.WMONUSDC");
    }

    #[test]
    fn a_market_the_router_does_not_list_is_refused() {
        let error = block_on(fetch_definition(
            &recorded(),
            DEFAULT_ROUTER,
            &format!("0x{}", "11".repeat(20)),
        ))
        .unwrap_err();
        assert!(error.contains("lists no market"), "{error}");
    }

    /// The live router still names every recorded market as before. Run
    /// with `cargo test -p algo-mm-venues -- --ignored live_chain`.
    #[tokio::test]
    #[ignore = "calls the live Monad RPC"]
    async fn live_chain_names_recorded_markets_as_before() {
        let config = recorded_config();
        let views = live(MONAD_RPC);
        for market in config["markets"].as_array().unwrap() {
            let definition =
                fetch_definition(&views, DEFAULT_ROUTER, market["address"].as_str().unwrap())
                    .await
                    .unwrap();
            assert_matches_config(&definition, market);
        }
    }
}
