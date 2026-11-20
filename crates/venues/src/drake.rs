//! Drake market definitions: what a market ID trades, read from the
//! platform manager's `instrument` and the common helper's
//! `getOrderBookByInstId`, and the instrument ID every installation gives it.
//!
//! A host names a market by its market ID (`instId`). The chain reports the
//! market's order book and its base token, but no name: `instrument(id)`
//! holds numbers and a token address, and the token is a wrapped or bridged
//! form of the asset (cbBTC for BTC, WMON for MON). Drake publishes no
//! verified ABI or API to name the asset by. So the asset each market ID
//! trades is the one value kept here, in [`ASSETS`]; a market ID not listed
//! there is refused until it is added. Everything else is read from the
//! chain, and the base token's symbol must contain the listed asset, which
//! catches a market ID mapped to the wrong asset.
//!
//! The naming rule is asset, collateral (`AUSD`), `P`: `BTCAUSDP`. A test
//! pins every market recorded before definitions.

use crate::evm::abi::uint_word;
use crate::evm::hex::{address_hex, parse_contract_address};
use crate::evm::market_definition::{
    MarketKind, ViewCall, fetch_token, symbol_part, view, word_address,
};
use serde::{Deserialize, Serialize};

/// The instrument ID prefix.
pub const VENUE: &str = "DRAKE";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;
/// The collateral every Drake perpetual settles in.
pub const COLLATERAL: &str = "AUSD";
/// The asset each market ID trades. Drake's chain state does not name it.
pub const ASSETS: &[(u64, &str)] = &[(1, "BTC"), (2, "ETH"), (3, "SOL"), (4, "MON")];
/// Raw price units per quote unit in Drake's order events, for every market
/// in [`ASSETS`].
pub const PRICE_SCALE: u64 = 1_000_000;
/// Raw size units per base unit in Drake's order events.
pub const SIZE_SCALE: u64 = 10_000;

/// Everything needed to read one Drake market's recording, as resolved when
/// recording started. Recorders write it into each segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `DRAKE.<symbol>`.
    pub instrument: String,
    /// The market ID (`instId`).
    pub market_id: u64,
    pub kind: MarketKind,
    /// The asset, from [`ASSETS`].
    pub base: String,
    /// The base token `instrument(id)` names, and its symbol.
    pub base_token: String,
    pub base_token_symbol: String,
    pub quote: String,
    /// The market's order book contract, lowercase hex.
    pub order_book_address: String,
    /// Raw price units per quote unit. Decimal string.
    pub price_scale: String,
    /// Raw size units per base unit. Decimal string.
    pub size_scale: String,
}

impl MarketDefinition {
    /// The part of the instrument ID after the dot.
    pub fn symbol(&self) -> &str {
        self.instrument
            .split_once('.')
            .map_or(self.instrument.as_str(), |(_, symbol)| symbol)
    }
}

/// What the chain reports for one market ID.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChainMarket {
    /// The base token's address and symbol.
    pub base_token: String,
    pub base_token_symbol: String,
    pub order_book_address: String,
}

/// The asset market `market_id` trades, if [`ASSETS`] lists it.
pub fn asset(market_id: u64) -> Option<&'static str> {
    ASSETS
        .iter()
        .find_map(|(id, asset)| (*id == market_id).then_some(*asset))
}

/// The definition of market `market_id` from what the chain reports for it.
pub fn resolve(market_id: u64, chain: &ChainMarket) -> Result<MarketDefinition, String> {
    let asset = asset(market_id).ok_or_else(|| {
        format!(
            "Drake market {market_id} trades no asset this build knows: the chain does not \
             name it, so add it to ASSETS in crates/venues/src/drake.rs"
        )
    })?;
    if !chain.base_token_symbol.to_ascii_uppercase().contains(asset) {
        return Err(format!(
            "Drake market {market_id} trades {}, which is not {asset}",
            chain.base_token_symbol
        ));
    }
    let symbol = format!(
        "{}{}P",
        symbol_part(VENUE, asset)?,
        symbol_part(VENUE, COLLATERAL)?
    );
    Ok(MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: format!("{VENUE}.{symbol}"),
        market_id,
        kind: MarketKind::Perp,
        base: asset.to_owned(),
        base_token: chain.base_token.clone(),
        base_token_symbol: chain.base_token_symbol.clone(),
        quote: COLLATERAL.to_owned(),
        order_book_address: chain.order_book_address.clone(),
        price_scale: PRICE_SCALE.to_string(),
        size_scale: SIZE_SCALE.to_string(),
    })
}

/// Read market `market_id` from the platform manager and common helper. A
/// market ID the platform has not listed reads as zeros, and is refused.
pub async fn fetch_chain_market(
    call: &impl ViewCall,
    platform_manager: &str,
    common_helper: &str,
    market_id: u64,
) -> Result<ChainMarket, String> {
    let id = [uint_word(u128::from(market_id))];
    let instrument = view(call, platform_manager, "instrument(uint16)", &id).await?;
    let unlisted = || format!("Drake lists no market {market_id}");
    let base = word_address(&instrument, 6, "instrument base token").map_err(|_| unlisted())?;
    if base == [0; 20] {
        return Err(unlisted());
    }
    let book = view(call, common_helper, "getOrderBookByInstId(uint256)", &id).await?;
    let book = word_address(&book, 0, "getOrderBookByInstId").map_err(|_| unlisted())?;
    if book == [0; 20] {
        return Err(unlisted());
    }
    let token = fetch_token(call, base).await?;
    Ok(ChainMarket {
        base_token: token.address,
        base_token_symbol: token.symbol,
        order_book_address: address_hex(&book),
    })
}

/// Look market `market_id` up and resolve it.
pub async fn fetch_definition(
    call: &impl ViewCall,
    platform_manager: &str,
    common_helper: &str,
    market_id: u64,
) -> Result<MarketDefinition, String> {
    parse_contract_address(platform_manager)
        .and_then(|_| parse_contract_address(common_helper))
        .map_err(|error| format!("Drake contract address: {error}"))?;
    resolve(
        market_id,
        &fetch_chain_market(call, platform_manager, common_helper, market_id).await?,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evm::abi::Word;
    use crate::evm::market_definition::testing::{MONAD_RPC, RecordedViews, live};

    const PLATFORM_MANAGER: &str = "0x7940575377C3c2ABdA23813c123b4C880E217d6d";
    const COMMON_HELPER: &str = "0x4939AEf78CD2Dc2bAE5bf9DA51C61A113Cae909a";
    const CBBTC: &str = "0xd18b7ec58cdf4876f6afebd3ed1730e4ce10414b";

    /// `instrument(1)` as mainnet answered it; word 6 is the base token.
    const INSTRUMENT_1: &str = "0x\
        0000000000000000000000000000000000000000000000000000000000000014\
        0000000000000000000000000000000000000000000000000000000000000001\
        0000000000000000000000000000000000000000000000000000000000000001\
        0000000000000000000000000000000000000000000000000000000000000001\
        0000000000000000000000000000000000000000000000000000000000000064\
        000000000000000000000000000000000000000000000000000000e8d4a51000\
        000000000000000000000000d18b7ec58cdf4876f6afebd3ed1730e4ce10414b\
        0000000000000000000000000000000000000000000000000000000000000008\
        0000000000000000000000000000000000000000000000000000000000000000\
        000000000000000000000000000000000000000000000000000000003b9aca00\
        000000000000000000000000000000000000000000000000000000e8d4a51000\
        0000000000000000000000000000000000000000000000000000000000000320\
        0000000000000000000000000000000000000000000000000000000000000064\
        000000000000000000000000000000000000000000000000000000000000000a\
        0000000000000000000000000000000000000000000000000000000000030d40\
        000000000000000000000000000000000000000000000000000000000000000a";
    const ZEROS: &str = "0x0000000000000000000000000000000000000000000000000000000000000000";
    const BOOK_1: &str = "0x00000000000000000000000079be3211a845c469b00e2ff5af2e8fd5b42f9e9b";
    const CBBTC_SYMBOL: &str = "0x\
        0000000000000000000000000000000000000000000000000000000000000020\
        0000000000000000000000000000000000000000000000000000000000000005\
        6362425443000000000000000000000000000000000000000000000000000000";
    const EIGHT: &str = "0x0000000000000000000000000000000000000000000000000000000000000008";

    fn recorded() -> RecordedViews {
        let none: &[Word] = &[];
        let one = [uint_word(1)];
        let six = [uint_word(6)];
        let sixteen_zero_words = format!("0x{}", "0".repeat(64 * 16));
        let entries: Vec<(&str, &str, &[Word], String)> = vec![
            (
                PLATFORM_MANAGER,
                "instrument(uint16)",
                &one,
                INSTRUMENT_1.into(),
            ),
            (
                PLATFORM_MANAGER,
                "instrument(uint16)",
                &six,
                sixteen_zero_words,
            ),
            (
                COMMON_HELPER,
                "getOrderBookByInstId(uint256)",
                &one,
                BOOK_1.into(),
            ),
            (
                COMMON_HELPER,
                "getOrderBookByInstId(uint256)",
                &six,
                ZEROS.into(),
            ),
            (CBBTC, "symbol()", none, CBBTC_SYMBOL.into()),
            (CBBTC, "decimals()", none, EIGHT.into()),
        ];
        let entries: Vec<(&str, &str, &[Word], &str)> = entries
            .iter()
            .map(|(to, signature, args, result)| (*to, *signature, *args, result.as_str()))
            .collect();
        RecordedViews::new(&entries)
    }

    fn block_on<T>(future: impl std::future::Future<Output = T>) -> T {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(future)
    }

    /// Each market recorded before definitions were resolved: its market ID
    /// and the name its segments carry. Every one has the price scale
    /// 1000000 and the size scale 10000.
    const RECORDED: &[(u64, &str)] = &[
        (1, "DRAKE.BTCAUSDP"),
        (2, "DRAKE.ETHAUSDP"),
        (3, "DRAKE.SOLAUSDP"),
        (4, "DRAKE.MONAUSDP"),
    ];

    /// Each recorded market's base token symbol, as mainnet answered on
    /// 2026-11-20.
    fn base_token_symbol(market_id: u64) -> &'static str {
        match market_id {
            1 => "cbBTC",
            2 => "WETH",
            3 => "SOL",
            4 => "WMON",
            other => panic!("no recorded token for market {other}"),
        }
    }

    fn assert_matches_recorded(definition: &MarketDefinition, id: u64, instrument: &str) {
        assert_eq!(definition.instrument, instrument);
        assert_eq!(definition.market_id, id);
        assert_eq!(definition.price_scale, "1000000");
        assert_eq!(definition.size_scale, "10000");
    }

    /// Every market recorded before definitions were resolved keeps its name
    /// and scales, read through the platform contracts it was recorded from.
    #[test]
    fn markets_recorded_before_the_rule_keep_their_names() {
        for &(id, instrument) in RECORDED {
            let chain = ChainMarket {
                base_token: CBBTC.to_owned(),
                base_token_symbol: base_token_symbol(id).to_owned(),
                order_book_address: BOOK_1.to_owned(),
            };
            assert_matches_recorded(&resolve(id, &chain).unwrap(), id, instrument);
        }
    }

    #[test]
    fn a_definition_is_read_from_the_platform() {
        let definition = block_on(fetch_definition(
            &recorded(),
            PLATFORM_MANAGER,
            COMMON_HELPER,
            1,
        ))
        .unwrap();
        assert_eq!(
            definition,
            MarketDefinition {
                schema_version: 1,
                instrument: "DRAKE.BTCAUSDP".to_owned(),
                market_id: 1,
                kind: MarketKind::Perp,
                base: "BTC".to_owned(),
                base_token: CBBTC.to_owned(),
                base_token_symbol: "cbBTC".to_owned(),
                quote: "AUSD".to_owned(),
                order_book_address: "0x79be3211a845c469b00e2ff5af2e8fd5b42f9e9b".to_owned(),
                price_scale: "1000000".to_owned(),
                size_scale: "10000".to_owned(),
            }
        );
    }

    #[test]
    fn a_market_id_the_platform_does_not_list_is_refused() {
        let error = block_on(fetch_definition(
            &recorded(),
            PLATFORM_MANAGER,
            COMMON_HELPER,
            6,
        ))
        .unwrap_err();
        assert!(error.contains("Drake lists no market 6"), "{error}");
    }

    #[test]
    fn a_market_id_without_a_known_asset_is_refused() {
        let chain = ChainMarket {
            base_token: CBBTC.to_owned(),
            base_token_symbol: "HYPE".to_owned(),
            order_book_address: BOOK_1.to_owned(),
        };
        let error = resolve(5, &chain).unwrap_err();
        assert!(error.contains("add it to ASSETS"), "{error}");
        let error = resolve(1, &chain).unwrap_err();
        assert!(error.contains("which is not BTC"), "{error}");
    }

    #[test]
    fn a_definition_round_trips_through_json() {
        let definition = block_on(fetch_definition(
            &recorded(),
            PLATFORM_MANAGER,
            COMMON_HELPER,
            1,
        ))
        .unwrap();
        let json = serde_json::to_string(&definition).unwrap();
        assert_eq!(
            serde_json::from_str::<MarketDefinition>(&json).unwrap(),
            definition
        );
    }

    /// The live platform still names every recorded market as before. Run
    /// with `cargo test -p algo-mm-venues -- --ignored live_chain`.
    #[tokio::test]
    #[ignore = "calls the live Monad RPC"]
    async fn live_chain_names_recorded_markets_as_before() {
        let views = live(MONAD_RPC);
        for &(id, instrument) in RECORDED {
            let definition = fetch_definition(&views, PLATFORM_MANAGER, COMMON_HELPER, id)
                .await
                .unwrap();
            assert_matches_recorded(&definition, id, instrument);
        }
    }
}
