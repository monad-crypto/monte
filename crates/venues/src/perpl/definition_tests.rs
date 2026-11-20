use super::*;
use crate::evm::abi::Word;
use crate::evm::market_definition::testing::{MONAD_RPC, RecordedViews, live};
use crate::perpl::DEFAULT_EXCHANGE;
use serde_json::{Value, json};

const AUSD: &str = "0x00000000efe302beaa2b3e6e1b18d08d69a9012a";

/// `getExchangeInfo()` as mainnet answered it; word 4 is the collateral token.
const EXCHANGE_INFO: &str = "0x\
    000000000000000000000000000000000000000000000000000002aa77655a8e\
    0000000000000000000000000000000000000000000000000000002b5e37a1e3\
    0000000000000000000000000000000000000000000000000000000000000000\
    0000000000000000000000000000000000000000000000000000000000000006\
    00000000000000000000000000000000efe302beaa2b3e6e1b18d08d69a9012a\
    000000000000000000000000ed813d895457907399e41d36ec0be103e32148c8";

/// `getPerpetualInfo(31)` as mainnet answered it on 2026-11-20: the
/// tuple's offset, its 30-word head (word 23 of the return, tuple field 22,
/// is the status, 4), and the name and symbol strings.
const SOL_V2_INFO: &str = "0x\
    0000000000000000000000000000000000000000000000000000000000000020\
    00000000000000000000000000000000000000000000000000000000000003c0\
    0000000000000000000000000000000000000000000000000000000000000400\
    0000000000000000000000000000000000000000000000000000000000000003\
    0000000000000000000000000000000000000000000000000000000000000003\
    0003b778d3f6b2ac4991302b89cb313f99a42467d6c9c5f96f57c29c0d2bc24f\
    0000000000000000000000000000000000000000000000000000000000001388\
    0000000000000000000000000000000000000000000000000000000000000064\
    0000000000000000000000000000000000000000000000000000000000000009\
    000000000000000000000000000000000000000000000000000000000000003c\
    0000000000000000000000000000000000000000000000000000000768a8af68\
    0000000000000000000000000000000000000000000000000000000a38c220ec\
    0000000000000000000000000000000000000000000000000000000000010ad5\
    000000000000000000000000000000000000000000000000000000006b006c60\
    0000000000000000000000000000000000000000000000000000000000010b90\
    000000000000000000000000000000000000000000000000000000006b006c5a\
    0000000000000000000000000000000000000000000000000000000000010a3c\
    000000000000000000000000000000000000000000000000000000006b006c5f\
    00000000000000000000000000000000000000000000000000000000000ac8e8\
    00000000000000000000000000000000000000000000000000000000000ac8e8\
    000000000000000000000000000000000000000000000000000000000520ab77\
    0000000000000000000000000000000000000000000000000000000000000004\
    000000000000000000000000000000000000000000000000000000000000000a\
    0000000000000000000000000000000000000000000000000000000000000004\
    0000000000000000000000000000000000000000000000000000000000000000\
    0000000000000000000000000000000000000000000000000000000000010b4d\
    000000000000000000000000000000000000000000000000000000000000000a\
    0000000000000000000000000000000000000000000000000000000000011df0\
    0000000000000000000000000000000000000000000000000000000000010bae\
    0000000000000000000000000000000000000000000000000000000000000024\
    0000000000000000000000000000000000000000000000000000000000000000\
    0000000000000000000000000000000000000000000000000000000000000006\
    534f4c5f76320000000000000000000000000000000000000000000000000000\
    0000000000000000000000000000000000000000000000000000000000000006\
    534f4c5f76320000000000000000000000000000000000000000000000000000";

const AUSD_SYMBOL: &str = "0x\
    0000000000000000000000000000000000000000000000000000000000000020\
    0000000000000000000000000000000000000000000000000000000000000004\
    4155534400000000000000000000000000000000000000000000000000000000";
const SIX: &str = "0x0000000000000000000000000000000000000000000000000000000000000006";

/// Each market recorded before definitions were resolved, with the name
/// (symbol) its segments carry: test data, from the retired
/// checked-in config, which this pins every name to.
fn recorded_config() -> Value {
    json!({
        "chain_id": 143,
        "instance_address": "0x34b6552d57a35a1d042ccae1951bd1c370112a6f",
        "markets": [
            {"id": 1, "symbol": "BTCAUSDP", "price_decimals": 1, "size_decimals": 5},
            {"id": 10, "symbol": "MONAUSDP", "price_decimals": 6, "size_decimals": 0},
            {"id": 20, "symbol": "ETHAUSDP", "price_decimals": 2, "size_decimals": 3},
            {"id": 31, "symbol": "SOLAUSDP", "price_decimals": 3, "size_decimals": 3},
            {"id": 40, "symbol": "HYPEAUSDP", "price_decimals": 4, "size_decimals": 2},
            {"id": 50, "symbol": "ZECAUSDP", "price_decimals": 2, "size_decimals": 4},
            {"id": 60, "symbol": "LITAUSDP", "price_decimals": 5, "size_decimals": 1},
            {"id": 90, "symbol": "PUMPAUSDP", "price_decimals": 6, "size_decimals": 0},
            {"id": 70, "symbol": "VVVAUSDP", "price_decimals": 4, "size_decimals": 2},
            {"id": 100, "symbol": "NEARAUSDP", "price_decimals": 4, "size_decimals": 2},
            {"id": 110, "symbol": "UNIAUSDP", "price_decimals": 4, "size_decimals": 2}
        ]
    })
}

/// [`SOL_V2_INFO`] as a paused listing would answer: status 0.
fn paused_info() -> String {
    let mut words: Vec<&str> = SOL_V2_INFO
        .trim_start_matches("0x")
        .as_bytes()
        .chunks(64)
        .map(|chunk| std::str::from_utf8(chunk).unwrap())
        .collect();
    assert_eq!(words[23], format!("{:064x}", 4), "the status word");
    let zero = format!("{:064x}", 0);
    words[23] = &zero;
    format!("0x{}", words.concat())
}

fn recorded() -> RecordedViews {
    let none: &[Word] = &[];
    let sol_v2 = [uint_word(31)];
    let paused = paused_info();
    let paused_id = [uint_word(32)];
    RecordedViews::new(&[
        (DEFAULT_EXCHANGE, "getExchangeInfo()", none, EXCHANGE_INFO),
        (
            DEFAULT_EXCHANGE,
            "getPerpetualInfo(uint256)",
            &sol_v2,
            SOL_V2_INFO,
        ),
        (
            DEFAULT_EXCHANGE,
            "getPerpetualInfo(uint256)",
            &paused_id,
            paused.as_str(),
        ),
        (AUSD, "symbol()", none, AUSD_SYMBOL),
        (AUSD, "decimals()", none, SIX),
    ])
}

fn block_on<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

fn recorded_markets() -> Vec<Value> {
    let config: Value = recorded_config();
    config["markets"].as_array().unwrap().clone()
}

/// Each checked-in market's `getPerpetualInfo` symbol, as mainnet answered
/// on 2026-11-20.
fn perpetual_symbol(market_id: u64) -> &'static str {
    match market_id {
        1 => "BTC",
        10 => "MON",
        20 => "ETH",
        31 => "SOL_v2",
        40 => "HYPE",
        50 => "ZEC",
        60 => "LIT",
        70 => "VVV",
        90 => "PUMP",
        100 => "NEAR",
        110 => "UNI",
        other => panic!("no recorded symbol for market {other}"),
    }
}

fn assert_matches_config(definition: &MarketDefinition, market: &Value) {
    assert_eq!(
        definition.symbol(),
        market["symbol"].as_str().unwrap(),
        "market {}",
        definition.market_id
    );
    assert_eq!(definition.market_id, market["id"].as_u64().unwrap());
    assert_eq!(
        u64::from(definition.price_decimals),
        market["price_decimals"].as_u64().unwrap()
    );
    assert_eq!(
        u64::from(definition.size_decimals),
        market["size_decimals"].as_u64().unwrap()
    );
}

/// Every market recorded before definitions were resolved keeps its name.
/// These are the entries of the retired Perpl config.
#[test]
fn markets_recorded_before_the_rule_keep_their_names() {
    for market in recorded_markets() {
        let id = market["id"].as_u64().unwrap();
        let perpetual = ChainPerpetual {
            symbol: perpetual_symbol(id).to_owned(),
            price_decimals: market["price_decimals"].as_u64().unwrap() as u32,
            lot_decimals: market["size_decimals"].as_u64().unwrap() as u32,
            status: 4,
        };
        assert_matches_config(&resolve(id, &perpetual, "AUSD").unwrap(), &market);
    }
}

/// The relisted SOL market keeps the name SOL has always traded under.
#[test]
fn the_recorded_relisting_keeps_its_assets_name() {
    let sol = recorded_markets()
        .into_iter()
        .find(|market| market["id"] == 31)
        .unwrap();
    assert_eq!(sol["symbol"], "SOLAUSDP");
}

#[test]
fn a_relisting_drops_its_version_from_the_name() {
    assert_eq!(split_version("SOL_v2"), ("SOL", Some(2)));
    assert_eq!(split_version("SOL"), ("SOL", None));
    assert_eq!(split_version("A_B"), ("A_B", None));
    assert_eq!(split_version("_v2"), ("_v2", None));
    let definition = block_on(fetch_definition(&recorded(), DEFAULT_EXCHANGE, "AUSD", 31)).unwrap();
    assert_eq!(
        definition,
        MarketDefinition {
            schema_version: 1,
            instrument: "PERPL.SOLAUSDP".to_owned(),
            market_id: 31,
            kind: MarketKind::Perp,
            perpetual_symbol: "SOL_v2".to_owned(),
            base: "SOL".to_owned(),
            quote: "AUSD".to_owned(),
            price_decimals: 3,
            size_decimals: 3,
        }
    );
}

#[test]
fn the_collateral_comes_from_the_exchange() {
    assert_eq!(
        block_on(fetch_collateral(&recorded(), DEFAULT_EXCHANGE)).unwrap(),
        "AUSD"
    );
}

#[test]
fn a_market_id_the_exchange_does_not_list_is_refused() {
    let error = block_on(fetch_definition(&recorded(), DEFAULT_EXCHANGE, "AUSD", 111)).unwrap_err();
    assert!(error.contains("Perpl lists no market 111"), "{error}");
    let empty = ChainPerpetual {
        symbol: String::new(),
        price_decimals: 0,
        lot_decimals: 0,
        status: 0,
    };
    assert!(resolve(5, &empty, "AUSD").is_err());
}

/// A paused listing takes no orders, and an asset's retired listing is the
/// paused one, so it must not take the name its live listing trades under.
#[test]
fn a_paused_market_is_refused() {
    let error = block_on(fetch_definition(&recorded(), DEFAULT_EXCHANGE, "AUSD", 32)).unwrap_err();
    assert!(
        error.contains("Perpl market 32 (SOL_v2) is paused"),
        "{error}"
    );
}

/// The recorder's lookup skips a paused listing instead of failing, so the
/// venue's other markets keep recording.
#[test]
fn a_paused_market_is_skipped_by_the_recorder_lookup() {
    let skipped = block_on(fetch_definition_unless_paused(
        &recorded(),
        DEFAULT_EXCHANGE,
        "AUSD",
        32,
    ))
    .unwrap();
    assert_eq!(skipped, None);
    let live = block_on(fetch_definition_unless_paused(
        &recorded(),
        DEFAULT_EXCHANGE,
        "AUSD",
        31,
    ))
    .unwrap();
    assert_eq!(live.unwrap().instrument, "PERPL.SOLAUSDP");
}

#[test]
fn a_definition_round_trips_through_json() {
    let definition = block_on(fetch_definition(&recorded(), DEFAULT_EXCHANGE, "AUSD", 31)).unwrap();
    let json = serde_json::to_string(&definition).unwrap();
    assert_eq!(
        serde_json::from_str::<MarketDefinition>(&json).unwrap(),
        definition
    );
}

/// The live exchange still names every recorded market as before. Run
/// with `cargo test -p algo-mm-venues -- --ignored live_chain`.
#[tokio::test]
#[ignore = "calls the live Monad RPC"]
async fn live_chain_names_recorded_markets_as_before() {
    let views = live(MONAD_RPC);
    let collateral = fetch_collateral(&views, DEFAULT_EXCHANGE).await.unwrap();
    for market in recorded_markets() {
        let definition = fetch_definition(
            &views,
            DEFAULT_EXCHANGE,
            &collateral,
            market["id"].as_u64().unwrap(),
        )
        .await
        .unwrap();
        assert_matches_config(&definition, &market);
    }
}

/// The checked-in market IDs order entry trades (`perpl-market-ids.json`)
/// still name their instruments on chain.
#[tokio::test]
#[ignore = "calls the live Monad RPC"]
async fn live_chain_names_each_order_entry_market_id() {
    let file: Value = serde_json::from_str(include_str!(
        "../../../market_data/config/perpl-market-ids.json"
    ))
    .unwrap();
    let views = live(MONAD_RPC);
    let collateral = fetch_collateral(&views, DEFAULT_EXCHANGE).await.unwrap();
    for (instrument, id) in file["markets"].as_object().unwrap() {
        let definition =
            fetch_definition(&views, DEFAULT_EXCHANGE, &collateral, id.as_u64().unwrap())
                .await
                .unwrap();
        assert_eq!(&definition.instrument, instrument, "market {id}");
    }
}
