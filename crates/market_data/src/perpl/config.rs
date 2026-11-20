use super::*;
use crate::onchain::resolve::{ResolveAt, listed_once};
use crate::recorded_instruments::load_recorded;
use algo_mm_venues::evm::market_definition::ensure_distinct_names;
use algo_mm_venues::perpl::definition::{self, MarketDefinition};

#[derive(Clone)]
pub(super) struct Config {
    pub(super) http_rpc_url: String,
    pub(super) ws_rpc_url: String,
    pub(super) clickhouse_url: Option<String>,
    pub(super) instance_address: Address20,
    /// Only `END_BLOCK`: a bounded run reads its logs from ClickHouse. The
    /// block range itself belongs to the shared on-chain `RunConfig`.
    pub(super) end_block: Option<u64>,
    pub(super) write_start_ns: Option<i64>,
    pub(super) write_end_ns: Option<i64>,
    pub(super) rpc_timeout_secs: u64,
    pub(super) markets: Vec<MarketConfig>,
}

impl Config {
    /// The recorder's settings, with the definition of every market its
    /// recorded instruments file lists, resolved on the exchange.
    pub(super) async fn from_env() -> Result<Self> {
        let http_rpc_url = env_var_any(&["RPC_URL", "HTTP_RPC_URL"])
            .unwrap_or_else(|| "https://rpc.monad.xyz".to_string());
        let ws_rpc_url = env_var_any(&["RPC_WEBSOCKET_URL", "WS_RPC_URL", "ws_rpc_url"])
            .unwrap_or_else(|| "wss://rpc.monad.xyz".to_string());
        let clickhouse_url = env::var("CLICKHOUSE_URL").ok();
        let instance_address = env_var_any(&["PERPL_INSTANCE_ADDRESS", "INSTANCE_ADDRESS"])
            .unwrap_or_else(|| DEFAULT_INSTANCE_ADDRESS.to_string());
        let end_block = env::var("END_BLOCK")
            .ok()
            .map(|v| v.parse())
            .transpose()
            .context("invalid END_BLOCK")?;
        let write_start_ns = env::var("WRITE_START_NS")
            .ok()
            .map(|v| v.parse())
            .transpose()
            .context("invalid WRITE_START_NS")?;
        let write_end_ns = env::var("WRITE_END_NS")
            .ok()
            .map(|v| v.parse())
            .transpose()
            .context("invalid WRITE_END_NS")?;
        let rpc_timeout_secs = env::var("RPC_TIMEOUT_SECS")
            .ok()
            .map(|v| v.parse())
            .transpose()
            .context("invalid RPC_TIMEOUT_SECS")?
            .unwrap_or(30);
        let rpc = EvmRpcClient::new(http_rpc_url.clone(), None, rpc_timeout_secs)?;
        let markets = resolve_markets(&rpc, &instance_address, ResolveAt::from_env()?).await?;
        let config = Self {
            http_rpc_url,
            ws_rpc_url,
            clickhouse_url,
            instance_address: parse_address(&instance_address)?,
            end_block,
            write_start_ns,
            write_end_ns,
            rpc_timeout_secs,
            markets,
        };
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        if self.markets.is_empty() {
            bail!("Perpl config must contain at least one market");
        }
        if let (Some(start), Some(end)) = (self.write_start_ns, self.write_end_ns) {
            if start >= end {
                bail!("WRITE_START_NS must be < WRITE_END_NS");
            }
        }
        Ok(())
    }
}

/// One entry of the recorded instruments file: a market ID (`perpId`). The
/// instrument ID comes from the naming rule in
/// `algo_mm_venues::perpl::definition`, never from the host.
#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct RecordedMarket {
    market_id: u64,
}

/// The markets the recorded instruments file lists, resolved on the exchange
/// at `exchange` as of `at`.
async fn resolve_markets(
    rpc: &EvmRpcClient,
    exchange: &str,
    at: ResolveAt,
) -> Result<Vec<MarketConfig>> {
    let ids = listed_once(
        "Perpl market ID",
        load_recorded::<RecordedMarket>()?
            .into_iter()
            .map(|entry| entry.market_id)
            .collect(),
    )?;
    let collateral = at
        .resolve(rpc, "the Perpl collateral token", move |views| async move {
            definition::fetch_collateral(&views, exchange).await
        })
        .await?;
    let mut definitions: Vec<MarketDefinition> = Vec::with_capacity(ids.len());
    for id in ids {
        let collateral = collateral.as_str();
        let resolved = at
            .resolve(
                rpc,
                &format!("Perpl market {id}"),
                move |views| async move {
                    definition::fetch_definition_unless_paused(&views, exchange, collateral, id)
                        .await
                },
            )
            .await?;
        match resolved {
            Some(definition) => definitions.push(definition),
            // Recorded again once it resumes, at the next restart or edit of
            // the recorded instruments file.
            None => eprintln!("Perpl market {id} is paused; not recording it"),
        }
    }
    ensure!(
        !definitions.is_empty(),
        "every Perpl market the recorded instruments file lists is paused"
    );
    ensure_distinct_names(
        definition::VENUE,
        definitions.iter().map(|definition| {
            (
                definition.instrument.as_str(),
                definition.market_id.to_string(),
            )
        }),
    )
    .map_err(|error| anyhow!(error))?;
    definitions
        .iter()
        .map(|definition| {
            let mut market = MarketConfig::from_definition(definition);
            market.definition = Some(
                serde_json::to_string(definition).context("failed to encode a Perpl definition")?,
            );
            Ok(market)
        })
        .collect()
}

#[derive(Clone)]
pub(super) struct MarketConfig {
    pub(super) id: u64,
    pub(super) symbol: String,
    pub(super) price_decimals: u32,
    pub(super) size_decimals: u32,
    /// The resolved definition as JSON, for recorded segments' headers;
    /// `None` for a market read from a sidecar.
    pub(super) definition: Option<String>,
}

impl MarketConfig {
    /// The market a resolved definition describes.
    pub(super) fn from_definition(definition: &MarketDefinition) -> Self {
        Self {
            id: definition.market_id,
            symbol: definition.symbol().to_owned(),
            price_decimals: definition.price_decimals,
            size_decimals: definition.size_decimals,
            definition: None,
        }
    }
}

/// A market's entry in the retired config, as its sidecar holds it.
#[derive(Clone, Deserialize)]
pub(super) struct LegacyMarketEntry {
    #[serde(default, alias = "market_id", alias = "marketId")]
    pub(super) id: Option<u64>,
    #[serde(default)]
    pub(super) symbol: Option<String>,
    #[serde(default, alias = "priceDecimals")]
    pub(super) price_decimals: Option<u32>,
    #[serde(default, alias = "sizeDecimals")]
    pub(super) size_decimals: Option<u32>,
}

/// The market a sidecar's entry describes.
pub(super) fn parse_legacy_market(market: LegacyMarketEntry) -> Result<MarketConfig> {
    let id = market.id.context("Perpl market missing id")?;
    let symbol = market
        .symbol
        .with_context(|| format!("Perpl market {id} missing symbol"))?;
    Ok(MarketConfig {
        id,
        symbol: normalize_symbol(&symbol),
        price_decimals: market
            .price_decimals
            .with_context(|| format!("Perpl market {id} missing price_decimals"))?,
        size_decimals: market
            .size_decimals
            .with_context(|| format!("Perpl market {id} missing size_decimals"))?,
        definition: None,
    })
}

/// The markets recorded before the recorder resolved its own, with the
/// units they were recorded in, for tests.
#[cfg(test)]
pub(super) fn test_markets() -> Vec<MarketConfig> {
    [
        (1, "BTCAUSDP", 1, 5),
        (10, "MONAUSDP", 6, 0),
        (20, "ETHAUSDP", 2, 3),
        (31, "SOLAUSDP", 3, 3),
        (40, "HYPEAUSDP", 4, 2),
        (50, "ZECAUSDP", 2, 4),
        (60, "LITAUSDP", 5, 1),
        (90, "PUMPAUSDP", 6, 0),
        (70, "VVVAUSDP", 4, 2),
        (100, "NEARAUSDP", 4, 2),
        (110, "UNIAUSDP", 4, 2),
    ]
    .into_iter()
    .map(|(id, symbol, price_decimals, size_decimals)| MarketConfig {
        id,
        symbol: symbol.to_owned(),
        price_decimals,
        size_decimals,
        definition: None,
    })
    .collect()
}
