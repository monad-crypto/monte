use super::*;
use crate::onchain::resolve::{ResolveAt, listed_once};
use crate::recorded_instruments::load_recorded;
use algo_mm_venues::drake::{self as venue_drake, MarketDefinition};
use algo_mm_venues::evm::market_definition::ensure_distinct_names;

#[derive(Clone)]
pub(super) struct Config {
    pub(super) http_rpc_url: String,
    pub(super) ws_rpc_url: String,
    pub(super) clickhouse_url: Option<String>,
    pub(super) trading_address: Address20,
    /// Only `END_BLOCK`: a bounded run reads its logs from ClickHouse. The
    /// block range itself belongs to the shared on-chain `RunConfig`.
    pub(super) end_block: Option<u64>,
    pub(super) write_start_ns: Option<i64>,
    pub(super) write_end_ns: Option<i64>,
    pub(super) rpc_timeout_secs: u64,
    pub(super) snapshot_depth: u64,
    pub(super) markets: Vec<MarketConfig>,
}

impl Config {
    /// The recorder's settings, with the definition of every market its
    /// recorded instruments file lists, resolved on chain. The config watcher
    /// re-runs this whenever that file changes.
    pub(super) async fn from_env() -> Result<Self> {
        let http_rpc_url = env_var_any(&["RPC_URL", "HTTP_RPC_URL"])
            .unwrap_or_else(|| "https://rpc.monad.xyz".to_string());
        let ws_rpc_url = env_var_any(&["RPC_WEBSOCKET_URL", "WS_RPC_URL", "ws_rpc_url"])
            .unwrap_or_else(|| "wss://rpc.monad.xyz".to_string());
        let clickhouse_url = env::var("CLICKHOUSE_URL").ok();

        // Protocol contracts, not market choices: Drake's mainnet deployment
        // unless the environment points at another.
        let trading_address = env_var_any(&["DRAKE_TRADING_ADDRESS", "TRADING_ADDRESS"])
            .unwrap_or_else(|| DEFAULT_TRADING_ADDRESS.to_string());
        let common_helper_address =
            env_var_any(&["DRAKE_COMMON_HELPER_ADDRESS", "COMMON_HELPER_ADDRESS"])
                .unwrap_or_else(|| DEFAULT_COMMON_HELPER_ADDRESS.to_string());
        let platform_manager_address =
            env_var_any(&["DRAKE_PLATFORM_MANAGER_ADDRESS", "PLATFORM_MANAGER_ADDRESS"])
                .unwrap_or_else(|| DEFAULT_PLATFORM_MANAGER_ADDRESS.to_string());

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
        let snapshot_depth = env::var("DRAKE_SNAPSHOT_DEPTH")
            .ok()
            .map(|v| v.parse())
            .transpose()
            .context("invalid DRAKE_SNAPSHOT_DEPTH")?
            .unwrap_or(200);
        let rpc = EvmRpcClient::new(http_rpc_url.clone(), None, rpc_timeout_secs)?;
        let markets = resolve_markets(
            &rpc,
            &platform_manager_address,
            &common_helper_address,
            ResolveAt::from_env()?,
        )
        .await?;

        let config = Self {
            http_rpc_url,
            ws_rpc_url,
            clickhouse_url,
            trading_address: parse_address(&trading_address)?,
            end_block,
            write_start_ns,
            write_end_ns,
            rpc_timeout_secs,
            snapshot_depth,
            markets,
        };
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        if self.markets.is_empty() {
            bail!("Drake config must contain at least one market");
        }
        if let (Some(start), Some(end)) = (self.write_start_ns, self.write_end_ns) {
            if start >= end {
                bail!("WRITE_START_NS must be < WRITE_END_NS");
            }
        }
        Ok(())
    }
}

/// One entry of the recorded instruments file: a market ID (`instId`). The
/// instrument ID comes from the naming rule in `algo_mm_venues::drake`,
/// never from the host.
#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct RecordedMarket {
    market_id: u64,
}

/// The markets the recorded instruments file lists, resolved on chain as of
/// `at`.
async fn resolve_markets(
    rpc: &EvmRpcClient,
    platform_manager: &str,
    common_helper: &str,
    at: ResolveAt,
) -> Result<Vec<MarketConfig>> {
    let ids = listed_once(
        "Drake market ID",
        load_recorded::<RecordedMarket>()?
            .into_iter()
            .map(|entry| entry.market_id)
            .collect(),
    )?;
    let mut definitions: Vec<MarketDefinition> = Vec::with_capacity(ids.len());
    for id in ids {
        definitions.push(
            at.resolve(
                rpc,
                &format!("Drake market {id}"),
                move |views| async move {
                    venue_drake::fetch_definition(&views, platform_manager, common_helper, id).await
                },
            )
            .await?,
        );
    }
    ensure_distinct_names(
        venue_drake::VENUE,
        definitions.iter().map(|definition| {
            (
                definition.instrument.as_str(),
                definition.market_id.to_string(),
            )
        }),
    )
    .map_err(|error| anyhow!(error))?;
    // Drake decodes sizes by a fixed scale its chain does not confirm, so
    // replay and live consumers need each market's entry to scale it; refuse
    // a market that has none rather than publish sizes they cannot read.
    let catalog = crate::instrument_metadata::InstrumentMetadataCatalog::configured()?;
    for definition in &definitions {
        catalog.check_listed(&definition.instrument)?;
    }
    definitions
        .iter()
        .map(|definition| {
            let mut market = MarketConfig::from_definition(definition)?;
            market.definition = Some(
                serde_json::to_string(definition).context("failed to encode a Drake definition")?,
            );
            Ok(market)
        })
        .collect()
}

#[derive(Clone)]
pub(super) struct MarketConfig {
    pub(super) id: u64,
    pub(super) symbol: String,
    pub(super) order_book_address: Address20,
    pub(super) price_scale: Scale,
    pub(super) size_scale: Scale,
    /// The resolved definition as JSON, for recorded segments' headers.
    pub(super) definition: Option<String>,
}

impl MarketConfig {
    /// The market a resolved definition describes.
    pub(super) fn from_definition(definition: &MarketDefinition) -> Result<Self> {
        Ok(Self {
            id: definition.market_id,
            symbol: definition.symbol().to_owned(),
            order_book_address: parse_address(&definition.order_book_address)?,
            price_scale: Scale::from_denominator(parse_decimal_biguint(&definition.price_scale)?)?,
            size_scale: Scale::from_denominator(parse_decimal_biguint(&definition.size_scale)?)?,
            definition: None,
        })
    }
}
