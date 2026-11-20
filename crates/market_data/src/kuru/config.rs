use super::*;
use crate::evm_rpc::EvmRpcClient;
use crate::onchain::resolve::{ResolveAt, listed_once};
use crate::recorded_instruments::load_recorded;
use algo_mm_venues::evm::market_definition::ensure_distinct_names;
use algo_mm_venues::kuru::definition::{self, MarketDefinition};

#[derive(Clone)]
pub(super) struct Config {
    pub(super) http_rpc_url: String,
    pub(super) ws_rpc_url: String,
    pub(super) write_start_ns: Option<i64>,
    pub(super) write_end_ns: Option<i64>,
    pub(super) rpc_timeout_secs: u64,
}

impl Config {
    pub(super) fn from_env() -> Result<Self> {
        let http_rpc_url = env_var_any(&["RPC_URL", "HTTP_RPC_URL", "http_rpc_url"])
            .unwrap_or_else(|| "https://rpc.monad.xyz".to_string());
        let ws_rpc_url = env_var_any(&["RPC_WEBSOCKET_URL", "WS_RPC_URL", "ws_rpc_url"])
            .unwrap_or_else(|| "wss://rpc.monad.xyz".to_string());
        if env::var_os("CONFIRMATIONS").is_some() {
            eprintln!("CONFIRMATIONS is ignored; Kuru records only finalized blocks");
        }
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

        let config = Self {
            http_rpc_url,
            ws_rpc_url,
            write_start_ns,
            write_end_ns,
            rpc_timeout_secs,
        };
        config.validate()?;
        Ok(config)
    }

    pub(super) fn validate(&self) -> Result<()> {
        if let (Some(write_start_ns), Some(write_end_ns)) = (self.write_start_ns, self.write_end_ns)
        {
            if write_start_ns >= write_end_ns {
                bail!("WRITE_START_NS must be < WRITE_END_NS");
            }
        }
        Ok(())
    }
}

/// One recorded market, as its definition describes it.
#[derive(Clone)]
pub(super) struct MarketConfig {
    /// The part of the instrument ID after the dot: `MONUSDC`.
    pub(super) symbol: String,
    pub(super) address: Address20,
    pub(super) params: MarketParams,
    /// The resolved definition as JSON, for each segment's header.
    pub(super) definition: Option<String>,
}

impl MarketConfig {
    fn from_definition(definition: &MarketDefinition) -> Result<Self> {
        Ok(Self {
            symbol: definition.symbol().to_owned(),
            address: parse_address(&definition.market_address)?,
            params: MarketParams {
                price_precision: definition.price_precision,
                size_precision: BigUint::parse_bytes(definition.size_precision.as_bytes(), 10)
                    .context("invalid KURU size precision")?,
            },
            definition: Some(
                serde_json::to_string(definition).context("failed to encode a KURU definition")?,
            ),
        })
    }
}

/// One entry of the recorded instruments file: an OrderBook address. The
/// instrument ID comes from the naming rule in
/// `algo_mm_venues::kuru::definition`, never from the host.
#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct RecordedMarket {
    market_address: String,
}

/// The markets the recorded instruments file lists, resolved on chain at
/// `at`.
pub(super) async fn resolve_markets(
    rpc: &EvmRpcClient,
    at: ResolveAt,
) -> Result<Vec<MarketConfig>> {
    let addresses = listed_once(
        "KURU market address",
        load_recorded::<RecordedMarket>()?
            .into_iter()
            .map(|entry| entry.market_address.to_ascii_lowercase())
            .collect(),
    )?;
    let mut definitions: Vec<MarketDefinition> = Vec::with_capacity(addresses.len());
    for address in &addresses {
        let address = address.as_str();
        let what = format!("KURU market {address}");
        definitions.push(
            at.resolve(rpc, &what, move |views| async move {
                definition::fetch_definition(&views, address).await
            })
            .await?,
        );
    }
    ensure_distinct_names(
        definition::VENUE,
        definitions.iter().map(|definition| {
            (
                definition.instrument.as_str(),
                definition.market_address.clone(),
            )
        }),
    )
    .map_err(|error| anyhow!(error))?;
    definitions
        .iter()
        .map(MarketConfig::from_definition)
        .collect()
}
