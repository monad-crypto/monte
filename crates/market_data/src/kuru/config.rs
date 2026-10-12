use super::*;

#[derive(Clone)]
pub(super) struct Config {
    pub(super) http_rpc_url: String,
    pub(super) ws_rpc_url: String,
    pub(super) start_block: Option<u64>,
    pub(super) end_block: Option<u64>,
    pub(super) write_start_ns: Option<i64>,
    pub(super) write_end_ns: Option<i64>,
    pub(super) rpc_timeout_secs: u64,
    pub(super) markets: Vec<MarketConfig>,
}

impl Config {
    pub(super) fn from_env() -> Result<Self> {
        let market_data_config = KuruMarketDataConfigFile::load_from_env()?;
        let http_rpc_url = env_var_any(&["RPC_URL", "HTTP_RPC_URL", "http_rpc_url"])
            .unwrap_or_else(|| "https://rpc.monad.xyz".to_string());
        let ws_rpc_url = env_var_any(&["RPC_WEBSOCKET_URL", "WS_RPC_URL", "ws_rpc_url"])
            .unwrap_or_else(|| "wss://rpc.monad.xyz".to_string());
        if env::var_os("CONFIRMATIONS").is_some() {
            eprintln!("CONFIRMATIONS is ignored; Kuru captures only finalized blocks");
        }
        let start_block = env::var("START_BLOCK")
            .ok()
            .map(|v| v.parse())
            .transpose()
            .context("invalid START_BLOCK")?;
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
        let markets = parse_markets(market_data_config.as_ref())?;

        let config = Self {
            http_rpc_url,
            ws_rpc_url,
            start_block,
            end_block,
            write_start_ns,
            write_end_ns,
            rpc_timeout_secs,
            markets,
        };
        config.validate()?;
        Ok(config)
    }

    pub(super) fn validate(&self) -> Result<()> {
        if let (Some(start_block), Some(end_block)) = (self.start_block, self.end_block) {
            if start_block > end_block {
                bail!("START_BLOCK must be <= END_BLOCK");
            }
        }
        if self.start_block.is_some() && self.end_block.is_none() {
            bail!("START_BLOCK requires END_BLOCK; live Kuru capture resumes from checkpoint");
        }
        if let (Some(write_start_ns), Some(write_end_ns)) = (self.write_start_ns, self.write_end_ns)
        {
            if write_start_ns >= write_end_ns {
                bail!("WRITE_START_NS must be < WRITE_END_NS");
            }
        }
        Ok(())
    }
}

#[derive(Clone)]
pub(super) struct MarketConfig {
    pub(super) symbol: String,
    pub(super) address: Address20,
}

#[derive(Default, Deserialize)]
pub(super) struct KuruMarketDataConfigFile {
    #[serde(default)]
    pub(super) markets: Vec<KuruMarketDataConfigMarket>,
}

impl KuruMarketDataConfigFile {
    pub(super) fn load_from_env() -> Result<Option<Self>> {
        let Some(path) = env_var_any(&["MARKET_DATA_CONFIG", "KURU_MARKET_DATA_CONFIG"]) else {
            return Ok(None);
        };

        let raw =
            fs::read_to_string(&path).with_context(|| format!("failed to read config {path}"))?;
        let config =
            serde_json::from_str(&raw).with_context(|| format!("failed to parse config {path}"))?;
        Ok(Some(config))
    }
}

#[derive(Deserialize)]
pub(super) struct KuruMarketDataConfigMarket {
    pub(super) symbol: String,
    pub(super) address: String,
}
