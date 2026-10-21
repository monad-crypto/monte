use super::*;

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
    pub(super) fn from_env() -> Result<Self> {
        let config_file = PerplMarketDataConfigFile::load_from_env()?;
        let http_rpc_url = env_var_any(&["RPC_URL", "HTTP_RPC_URL"])
            .unwrap_or_else(|| "https://rpc.monad.xyz".to_string());
        let ws_rpc_url = env_var_any(&["RPC_WEBSOCKET_URL", "WS_RPC_URL", "ws_rpc_url"])
            .unwrap_or_else(|| "wss://rpc.monad.xyz".to_string());
        let clickhouse_url = env::var("CLICKHOUSE_URL").ok();
        let instance_address = env_var_any(&["PERPL_INSTANCE_ADDRESS", "INSTANCE_ADDRESS"])
            .or(config_file.instance_address.clone())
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
        let markets = parse_markets(config_file)?;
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

#[derive(Clone)]
pub(super) struct MarketConfig {
    pub(super) id: u64,
    pub(super) symbol: String,
    pub(super) price_decimals: u32,
    pub(super) size_decimals: u32,
}

#[derive(Clone, Deserialize)]
pub(super) struct PerplMarketDataConfigFile {
    #[serde(default, alias = "instanceAddress")]
    instance_address: Option<String>,
    #[serde(default)]
    pub(super) markets: Vec<PerplMarketDataConfigMarket>,
}

impl PerplMarketDataConfigFile {
    fn load_from_env() -> Result<Self> {
        let Some(path) =
            env_var_any(&["PERPL_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"]).map(PathBuf::from)
        else {
            return Ok(Self {
                instance_address: Some(DEFAULT_INSTANCE_ADDRESS.to_string()),
                markets: default_markets(),
            });
        };
        Self::load(&path)
    }

    pub(super) fn load(path: &Path) -> Result<Self> {
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        serde_json::from_str(&raw).with_context(|| format!("failed to parse {}", path.display()))
    }
}

#[derive(Clone, Deserialize)]
pub(super) struct PerplMarketDataConfigMarket {
    #[serde(default, alias = "market_id", alias = "marketId")]
    pub(super) id: Option<u64>,
    #[serde(default)]
    pub(super) symbol: Option<String>,
    #[serde(default, alias = "priceDecimals")]
    pub(super) price_decimals: Option<u32>,
    #[serde(default, alias = "sizeDecimals")]
    pub(super) size_decimals: Option<u32>,
}

pub(super) fn parse_markets(config: PerplMarketDataConfigFile) -> Result<Vec<MarketConfig>> {
    config
        .markets
        .into_iter()
        .map(|market| {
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
            })
        })
        .collect()
}

pub(super) fn default_markets() -> Vec<PerplMarketDataConfigMarket> {
    vec![
        PerplMarketDataConfigMarket {
            id: Some(1),
            symbol: Some("BTCAUSDP".to_string()),
            price_decimals: Some(1),
            size_decimals: Some(5),
        },
        PerplMarketDataConfigMarket {
            id: Some(10),
            symbol: Some("MONAUSDP".to_string()),
            price_decimals: Some(6),
            size_decimals: Some(0),
        },
        PerplMarketDataConfigMarket {
            id: Some(20),
            symbol: Some("ETHAUSDP".to_string()),
            price_decimals: Some(2),
            size_decimals: Some(3),
        },
        // Market 30 stopped trading on 2026-07-16 when SOL relisted as market
        // 31 with different decimals. The retired book keeps its own identity.
        PerplMarketDataConfigMarket {
            id: Some(30),
            symbol: Some("SOLAUSDPV1".to_string()),
            price_decimals: Some(2),
            size_decimals: Some(3),
        },
        PerplMarketDataConfigMarket {
            id: Some(31),
            symbol: Some("SOLAUSDP".to_string()),
            price_decimals: Some(3),
            size_decimals: Some(3),
        },
        PerplMarketDataConfigMarket {
            id: Some(40),
            symbol: Some("HYPEAUSDP".to_string()),
            price_decimals: Some(4),
            size_decimals: Some(2),
        },
        PerplMarketDataConfigMarket {
            id: Some(50),
            symbol: Some("ZECAUSDP".to_string()),
            price_decimals: Some(2),
            size_decimals: Some(4),
        },
        PerplMarketDataConfigMarket {
            id: Some(60),
            symbol: Some("LITAUSDP".to_string()),
            price_decimals: Some(5),
            size_decimals: Some(1),
        },
        PerplMarketDataConfigMarket {
            id: Some(90),
            symbol: Some("PUMPAUSDP".to_string()),
            price_decimals: Some(6),
            size_decimals: Some(0),
        },
        PerplMarketDataConfigMarket {
            id: Some(70),
            symbol: Some("VVVAUSDP".to_string()),
            price_decimals: Some(4),
            size_decimals: Some(2),
        },
        PerplMarketDataConfigMarket {
            id: Some(100),
            symbol: Some("NEARAUSDP".to_string()),
            price_decimals: Some(4),
            size_decimals: Some(2),
        },
        PerplMarketDataConfigMarket {
            id: Some(110),
            symbol: Some("UNIAUSDP".to_string()),
            price_decimals: Some(4),
            size_decimals: Some(2),
        },
    ]
}
