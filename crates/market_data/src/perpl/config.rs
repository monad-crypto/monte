use super::*;

#[derive(Clone)]
pub(super) struct Config {
    pub(super) http_rpc_url: String,
    pub(super) ws_rpc_url: String,
    pub(super) clickhouse_url: Option<String>,
    pub(super) data_dir: PathBuf,
    pub(super) checkpoint_path: PathBuf,
    pub(super) instance_address: Address20,
    pub(super) confirmations: u64,
    pub(super) start_block: Option<u64>,
    pub(super) end_block: Option<u64>,
    pub(super) write_start_ns: Option<i64>,
    pub(super) write_end_ns: Option<i64>,
    pub(super) rpc_timeout_secs: u64,
    pub(super) rpc_log_block_span: u64,
    pub(super) avro_codec: AvroCodecChoice,
    pub(super) segment_duration: Option<Duration>,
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
        let market_data_root = env_var_any(&["MARKET_DATA_ROOT", "DATA_DIR"])
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("data"));
        let data_dir = market_data_root.join(PERPL_DATA_DIR_NAME);
        let instance_address = env_var_any(&["PERPL_INSTANCE_ADDRESS", "INSTANCE_ADDRESS"])
            .or(config_file.instance_address.clone())
            .unwrap_or_else(|| DEFAULT_INSTANCE_ADDRESS.to_string());
        let confirmations = env::var("CONFIRMATIONS")
            .ok()
            .map(|v| v.parse())
            .transpose()
            .context("invalid CONFIRMATIONS")?
            .unwrap_or(3);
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
        let rpc_log_block_span = env::var("RPC_LOG_BLOCK_SPAN")
            .ok()
            .map(|v| v.parse())
            .transpose()
            .context("invalid RPC_LOG_BLOCK_SPAN")?
            .unwrap_or(100);
        let avro_codec = env::var("AVRO_CODEC")
            .ok()
            .map(|v| AvroCodecChoice::parse(&v))
            .transpose()?
            .unwrap_or(AvroCodecChoice::Zstandard);
        let segment_duration = parse_segment_duration_env()?;
        let markets = parse_markets(config_file)?;
        let checkpoint_path = env::var("CHECKPOINT_PATH")
            .ok()
            .map(PathBuf::from)
            .map(|path| resolve_data_path(&data_dir, path))
            .unwrap_or_else(|| default_checkpoint_path(&data_dir));

        let config = Self {
            http_rpc_url,
            ws_rpc_url,
            clickhouse_url,
            data_dir,
            checkpoint_path,
            instance_address: parse_address(&instance_address)?,
            confirmations,
            start_block,
            end_block,
            write_start_ns,
            write_end_ns,
            rpc_timeout_secs,
            rpc_log_block_span,
            avro_codec,
            segment_duration,
            markets,
        };
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        if self.markets.is_empty() {
            bail!("Perpl config must contain at least one market");
        }
        if self.rpc_log_block_span == 0 {
            bail!("RPC_LOG_BLOCK_SPAN must be greater than zero");
        }
        if let (Some(start), Some(end)) = (self.start_block, self.end_block) {
            if start > end {
                bail!("START_BLOCK must be <= END_BLOCK");
            }
        }
        if self.start_block.is_some() && self.end_block.is_none() {
            bail!("START_BLOCK requires END_BLOCK; live Perpl capture resumes from checkpoint");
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
        let raw = fs::read_to_string(&path)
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

fn parse_markets(config: PerplMarketDataConfigFile) -> Result<Vec<MarketConfig>> {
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
    ]
}

#[derive(Clone, Copy)]
pub(super) enum AvroCodecChoice {
    Null,
    Deflate,
    Zstandard,
}

impl AvroCodecChoice {
    fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "null" => Ok(Self::Null),
            "deflate" => Ok(Self::Deflate),
            "zstandard" | "zstd" => Ok(Self::Zstandard),
            other => bail!("unsupported AVRO_CODEC {other}"),
        }
    }

    pub(super) fn codec(self) -> Codec {
        match self {
            Self::Null => Codec::Null,
            Self::Deflate => Codec::Deflate,
            Self::Zstandard => Codec::Zstandard(Default::default()),
        }
    }
}
