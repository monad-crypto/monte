use super::*;

#[derive(Clone)]
pub(super) struct Config {
    pub(super) http_rpc_url: String,
    pub(super) ws_rpc_url: String,
    pub(super) clickhouse_url: Option<String>,
    pub(super) data_dir: PathBuf,
    pub(super) checkpoint_path: PathBuf,
    pub(super) start_block: Option<u64>,
    pub(super) end_block: Option<u64>,
    pub(super) write_start_ns: Option<i64>,
    pub(super) write_end_ns: Option<i64>,
    pub(super) rpc_timeout_secs: u64,
    pub(super) avro_codec: AvroCodecChoice,
    pub(super) segment_duration: Option<Duration>,
    pub(super) markets: Vec<MarketConfig>,
}

impl Config {
    pub(super) fn from_env() -> Result<Self> {
        let market_data_config = KuruMarketDataConfigFile::load_from_env()?;
        let http_rpc_url = env_var_any(&["RPC_URL", "HTTP_RPC_URL", "http_rpc_url"])
            .unwrap_or_else(|| "https://rpc.monad.xyz".to_string());
        let ws_rpc_url = env_var_any(&["RPC_WEBSOCKET_URL", "WS_RPC_URL", "ws_rpc_url"])
            .unwrap_or_else(|| "wss://rpc.monad.xyz".to_string());
        let clickhouse_url = env::var("CLICKHOUSE_URL").ok();
        let market_data_root = env_var_any(&["MARKET_DATA_ROOT", "DATA_DIR"])
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("data"));
        let data_dir = market_data_root.join(KURU_DATA_DIR_NAME);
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
        let avro_codec = env::var("AVRO_CODEC")
            .ok()
            .map(|v| AvroCodecChoice::parse(&v))
            .transpose()?
            .unwrap_or(AvroCodecChoice::Zstandard);
        let segment_duration = parse_segment_duration_env()?;
        let markets = parse_markets(market_data_config.as_ref())?;
        let checkpoint_path = if let Ok(path) = env::var("CHECKPOINT_PATH") {
            resolve_data_path(&data_dir, PathBuf::from(path))
        } else {
            default_checkpoint_path(&data_dir)
        };

        let config = Self {
            http_rpc_url,
            ws_rpc_url,
            clickhouse_url,
            data_dir,
            checkpoint_path,
            start_block,
            end_block,
            write_start_ns,
            write_end_ns,
            rpc_timeout_secs,
            avro_codec,
            segment_duration,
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

#[derive(Clone, Copy)]
pub(super) enum AvroCodecChoice {
    Null,
    Deflate,
    Zstandard,
}

impl AvroCodecChoice {
    pub(super) fn parse(value: &str) -> Result<Self> {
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
