use crate::avro_files::{finalize_avro_file, find_avro_file_by_start};
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Codec, Decimal, Schema, Writer, types::Value};
use chrono::{Datelike, TimeZone, Utc};
use dotenvy::dotenv;
use futures_util::{SinkExt, StreamExt};
use num_bigint::{BigInt, BigUint, Sign};
use num_traits::{ToPrimitive, Zero};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value as JsonValue, json};
use std::{
    collections::HashMap,
    env,
    fs::{self, File, OpenOptions},
    io::BufWriter,
    path::{Path, PathBuf},
};
use tokio::time::{self, Duration};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

const DEFAULT_MARKET_SYMBOL: &str = "MON/USDC";
const DEFAULT_MARKET_ADDRESS: &str = "0x065c9d28e428a0db40191a54d33d5b7c71a9c394";
const KURU_DATA_DIR_NAME: &str = "kuru";
const GET_MARKET_PARAMS_SELECTOR: &str = "0x90c9427c";
const MINUTE_NS: i64 = 60 * 1_000_000_000;
const THREE_HOURS_NS: i64 = 3 * 60 * 60 * 1_000_000_000;
const TRADE_TOPIC0: &str = "0xf16924fba1c18c108912fcacaac7450c98eb3f2d8c0a3cdf3df7066c08f21581";
const ORDER_CREATED_TOPIC0: &str =
    "0xb81bbaf150467ef3096ed6220cb963abc169bffd2eb88f26c47359ef344cf94c";
const ORDER_CANCELED_TOPIC0: &str =
    "0xd9c089818ef223629c2af53488dc47cf2867f157caca778ce77aaa742b8c1079";
const FLIP_ORDER_CREATED_TOPIC0: &str =
    "0xf81d3fdea8a7ee9c5c09179882e1bce1c513a741146e453167d9e8912c8eb3aa";
const FLIPPED_ORDER_CREATED_TOPIC0: &str =
    "0x49496a41b922bdba3ff7f57bb0992ab1a1a3ee95b5ae5bd7271c67861f018352";

type Address20 = [u8; 20];
type Hash32 = [u8; 32];

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env()?;
    let incremental_schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../schemas/kuru_market_event.avsc"))
            .context("failed to parse incremental Avro schema")?,
    ));
    let snapshot_schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../schemas/kuru_orderbook_snapshot.avsc"))
            .context("failed to parse snapshot Avro schema")?,
    ));

    let mut app = App::new(config, incremental_schema, snapshot_schema).await?;
    app.run().await
}

struct App {
    config: Config,
    rpc: RpcClient,
    markets: HashMap<String, MarketRuntime>,
    checkpoint: CheckpointFile,
    next_block: u64,
    latest_head: u64,
    block_cache: HashMap<u64, BlockInfo>,
}

impl App {
    async fn new(
        config: Config,
        incremental_schema: &'static Schema,
        snapshot_schema: &'static Schema,
    ) -> Result<Self> {
        fs::create_dir_all(&config.data_dir)
            .with_context(|| format!("failed to create {}", config.data_dir.display()))?;

        let rpc = RpcClient::new(
            config.http_rpc_url.clone(),
            config.ws_rpc_url.clone(),
            config.rpc_timeout_secs,
        )?;
        let latest_head = rpc.block_number().await?;
        let confirmed_head = latest_head.saturating_sub(config.confirmations);
        let checkpoint = CheckpointFile::load(&config.checkpoint_path)?;
        let next_block = checkpoint.next_block.unwrap_or_else(|| {
            config
                .start_block
                .unwrap_or(confirmed_head.saturating_add(1))
        });

        let mut markets = HashMap::new();
        for market_cfg in &config.markets {
            let params = rpc
                .market_params(market_cfg.address)
                .await
                .with_context(|| {
                    format!("failed to load market params for {}", market_cfg.symbol)
                })?;

            let cp_market = checkpoint.market(&market_cfg.address);
            let orders = cp_market
                .map(|m| {
                    m.orders
                        .iter()
                        .map(|order| Ok((order.order_id, order.to_active_order()?)))
                        .collect::<Result<HashMap<_, _>>>()
                })
                .transpose()?
                .unwrap_or_default();

            let codec = config.avro_codec.codec();
            let incremental_writer = RotatingAvroWriter::new(
                DatasetKind::Incremental,
                incremental_schema,
                codec,
                config.data_dir.clone(),
                market_cfg,
                cp_market.and_then(|m| m.incremental_file.clone()),
            );
            let snapshot_writer = RotatingAvroWriter::new(
                DatasetKind::Snapshot,
                snapshot_schema,
                codec,
                config.data_dir.clone(),
                market_cfg,
                cp_market.and_then(|m| m.snapshot_file.clone()),
            );

            markets.insert(
                address_hex(&market_cfg.address),
                MarketRuntime {
                    config: market_cfg.clone(),
                    params,
                    orders,
                    last_snapshot_minute_ns: cp_market.and_then(|m| m.last_snapshot_minute_ns),
                    incremental_writer,
                    snapshot_writer,
                },
            );
        }

        let mut app = Self {
            config,
            rpc,
            markets,
            checkpoint,
            next_block,
            latest_head,
            block_cache: HashMap::new(),
        };

        app.seed_snapshot_cursors(confirmed_head).await?;
        Ok(app)
    }

    async fn run(&mut self) -> Result<()> {
        self.catch_up_to_confirmed().await?;
        self.flush_and_checkpoint().await?;

        if !self.config.follow {
            self.finalize_and_checkpoint().await?;
            return Ok(());
        }

        loop {
            match self.live_loop().await {
                Ok(()) => {
                    self.finalize_and_checkpoint().await?;
                    return Ok(());
                }
                Err(error) => {
                    eprintln!("websocket loop failed: {error:#}");
                    time::sleep(Duration::from_secs(3)).await;
                }
            }
        }
    }

    async fn live_loop(&mut self) -> Result<()> {
        let (mut ws, subscription_id) = self.rpc.subscribe_new_heads().await?;
        eprintln!("subscribed to new heads: {subscription_id}");

        let mut tick = time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                _ = tick.tick() => {
                    let minute_now = floor_to_minute(Utc::now().timestamp_nanos_opt().context("system clock returned no nanos")?);
                    self.emit_snapshots_through(minute_now)?;
                    self.flush_and_checkpoint().await?;
                }
                message = ws.next() => {
                    let message = message.ok_or_else(|| anyhow!("websocket closed"))??;
                    if let Some(head_number) = parse_new_head_message(message, &subscription_id)? {
                        if head_number > self.latest_head {
                            self.latest_head = head_number;
                        }
                        self.catch_up_to_confirmed().await?;
                        self.flush_and_checkpoint().await?;
                    }
                }
            }
        }
    }

    async fn catch_up_to_confirmed(&mut self) -> Result<()> {
        let latest_head = self.rpc.block_number().await?;
        if latest_head > self.latest_head {
            self.latest_head = latest_head;
        }

        let confirmed_head = self.latest_head.saturating_sub(self.config.confirmations);
        let upper_bound = self
            .config
            .end_block
            .map(|end_block| confirmed_head.min(end_block))
            .unwrap_or(confirmed_head);
        if self.next_block > upper_bound {
            return Ok(());
        }

        while self.next_block <= upper_bound {
            let from_block = self.next_block;
            let to_block = upper_bound.min(from_block.saturating_add(99));
            self.process_range(from_block, to_block).await?;
            self.next_block = to_block.saturating_add(1);
            self.flush_and_checkpoint().await?;
        }

        Ok(())
    }

    async fn process_range(&mut self, from_block: u64, to_block: u64) -> Result<()> {
        let mut events = Vec::new();
        let market_fetches = self
            .markets
            .values()
            .map(|market| (market.config.address, market.config.symbol.clone()))
            .collect::<Vec<_>>();
        for (market_address, market_symbol) in market_fetches {
            let raw_logs = self
                .rpc
                .logs(market_address, from_block, to_block)
                .await
                .with_context(|| {
                    format!(
                        "failed to fetch logs for {} in blocks {}..{}",
                        market_symbol, from_block, to_block
                    )
                })?;

            for raw_log in raw_logs {
                if raw_log.removed.unwrap_or(false) {
                    continue;
                }
                let decoded = self.decode_log(raw_log).await?;
                events.push(decoded);
            }
        }

        events.sort_by_key(|event| (event.block_number, event.transaction_index, event.log_index));
        let range_end_timestamp_ns = self.block_info(to_block).await?.timestamp_ns;

        for event in events {
            let snapshot_target_ns = floor_to_minute(event.timestamp_ns.saturating_sub(1));
            self.emit_snapshots_through(snapshot_target_ns)?;
            self.apply_event(event)?;
        }

        self.emit_snapshots_through(floor_to_minute(range_end_timestamp_ns))?;

        Ok(())
    }

    async fn decode_log(&mut self, raw: RpcLog) -> Result<DecodedEvent> {
        let market_address = parse_address(&raw.address)?;
        let market_key = address_hex(&market_address);
        if !self.markets.contains_key(&market_key) {
            bail!("received log for unconfigured market {}", raw.address);
        }

        let block_number = parse_hex_u64(&raw.block_number)?;
        let transaction_index = parse_hex_u64(&raw.transaction_index)?;
        let log_index = parse_hex_u64(&raw.log_index)?;
        let transaction_hash = parse_hash32(&raw.transaction_hash)?;
        let block_hash = raw.block_hash.as_deref().map(parse_hash32).transpose()?;
        let timestamp_ns = if let Some(block_timestamp) = raw.block_timestamp.as_deref() {
            hex_seconds_to_ns(block_timestamp)?
        } else {
            self.block_info(block_number).await?.timestamp_ns
        };

        let data_words = abi_words(&raw.data)?;
        let topic0 = raw
            .topics
            .first()
            .map(|topic| topic.to_lowercase())
            .ok_or_else(|| anyhow!("log is missing topic0"))?;

        let payload = if topic0 == TRADE_TOPIC0 {
            ensure_words(&data_words, 8, "Trade")?;
            EventPayload::Trade {
                order_id: uint_word_to_u64(&data_words[0])?,
                side: bool_word_to_side(&data_words[2])?,
                maker: word_to_address(&data_words[1])?,
                taker: word_to_address(&data_words[5])?,
                price_raw: word_to_biguint(&data_words[3])?,
                filled_size_raw: word_to_biguint(&data_words[7])?,
                remaining_size_raw: word_to_biguint(&data_words[4])?,
            }
        } else if topic0 == ORDER_CREATED_TOPIC0 {
            decode_order_created_payload(&data_words)?
        } else if topic0 == FLIP_ORDER_CREATED_TOPIC0 || topic0 == FLIPPED_ORDER_CREATED_TOPIC0 {
            decode_flip_order_created_payload(&data_words, &topic0)?
        } else if topic0 == ORDER_CANCELED_TOPIC0 {
            ensure_words(&data_words, 5, "OrderCanceled")?;
            EventPayload::OrderCanceled {
                order_id: uint_word_to_u64(&data_words[0])?,
                owner: word_to_address(&data_words[1])?,
                side: bool_word_to_side(&data_words[4])?,
                price_raw: word_to_u64(&data_words[2])?,
                size_raw: word_to_biguint(&data_words[3])?,
            }
        } else {
            bail!("unsupported topic0 {topic0}");
        };

        Ok(DecodedEvent {
            market_address,
            block_number,
            transaction_index,
            log_index,
            timestamp_ns,
            transaction_hash,
            block_hash,
            payload,
        })
    }

    fn apply_event(&mut self, event: DecodedEvent) -> Result<()> {
        let market_key = address_hex(&event.market_address);
        let should_write = self.should_write_timestamp(event.timestamp_ns);
        let market = self
            .markets
            .get_mut(&market_key)
            .ok_or_else(|| anyhow!("missing runtime for market {market_key}"))?;

        let avro_value = if should_write {
            Some(build_incremental_avro(&event, &market.params)?)
        } else {
            None
        };

        match &event.payload {
            EventPayload::OrderCreated {
                order_id,
                owner,
                side,
                price_raw,
                size_raw,
            } => {
                market.orders.insert(
                    *order_id,
                    ActiveOrder {
                        order_id: *order_id,
                        owner: *owner,
                        side: *side,
                        price_raw: *price_raw,
                        size_raw: size_raw.clone(),
                        last_block_number: event.block_number,
                        last_transaction_hash: event.transaction_hash,
                        last_log_index: event.log_index,
                        last_timestamp_ns: event.timestamp_ns,
                    },
                );
            }
            EventPayload::OrderCanceled { order_id, .. } => {
                if market.orders.remove(order_id).is_none() {
                    eprintln!(
                        "orderCanceled for unknown order {} on {}",
                        order_id, market.config.symbol
                    );
                }
            }
            EventPayload::Trade {
                order_id,
                remaining_size_raw,
                ..
            } => {
                if let Some(order) = market.orders.get_mut(order_id) {
                    if remaining_size_raw.is_zero() {
                        market.orders.remove(order_id);
                    } else {
                        order.size_raw = remaining_size_raw.clone();
                        order.last_block_number = event.block_number;
                        order.last_transaction_hash = event.transaction_hash;
                        order.last_log_index = event.log_index;
                        order.last_timestamp_ns = event.timestamp_ns;
                    }
                } else {
                    eprintln!(
                        "trade for unknown maker order {} on {}",
                        order_id, market.config.symbol
                    );
                }
            }
        }

        if let Some(avro_value) = avro_value {
            market
                .incremental_writer
                .append(event.timestamp_ns, avro_value)
                .with_context(|| {
                    format!(
                        "failed to append incremental row for {}",
                        market.config.symbol
                    )
                })?;
        }

        self.checkpoint.last_position = Some(PersistedPosition::from_event(&event));
        Ok(())
    }

    fn emit_snapshots_through(&mut self, target_minute_ns: i64) -> Result<()> {
        let write_start_ns = self.config.write_start_ns;
        let write_end_ns = self.config.write_end_ns;
        for market in self.markets.values_mut() {
            while market.next_snapshot_boundary(target_minute_ns) {
                let snapshot_time = market
                    .last_snapshot_minute_ns
                    .expect("snapshot boundary set");
                if should_write_timestamp(snapshot_time, write_start_ns, write_end_ns) {
                    let snapshot_value = build_snapshot_avro(snapshot_time, market)?;
                    market
                        .snapshot_writer
                        .append(snapshot_time, snapshot_value)
                        .with_context(|| {
                            format!("failed to append snapshot row for {}", market.config.symbol)
                        })?;
                }
            }
        }
        Ok(())
    }

    async fn flush_and_checkpoint(&mut self) -> Result<()> {
        self.checkpoint.next_block = Some(self.next_block);
        self.checkpoint.markets = self
            .markets
            .values_mut()
            .map(|market| {
                market.incremental_writer.flush()?;
                market.snapshot_writer.flush()?;
                Ok(PersistedMarketState {
                    symbol: market.config.symbol.clone(),
                    address_hex: address_hex(&market.config.address),
                    last_snapshot_minute_ns: market.last_snapshot_minute_ns,
                    orders: market
                        .orders
                        .values()
                        .cloned()
                        .map(PersistedOrder::from_active_order)
                        .collect(),
                    incremental_file: market.incremental_writer.current_file_state(),
                    snapshot_file: market.snapshot_writer.current_file_state(),
                })
            })
            .collect::<Result<Vec<_>>>()?;

        self.checkpoint.save(&self.config.checkpoint_path)
    }

    async fn finalize_and_checkpoint(&mut self) -> Result<()> {
        for market in self.markets.values_mut() {
            market.incremental_writer.close()?;
            market.snapshot_writer.close()?;
        }
        self.flush_and_checkpoint().await
    }

    async fn block_info(&mut self, block_number: u64) -> Result<BlockInfo> {
        if let Some(info) = self.block_cache.get(&block_number) {
            return Ok(info.clone());
        }

        let info = self.rpc.block_info(block_number).await?;
        self.block_cache.insert(block_number, info.clone());
        Ok(info)
    }

    async fn seed_snapshot_cursors(&mut self, confirmed_head: u64) -> Result<()> {
        for market in self.markets.values_mut() {
            if market.last_snapshot_minute_ns.is_some() {
                continue;
            }

            let seed_ts = if self.next_block <= confirmed_head {
                self.rpc.block_info(self.next_block).await?.timestamp_ns
            } else {
                Utc::now()
                    .timestamp_nanos_opt()
                    .context("system clock returned no nanos")?
            };
            market.last_snapshot_minute_ns = Some(floor_to_minute(seed_ts) - MINUTE_NS);
        }
        Ok(())
    }

    fn should_write_timestamp(&self, timestamp_ns: i64) -> bool {
        should_write_timestamp(
            timestamp_ns,
            self.config.write_start_ns,
            self.config.write_end_ns,
        )
    }
}

struct MarketRuntime {
    config: MarketConfig,
    params: MarketParams,
    orders: HashMap<u64, ActiveOrder>,
    last_snapshot_minute_ns: Option<i64>,
    incremental_writer: RotatingAvroWriter,
    snapshot_writer: RotatingAvroWriter,
}

impl MarketRuntime {
    fn next_snapshot_boundary(&mut self, target_minute_ns: i64) -> bool {
        let next = self
            .last_snapshot_minute_ns
            .unwrap_or(target_minute_ns - MINUTE_NS)
            + MINUTE_NS;
        if next <= target_minute_ns {
            self.last_snapshot_minute_ns = Some(next);
            return true;
        }
        false
    }
}

#[derive(Clone)]
struct MarketParams {
    price_precision: u64,
    size_precision: BigUint,
}

#[derive(Clone)]
struct ActiveOrder {
    order_id: u64,
    owner: Address20,
    side: Side,
    price_raw: u64,
    size_raw: BigUint,
    last_block_number: u64,
    last_transaction_hash: Hash32,
    last_log_index: u64,
    last_timestamp_ns: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Side {
    Buy,
    Sell,
}

impl Side {
    fn avro_enum(self) -> Value {
        match self {
            Side::Buy => Value::Enum(1, "Buy".to_string()),
            Side::Sell => Value::Enum(2, "Sell".to_string()),
        }
    }
}

#[derive(Clone)]
enum EventPayload {
    OrderCreated {
        order_id: u64,
        owner: Address20,
        side: Side,
        price_raw: u64,
        size_raw: BigUint,
    },
    OrderCanceled {
        order_id: u64,
        owner: Address20,
        side: Side,
        price_raw: u64,
        size_raw: BigUint,
    },
    Trade {
        order_id: u64,
        side: Side,
        maker: Address20,
        taker: Address20,
        price_raw: BigUint,
        filled_size_raw: BigUint,
        remaining_size_raw: BigUint,
    },
}

#[derive(Clone)]
struct DecodedEvent {
    market_address: Address20,
    block_number: u64,
    transaction_index: u64,
    log_index: u64,
    timestamp_ns: i64,
    transaction_hash: Hash32,
    block_hash: Option<Hash32>,
    payload: EventPayload,
}

#[derive(Clone)]
struct BlockInfo {
    timestamp_ns: i64,
}

#[derive(Clone)]
struct Config {
    http_rpc_url: String,
    ws_rpc_url: String,
    data_dir: PathBuf,
    checkpoint_path: PathBuf,
    confirmations: u64,
    start_block: Option<u64>,
    end_block: Option<u64>,
    follow: bool,
    write_start_ns: Option<i64>,
    write_end_ns: Option<i64>,
    rpc_timeout_secs: u64,
    avro_codec: AvroCodecChoice,
    markets: Vec<MarketConfig>,
}

impl Config {
    fn from_env() -> Result<Self> {
        let market_data_config = KuruMarketDataConfigFile::load_from_env()?;
        let http_rpc_url = env_var_any(&["RPC_URL", "HTTP_RPC_URL", "http_rpc_url"])
            .unwrap_or_else(|| "https://rpc.monad.xyz".to_string());
        let ws_rpc_url = env_var_any(&["RPC_WEBSOCKET_URL", "WS_RPC_URL", "ws_rpc_url"])
            .unwrap_or_else(|| "wss://rpc.monad.xyz".to_string());
        let market_data_root = env_var_any(&["MARKET_DATA_ROOT", "DATA_DIR"])
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("data"));
        let data_dir = market_data_root.join(KURU_DATA_DIR_NAME);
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
        let follow = env::var("FOLLOW")
            .ok()
            .map(|v| parse_bool_env(&v))
            .transpose()?
            .unwrap_or(false);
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
        let markets = parse_markets(market_data_config.as_ref())?;
        let checkpoint_path = if let Ok(path) = env::var("CHECKPOINT_PATH") {
            resolve_data_path(&data_dir, PathBuf::from(path))
        } else {
            default_checkpoint_path(&data_dir)
        };

        let config = Self {
            http_rpc_url,
            ws_rpc_url,
            data_dir,
            checkpoint_path,
            confirmations,
            start_block,
            end_block,
            follow,
            write_start_ns,
            write_end_ns,
            rpc_timeout_secs,
            avro_codec,
            markets,
        };
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        if let (Some(start_block), Some(end_block)) = (self.start_block, self.end_block) {
            if start_block > end_block {
                bail!("START_BLOCK must be <= END_BLOCK");
            }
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
struct MarketConfig {
    symbol: String,
    address: Address20,
}

#[derive(Default, Deserialize)]
struct KuruMarketDataConfigFile {
    #[serde(default)]
    markets: Vec<KuruMarketDataConfigMarket>,
}

impl KuruMarketDataConfigFile {
    fn load_from_env() -> Result<Option<Self>> {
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
struct KuruMarketDataConfigMarket {
    symbol: String,
    address: String,
}

#[derive(Clone, Copy)]
enum AvroCodecChoice {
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

    fn codec(self) -> Codec {
        match self {
            Self::Null => Codec::Null,
            Self::Deflate => Codec::Deflate,
            Self::Zstandard => Codec::Zstandard(Default::default()),
        }
    }
}

struct RpcClient {
    http: Client,
    http_url: String,
    ws_url: String,
}

impl RpcClient {
    fn new(http_url: String, ws_url: String, timeout_secs: u64) -> Result<Self> {
        let http = Client::builder()
            .timeout(Duration::from_secs(timeout_secs))
            .build()
            .context("failed to build reqwest client")?;
        Ok(Self {
            http,
            http_url,
            ws_url,
        })
    }

    async fn rpc<T: for<'de> Deserialize<'de>>(
        &self,
        method: &str,
        params: JsonValue,
    ) -> Result<T> {
        let payload = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params,
        });

        let response = self
            .http
            .post(&self.http_url)
            .json(&payload)
            .send()
            .await
            .with_context(|| format!("rpc send failed for {method}"))?;

        let status = response.status();
        let body = response
            .text()
            .await
            .with_context(|| format!("rpc body read failed for {method}"))?;
        if !status.is_success() {
            bail!("rpc {method} failed with HTTP {status}: {body}");
        }

        let envelope: RpcEnvelope<T> = serde_json::from_str(&body)
            .with_context(|| format!("rpc response decode failed for {method}: {body}"))?;
        if let Some(error) = envelope.error {
            bail!(
                "rpc {method} returned error {}: {}",
                error.code,
                error.message
            );
        }

        envelope
            .result
            .ok_or_else(|| anyhow!("rpc {method} returned no result"))
    }

    async fn block_number(&self) -> Result<u64> {
        let result: String = self.rpc("eth_blockNumber", json!([])).await?;
        parse_hex_u64(&result)
    }

    async fn logs(
        &self,
        address: Address20,
        from_block: u64,
        to_block: u64,
    ) -> Result<Vec<RpcLog>> {
        self.rpc(
            "eth_getLogs",
            json!([{
                "address": address_hex(&address),
                "fromBlock": to_hex_quantity(from_block),
                "toBlock": to_hex_quantity(to_block),
                "topics": [[
                    TRADE_TOPIC0,
                    ORDER_CREATED_TOPIC0,
                    ORDER_CANCELED_TOPIC0,
                    FLIP_ORDER_CREATED_TOPIC0,
                    FLIPPED_ORDER_CREATED_TOPIC0
                ]],
            }]),
        )
        .await
    }

    async fn block_info(&self, block_number: u64) -> Result<BlockInfo> {
        let block: RpcBlock = self
            .rpc(
                "eth_getBlockByNumber",
                json!([to_hex_quantity(block_number), false]),
            )
            .await?;
        Ok(BlockInfo {
            timestamp_ns: hex_seconds_to_ns(&block.timestamp)?,
        })
    }

    async fn market_params(&self, market_address: Address20) -> Result<MarketParams> {
        let response: String = self
            .rpc(
                "eth_call",
                json!([
                    {
                        "to": address_hex(&market_address),
                        "data": GET_MARKET_PARAMS_SELECTOR,
                    },
                    "latest"
                ]),
            )
            .await?;

        let words = abi_words(&response)?;
        ensure_words(&words, 11, "getMarketParams")?;
        Ok(MarketParams {
            price_precision: word_to_u64(&words[0])?,
            size_precision: word_to_biguint(&words[1])?,
        })
    }

    async fn subscribe_new_heads(
        &self,
    ) -> Result<(
        WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>,
        String,
    )> {
        let (mut ws, _) = connect_async(self.ws_url.clone())
            .await
            .context("failed to connect websocket")?;

        ws.send(Message::Text(
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "eth_subscribe",
                "params": ["newHeads"],
            })
            .to_string()
            .into(),
        ))
        .await
        .context("failed to send eth_subscribe")?;

        while let Some(message) = ws.next().await {
            let message = message.context("websocket read error during subscribe")?;
            if let Message::Text(text) = message {
                let response: WsSubscribeResponse = serde_json::from_str(&text)
                    .with_context(|| format!("failed to decode subscribe response: {text}"))?;
                if let Some(error) = response.error {
                    bail!("eth_subscribe failed: {} {}", error.code, error.message);
                }
                if let Some(result) = response.result {
                    return Ok((ws, result));
                }
            }
        }

        bail!("websocket closed before subscription completed")
    }
}

#[derive(Deserialize)]
struct RpcEnvelope<T> {
    result: Option<T>,
    error: Option<RpcError>,
}

#[derive(Deserialize)]
struct RpcError {
    code: i64,
    message: String,
}

#[derive(Debug, Deserialize)]
struct RpcLog {
    address: String,
    topics: Vec<String>,
    data: String,
    #[serde(rename = "blockNumber")]
    block_number: String,
    #[serde(rename = "transactionIndex")]
    transaction_index: String,
    #[serde(rename = "logIndex")]
    log_index: String,
    #[serde(rename = "transactionHash")]
    transaction_hash: String,
    #[serde(rename = "blockHash")]
    block_hash: Option<String>,
    #[serde(rename = "blockTimestamp")]
    block_timestamp: Option<String>,
    removed: Option<bool>,
}

#[derive(Deserialize)]
struct RpcBlock {
    timestamp: String,
}

#[derive(Deserialize)]
struct WsSubscribeResponse {
    result: Option<String>,
    error: Option<RpcError>,
}

#[derive(Deserialize)]
struct WsNotification {
    params: WsNotificationParams,
}

#[derive(Deserialize)]
struct WsNotificationParams {
    subscription: String,
    result: WsHeadResult,
}

#[derive(Deserialize)]
struct WsHeadResult {
    number: Option<String>,
}

#[derive(Clone, Copy)]
enum DatasetKind {
    Incremental,
    Snapshot,
}

impl DatasetKind {
    fn as_str(self) -> &'static str {
        match self {
            DatasetKind::Incremental => "incremental",
            DatasetKind::Snapshot => "snapshot",
        }
    }

    fn timestamp_fields(self) -> &'static [&'static str] {
        match self {
            DatasetKind::Incremental => &["timestampNs"],
            DatasetKind::Snapshot => &["snapshotTimestampNs"],
        }
    }
}

struct RotatingAvroWriter {
    dataset_kind: DatasetKind,
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    market_symbol: String,
    market_address: Address20,
    current: Option<OpenAvroFile>,
    last_appendable_file: Option<PersistedOpenFile>,
    known_markers: HashMap<i64, [u8; 16]>,
}

struct OpenAvroFile {
    window_start_ns: i64,
    marker: [u8; 16],
    path: PathBuf,
    writer: Writer<'static, BufWriter<File>>,
}

impl RotatingAvroWriter {
    fn new(
        dataset_kind: DatasetKind,
        schema: &'static Schema,
        codec: Codec,
        data_dir: PathBuf,
        market: &MarketConfig,
        resume_state: Option<PersistedOpenFile>,
    ) -> Self {
        let mut known_markers = HashMap::new();
        if let Some(resume) = &resume_state {
            if let Ok(marker) = parse_hex_bytes::<16>(&resume.marker_hex) {
                known_markers.insert(resume.window_start_ns, marker);
            }
        }

        Self {
            dataset_kind,
            schema,
            codec,
            data_dir,
            market_symbol: market.symbol.clone(),
            market_address: market.address,
            current: None,
            last_appendable_file: resume_state,
            known_markers,
        }
    }

    fn append(&mut self, timestamp_ns: i64, value: Value) -> Result<()> {
        let window_start_ns = floor_to_window_start(timestamp_ns);
        self.ensure_open(window_start_ns)?;
        self.current
            .as_mut()
            .expect("writer opened")
            .writer
            .append(value)
            .context("failed to append Avro value")?;
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if let Some(current) = self.current.as_mut() {
            current
                .writer
                .flush()
                .context("failed to flush Avro writer")?;
        }
        Ok(())
    }

    fn close(&mut self) -> Result<()> {
        self.close_current()
    }

    fn current_file_state(&self) -> Option<PersistedOpenFile> {
        self.current
            .as_ref()
            .map(|current| PersistedOpenFile {
                window_start_ns: current.window_start_ns,
                marker_hex: hex::encode(current.marker),
            })
            .or_else(|| self.last_appendable_file.clone())
    }

    fn ensure_open(&mut self, window_start_ns: i64) -> Result<()> {
        if self
            .current
            .as_ref()
            .map(|current| current.window_start_ns == window_start_ns)
            .unwrap_or(false)
        {
            return Ok(());
        }

        self.close_current()?;
        self.current = Some(self.open_file(window_start_ns)?);
        Ok(())
    }

    fn close_current(&mut self) -> Result<()> {
        let Some(mut current) = self.current.take() else {
            return Ok(());
        };
        current
            .writer
            .flush()
            .context("failed to flush Avro writer")?;
        drop(current.writer);
        finalize_avro_file(
            &current.path,
            current.window_start_ns,
            self.dataset_kind.timestamp_fields(),
        )?;
        self.last_appendable_file = Some(PersistedOpenFile {
            window_start_ns: current.window_start_ns,
            marker_hex: hex::encode(current.marker),
        });
        Ok(())
    }

    fn open_file(&mut self, window_start_ns: i64) -> Result<OpenAvroFile> {
        let path = self.file_path(window_start_ns);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("failed to create {}", parent.display()))?;
        }

        if let Some(existing_path) = find_avro_file_by_start(&path, window_start_ns)? {
            let marker = self
                .known_markers
                .get(&window_start_ns)
                .copied()
                .ok_or_else(|| {
                    anyhow!(
                        "refusing to append to {} without a known Avro marker",
                        path.display()
                    )
                })?;
            if existing_path != path {
                fs::rename(&existing_path, &path).with_context(|| {
                    format!(
                        "failed to rename {} -> {} for Avro append",
                        existing_path.display(),
                        path.display()
                    )
                })?;
            }
            let file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
                .with_context(|| format!("failed to open {}", path.display()))?;
            let writer =
                Writer::append_to_with_codec(self.schema, BufWriter::new(file), self.codec, marker);
            return Ok(OpenAvroFile {
                window_start_ns,
                marker,
                path,
                writer,
            });
        }

        let marker = random_marker();
        self.known_markers.insert(window_start_ns, marker);
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&path)
            .with_context(|| format!("failed to create {}", path.display()))?;

        let mut writer = Writer::builder()
            .schema(self.schema)
            .writer(BufWriter::new(file))
            .codec(self.codec)
            .marker(marker)
            .build();
        writer
            .add_user_metadata("dataset_kind".to_string(), self.dataset_kind.as_str())
            .context("failed to add Avro metadata dataset_kind")?;
        writer
            .add_user_metadata("market_symbol".to_string(), self.market_symbol.clone())
            .context("failed to add Avro metadata market_symbol")?;
        writer
            .add_user_metadata(
                "market_address_hex".to_string(),
                address_hex(&self.market_address),
            )
            .context("failed to add Avro metadata market_address_hex")?;
        writer
            .add_user_metadata("schema_version".to_string(), "v1")
            .context("failed to add Avro metadata schema_version")?;
        writer
            .add_user_metadata("window_start_ns".to_string(), window_start_ns.to_string())
            .context("failed to add Avro metadata window_start_ns")?;
        writer
            .add_user_metadata(
                "window_end_ns".to_string(),
                (window_start_ns + THREE_HOURS_NS).to_string(),
            )
            .context("failed to add Avro metadata window_end_ns")?;

        Ok(OpenAvroFile {
            window_start_ns,
            marker,
            path,
            writer,
        })
    }

    fn file_path(&self, window_start_ns: i64) -> PathBuf {
        market_window_dir(
            &self.data_dir.join(self.dataset_kind.as_str()),
            &self.market_address,
            window_start_ns,
        )
        .join(format!("{window_start_ns}.avro"))
    }
}

#[derive(Default, Serialize, Deserialize)]
struct CheckpointFile {
    next_block: Option<u64>,
    last_position: Option<PersistedPosition>,
    markets: Vec<PersistedMarketState>,
}

impl CheckpointFile {
    fn load(path: &Path) -> Result<Self> {
        if !path.exists() {
            return Ok(Self::default());
        }

        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        serde_json::from_str(&raw).with_context(|| format!("failed to decode {}", path.display()))
    }

    fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("failed to create {}", parent.display()))?;
        }

        let tmp = path.with_extension("json.tmp");
        let payload = serde_json::to_vec_pretty(self).context("failed to encode checkpoint")?;
        fs::write(&tmp, payload).with_context(|| format!("failed to write {}", tmp.display()))?;
        fs::rename(&tmp, path)
            .with_context(|| format!("failed to rename {} -> {}", tmp.display(), path.display()))
    }

    fn market(&self, address: &Address20) -> Option<&PersistedMarketState> {
        let address_hex = address_hex(address);
        self.markets
            .iter()
            .find(|market| market.address_hex.eq_ignore_ascii_case(&address_hex))
    }
}

#[derive(Serialize, Deserialize)]
struct PersistedMarketState {
    symbol: String,
    address_hex: String,
    last_snapshot_minute_ns: Option<i64>,
    orders: Vec<PersistedOrder>,
    incremental_file: Option<PersistedOpenFile>,
    snapshot_file: Option<PersistedOpenFile>,
}

#[derive(Serialize, Deserialize, Clone)]
struct PersistedOpenFile {
    window_start_ns: i64,
    marker_hex: String,
}

#[derive(Serialize, Deserialize)]
struct PersistedOrder {
    order_id: u64,
    owner_hex: String,
    side: String,
    price_raw: u64,
    size_raw_decimal: String,
    last_block_number: u64,
    last_transaction_hash_hex: String,
    last_log_index: u64,
    last_timestamp_ns: i64,
}

impl PersistedOrder {
    fn from_active_order(order: ActiveOrder) -> Self {
        Self {
            order_id: order.order_id,
            owner_hex: address_hex(&order.owner),
            side: match order.side {
                Side::Buy => "Buy".to_string(),
                Side::Sell => "Sell".to_string(),
            },
            price_raw: order.price_raw,
            size_raw_decimal: order.size_raw.to_str_radix(10),
            last_block_number: order.last_block_number,
            last_transaction_hash_hex: hash_hex(&order.last_transaction_hash),
            last_log_index: order.last_log_index,
            last_timestamp_ns: order.last_timestamp_ns,
        }
    }

    fn to_active_order(&self) -> Result<ActiveOrder> {
        Ok(ActiveOrder {
            order_id: self.order_id,
            owner: parse_address(&self.owner_hex)?,
            side: match self.side.as_str() {
                "Buy" => Side::Buy,
                "Sell" => Side::Sell,
                other => bail!("invalid persisted side {other}"),
            },
            price_raw: self.price_raw,
            size_raw: parse_decimal_biguint(&self.size_raw_decimal)?,
            last_block_number: self.last_block_number,
            last_transaction_hash: parse_hash32(&self.last_transaction_hash_hex)?,
            last_log_index: self.last_log_index,
            last_timestamp_ns: self.last_timestamp_ns,
        })
    }
}

#[derive(Serialize, Deserialize)]
struct PersistedPosition {
    block_number: u64,
    transaction_index: u64,
    log_index: u64,
    transaction_hash_hex: String,
    block_hash_hex: Option<String>,
}

impl PersistedPosition {
    fn from_event(event: &DecodedEvent) -> Self {
        Self {
            block_number: event.block_number,
            transaction_index: event.transaction_index,
            log_index: event.log_index,
            transaction_hash_hex: hash_hex(&event.transaction_hash),
            block_hash_hex: event.block_hash.map(|hash| hash_hex(&hash)),
        }
    }
}

fn build_incremental_avro(event: &DecodedEvent, params: &MarketParams) -> Result<Value> {
    let event_type = match &event.payload {
        EventPayload::OrderCreated { .. } => Value::Enum(1, "OrderCreated".to_string()),
        EventPayload::OrderCanceled { .. } => Value::Enum(2, "OrderCanceled".to_string()),
        EventPayload::Trade { .. } => Value::Enum(3, "Trade".to_string()),
    };

    let payload = match &event.payload {
        EventPayload::OrderCreated {
            order_id,
            owner,
            side,
            price_raw,
            size_raw,
        } => Value::Union(
            0,
            Box::new(Value::Record(vec![
                ("orderId".to_string(), Value::Long(*order_id as i64)),
                ("owner".to_string(), Value::Fixed(20, owner.to_vec())),
                ("side".to_string(), side.avro_enum()),
                ("priceRaw".to_string(), Value::Long(*price_raw as i64)),
                (
                    "price".to_string(),
                    decimal_value_from_biguint(&round_to_scale_6(
                        &BigUint::from(*price_raw),
                        &BigUint::from(params.price_precision),
                    )),
                ),
                ("sizeRaw".to_string(), decimal_value_from_biguint(size_raw)),
                (
                    "size".to_string(),
                    decimal_value_from_biguint(&round_to_scale_6(size_raw, &params.size_precision)),
                ),
            ])),
        ),
        EventPayload::OrderCanceled {
            order_id,
            owner,
            side,
            price_raw,
            size_raw,
        } => Value::Union(
            1,
            Box::new(Value::Record(vec![
                ("orderId".to_string(), Value::Long(*order_id as i64)),
                ("owner".to_string(), Value::Fixed(20, owner.to_vec())),
                ("side".to_string(), side.avro_enum()),
                ("priceRaw".to_string(), Value::Long(*price_raw as i64)),
                (
                    "price".to_string(),
                    decimal_value_from_biguint(&round_to_scale_6(
                        &BigUint::from(*price_raw),
                        &BigUint::from(params.price_precision),
                    )),
                ),
                ("sizeRaw".to_string(), decimal_value_from_biguint(size_raw)),
                (
                    "size".to_string(),
                    decimal_value_from_biguint(&round_to_scale_6(size_raw, &params.size_precision)),
                ),
            ])),
        ),
        EventPayload::Trade {
            order_id,
            side,
            maker,
            taker,
            price_raw,
            filled_size_raw,
            remaining_size_raw,
        } => {
            let price_scale = pow10_biguint(18);
            let notional_scale = &params.size_precision * &price_scale;
            let notional_raw = filled_size_raw * price_raw;
            Value::Union(
                2,
                Box::new(Value::Record(vec![
                    ("orderId".to_string(), Value::Long(*order_id as i64)),
                    ("side".to_string(), side.avro_enum()),
                    ("maker".to_string(), Value::Fixed(20, maker.to_vec())),
                    ("taker".to_string(), Value::Fixed(20, taker.to_vec())),
                    (
                        "priceRaw".to_string(),
                        decimal_value_from_biguint(price_raw),
                    ),
                    (
                        "price".to_string(),
                        decimal_value_from_biguint(&round_to_scale_6(price_raw, &price_scale)),
                    ),
                    (
                        "filledSizeRaw".to_string(),
                        decimal_value_from_biguint(filled_size_raw),
                    ),
                    (
                        "filledSize".to_string(),
                        decimal_value_from_biguint(&round_to_scale_6(
                            filled_size_raw,
                            &params.size_precision,
                        )),
                    ),
                    (
                        "remainingSizeRaw".to_string(),
                        decimal_value_from_biguint(remaining_size_raw),
                    ),
                    (
                        "remainingSize".to_string(),
                        decimal_value_from_biguint(&round_to_scale_6(
                            remaining_size_raw,
                            &params.size_precision,
                        )),
                    ),
                    (
                        "notional".to_string(),
                        decimal_value_from_biguint(&round_to_scale_6(
                            &notional_raw,
                            &notional_scale,
                        )),
                    ),
                ])),
            )
        }
    };

    Ok(Value::Record(vec![
        ("eventType".to_string(), event_type),
        (
            "blockNumber".to_string(),
            Value::Long(event.block_number as i64),
        ),
        (
            "transactionIndex".to_string(),
            Value::Long(event.transaction_index as i64),
        ),
        ("logIndex".to_string(), Value::Long(event.log_index as i64)),
        ("timestampNs".to_string(), Value::Long(event.timestamp_ns)),
        (
            "transactionHash".to_string(),
            Value::Fixed(32, event.transaction_hash.to_vec()),
        ),
        ("payload".to_string(), payload),
    ]))
}

fn build_snapshot_avro(snapshot_timestamp_ns: i64, market: &MarketRuntime) -> Result<Value> {
    let mut bids: Vec<&ActiveOrder> = market
        .orders
        .values()
        .filter(|order| matches!(order.side, Side::Buy))
        .collect();
    bids.sort_by(|left, right| {
        right
            .price_raw
            .cmp(&left.price_raw)
            .then_with(|| left.order_id.cmp(&right.order_id))
    });

    let mut asks: Vec<&ActiveOrder> = market
        .orders
        .values()
        .filter(|order| matches!(order.side, Side::Sell))
        .collect();
    asks.sort_by(|left, right| {
        left.price_raw
            .cmp(&right.price_raw)
            .then_with(|| left.order_id.cmp(&right.order_id))
    });

    let bids = bids
        .into_iter()
        .map(|order| snapshot_order_value(order, &market.params))
        .collect::<Result<Vec<_>>>()?;
    let asks = asks
        .into_iter()
        .map(|order| snapshot_order_value(order, &market.params))
        .collect::<Result<Vec<_>>>()?;

    let last_position = market
        .orders
        .values()
        .max_by_key(|order| (order.last_block_number, order.last_log_index));

    Ok(Value::Record(vec![
        (
            "snapshotTimestampNs".to_string(),
            Value::Long(snapshot_timestamp_ns),
        ),
        (
            "lastBlockNumber".to_string(),
            match last_position {
                Some(order) => {
                    Value::Union(1, Box::new(Value::Long(order.last_block_number as i64)))
                }
                None => Value::Union(0, Box::new(Value::Null)),
            },
        ),
        (
            "lastTransactionHash".to_string(),
            match last_position {
                Some(order) => Value::Union(
                    1,
                    Box::new(Value::Fixed(32, order.last_transaction_hash.to_vec())),
                ),
                None => Value::Union(0, Box::new(Value::Null)),
            },
        ),
        (
            "lastLogIndex".to_string(),
            match last_position {
                Some(order) => Value::Union(1, Box::new(Value::Long(order.last_log_index as i64))),
                None => Value::Union(0, Box::new(Value::Null)),
            },
        ),
        ("bids".to_string(), Value::Array(bids)),
        ("asks".to_string(), Value::Array(asks)),
    ]))
}

fn snapshot_order_value(order: &ActiveOrder, params: &MarketParams) -> Result<Value> {
    Ok(Value::Record(vec![
        ("orderId".to_string(), Value::Long(order.order_id as i64)),
        ("owner".to_string(), Value::Fixed(20, order.owner.to_vec())),
        ("priceRaw".to_string(), Value::Long(order.price_raw as i64)),
        (
            "price".to_string(),
            decimal_value_from_biguint(&round_to_scale_6(
                &BigUint::from(order.price_raw),
                &BigUint::from(params.price_precision),
            )),
        ),
        (
            "sizeRaw".to_string(),
            decimal_value_from_biguint(&order.size_raw),
        ),
        (
            "size".to_string(),
            decimal_value_from_biguint(&round_to_scale_6(&order.size_raw, &params.size_precision)),
        ),
    ]))
}

fn decimal_value_from_biguint(value: &BigUint) -> Value {
    Value::Decimal(Decimal::from(encode_decimal_bytes(value)))
}

fn round_to_scale_6(raw: &BigUint, scale: &BigUint) -> BigUint {
    let precision = BigUint::from(1_000_000u64);
    if scale.is_zero() {
        return raw * precision;
    }
    let half = scale >> 1usize;
    ((raw * &precision) + half) / scale
}

fn encode_decimal_bytes(value: &BigUint) -> Vec<u8> {
    if value.is_zero() {
        return vec![0];
    }
    let bigint = BigInt::from_biguint(Sign::Plus, value.clone());
    let mut bytes = bigint.to_signed_bytes_be();
    if bytes.first().map(|byte| byte & 0x80 != 0).unwrap_or(false) {
        let mut prefixed = Vec::with_capacity(bytes.len() + 1);
        prefixed.push(0);
        prefixed.extend(bytes);
        return prefixed;
    }
    bytes.shrink_to_fit();
    bytes
}

fn parse_new_head_message(message: Message, subscription_id: &str) -> Result<Option<u64>> {
    match message {
        Message::Text(text) => {
            let value: JsonValue = serde_json::from_str(&text)
                .with_context(|| format!("failed to decode websocket message: {text}"))?;

            if value.get("result").is_some() && value.get("id").is_some() {
                return Ok(None);
            }
            if value.get("method").and_then(JsonValue::as_str) != Some("eth_subscription") {
                return Ok(None);
            }

            let notification: WsNotification =
                serde_json::from_value(value).context("failed to decode head notification")?;
            if notification.params.subscription != subscription_id {
                return Ok(None);
            }
            let number = notification
                .params
                .result
                .number
                .ok_or_else(|| anyhow!("newHeads notification missing block number"))?;
            Ok(Some(parse_hex_u64(&number)?))
        }
        Message::Ping(_) | Message::Pong(_) => Ok(None),
        Message::Binary(_) => Ok(None),
        Message::Frame(_) => Ok(None),
        Message::Close(frame) => bail!("websocket closed: {frame:?}"),
    }
}

fn parse_markets(file_config: Option<&KuruMarketDataConfigFile>) -> Result<Vec<MarketConfig>> {
    if let Some(file_config) = file_config {
        if file_config.markets.is_empty() {
            bail!("market data config must contain at least one market");
        }
        return market_configs_from_file(&file_config.markets);
    }

    let symbol = env::var("MARKET_SYMBOL").unwrap_or_else(|_| DEFAULT_MARKET_SYMBOL.to_string());
    let address = env::var("MARKET_ADDRESS").unwrap_or_else(|_| DEFAULT_MARKET_ADDRESS.to_string());
    Ok(vec![MarketConfig {
        symbol,
        address: parse_address(&address)?,
    }])
}

fn market_configs_from_file(markets: &[KuruMarketDataConfigMarket]) -> Result<Vec<MarketConfig>> {
    markets
        .iter()
        .map(|market| {
            Ok(MarketConfig {
                symbol: market.symbol.clone(),
                address: parse_address(&market.address)?,
            })
        })
        .collect()
}

fn env_var_any(keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| env::var(key).ok())
}

fn resolve_data_path(data_dir: &Path, path: PathBuf) -> PathBuf {
    if path.is_absolute() {
        path
    } else {
        data_dir.join(path)
    }
}

fn default_checkpoint_path(data_dir: &Path) -> PathBuf {
    data_dir
        .join("checkpoints")
        .join("kuru-market-data.checkpoint.json")
}

fn parse_bool_env(value: &str) -> Result<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "y" | "on" => Ok(true),
        "0" | "false" | "no" | "n" | "off" => Ok(false),
        other => bail!("invalid boolean value {other}"),
    }
}

fn should_write_timestamp(
    timestamp_ns: i64,
    write_start_ns: Option<i64>,
    write_end_ns: Option<i64>,
) -> bool {
    if let Some(write_start_ns) = write_start_ns {
        if timestamp_ns < write_start_ns {
            return false;
        }
    }
    if let Some(write_end_ns) = write_end_ns {
        if timestamp_ns >= write_end_ns {
            return false;
        }
    }
    true
}

fn floor_to_minute(timestamp_ns: i64) -> i64 {
    timestamp_ns.div_euclid(MINUTE_NS) * MINUTE_NS
}

fn floor_to_window_start(timestamp_ns: i64) -> i64 {
    timestamp_ns.div_euclid(THREE_HOURS_NS) * THREE_HOURS_NS
}

fn market_window_dir(base_dir: &Path, market_address: &Address20, timestamp_ns: i64) -> PathBuf {
    let dt = Utc.timestamp_nanos(timestamp_ns);
    base_dir
        .join(address_hex(market_address))
        .join(format!("{:04}", dt.year()))
        .join(format!("{:02}", dt.month()))
        .join(format!("{:02}", dt.day()))
}

fn random_marker() -> [u8; 16] {
    rand::random()
}

fn to_hex_quantity(value: u64) -> String {
    format!("0x{value:x}")
}

fn parse_hex_u64(value: &str) -> Result<u64> {
    let trimmed = value.trim_start_matches("0x");
    u64::from_str_radix(trimmed, 16).with_context(|| format!("invalid hex quantity {value}"))
}

fn parse_address(value: &str) -> Result<Address20> {
    parse_hex_bytes::<20>(value)
}

fn parse_hash32(value: &str) -> Result<Hash32> {
    parse_hex_bytes::<32>(value)
}

fn parse_hex_bytes<const N: usize>(value: &str) -> Result<[u8; N]> {
    let bytes = hex::decode(value.trim_start_matches("0x"))
        .with_context(|| format!("invalid hex {value}"))?;
    if bytes.len() != N {
        bail!("expected {N} bytes, got {} for {value}", bytes.len());
    }
    let mut out = [0u8; N];
    out.copy_from_slice(&bytes);
    Ok(out)
}

fn address_hex(address: &Address20) -> String {
    format!("0x{}", hex::encode(address))
}

fn hash_hex(hash: &Hash32) -> String {
    format!("0x{}", hex::encode(hash))
}

fn hex_seconds_to_ns(value: &str) -> Result<i64> {
    let seconds = parse_hex_u64(value)?;
    let seconds = i64::try_from(seconds).context("block timestamp exceeds i64")?;
    seconds
        .checked_mul(1_000_000_000)
        .ok_or_else(|| anyhow!("timestamp overflow for {value}"))
}

fn abi_words(data: &str) -> Result<Vec<Vec<u8>>> {
    let bytes = hex::decode(data.trim_start_matches("0x"))
        .with_context(|| format!("invalid ABI hex {data}"))?;
    if bytes.len() % 32 != 0 {
        bail!("ABI payload length {} is not a multiple of 32", bytes.len());
    }
    Ok(bytes.chunks(32).map(|chunk| chunk.to_vec()).collect())
}

fn ensure_words(words: &[Vec<u8>], expected: usize, label: &str) -> Result<()> {
    if words.len() < expected {
        bail!(
            "{label} expected at least {expected} ABI words, got {}",
            words.len()
        );
    }
    Ok(())
}

fn decode_order_created_payload(data_words: &[Vec<u8>]) -> Result<EventPayload> {
    ensure_words(data_words, 5, "OrderCreated")?;
    Ok(EventPayload::OrderCreated {
        order_id: uint_word_to_u64(&data_words[0])?,
        owner: word_to_address(&data_words[1])?,
        side: bool_word_to_side(&data_words[4])?,
        price_raw: word_to_u64(&data_words[3])?,
        size_raw: word_to_biguint(&data_words[2])?,
    })
}

fn decode_flip_order_created_payload(data_words: &[Vec<u8>], topic0: &str) -> Result<EventPayload> {
    let label = if topic0 == FLIP_ORDER_CREATED_TOPIC0 {
        "FlipOrderCreated"
    } else {
        "FlippedOrderCreated"
    };
    ensure_words(data_words, 7, label)?;

    // Both flip creation events carry flippedId and flippedPrice, but the
    // active book order is represented by orderId, owner, size, price, isBuy.
    Ok(EventPayload::OrderCreated {
        order_id: uint_word_to_u64(&data_words[0])?,
        owner: word_to_address(&data_words[2])?,
        side: bool_word_to_side(&data_words[6])?,
        price_raw: word_to_u64(&data_words[4])?,
        size_raw: word_to_biguint(&data_words[3])?,
    })
}

fn word_to_biguint(word: &[u8]) -> Result<BigUint> {
    if word.len() != 32 {
        bail!("expected 32-byte word, got {}", word.len());
    }
    Ok(BigUint::from_bytes_be(word))
}

fn word_to_u64(word: &[u8]) -> Result<u64> {
    word_to_biguint(word)?
        .to_u64()
        .ok_or_else(|| anyhow!("value does not fit in u64"))
}

fn uint_word_to_u64(word: &[u8]) -> Result<u64> {
    word_to_u64(word)
}

fn word_to_address(word: &[u8]) -> Result<Address20> {
    if word.len() != 32 {
        bail!("expected 32-byte word, got {}", word.len());
    }
    let mut out = [0u8; 20];
    out.copy_from_slice(&word[12..32]);
    Ok(out)
}

fn bool_word_to_side(word: &[u8]) -> Result<Side> {
    match word.last().copied().unwrap_or(0) {
        0 => Ok(Side::Sell),
        1 => Ok(Side::Buy),
        value => bail!("invalid bool word last byte {value}"),
    }
}

fn pow10_biguint(exponent: u32) -> BigUint {
    BigUint::from(10u32).pow(exponent)
}

fn parse_decimal_biguint(value: &str) -> Result<BigUint> {
    BigUint::parse_bytes(value.as_bytes(), 10)
        .ok_or_else(|| anyhow!("invalid decimal integer {value}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Timelike;

    #[test]
    fn window_floor_aligns_to_midnight_utc() {
        let ts = Utc
            .with_ymd_and_hms(2026, 5, 27, 5, 17, 42)
            .single()
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        let floored = floor_to_window_start(ts);
        let dt = Utc.timestamp_nanos(floored);
        assert_eq!(dt.hour(), 3);
        assert_eq!(dt.minute(), 0);
        assert_eq!(dt.second(), 0);
    }

    #[test]
    fn scale_rounding_matches_expected_examples() {
        let raw = BigUint::from(2_461_900u64);
        let scale = BigUint::from(100_000_000u64);
        let scaled = round_to_scale_6(&raw, &scale);
        assert_eq!(scaled.to_str_radix(10), "24619");
    }

    #[test]
    fn parses_market_data_config_markets() {
        let config: KuruMarketDataConfigFile = serde_json::from_str(
            r#"{
              "markets": [
                {
                  "symbol": "MON/USDC",
                  "address": "0x065c9d28e428a0db40191a54d33d5b7c71a9c394"
                },
                {
                  "symbol": "WETH/USDC",
                  "address": "0xa6aFD386135B7D41A6C40C525abC4A1019b0D132"
                }
              ]
            }"#,
        )
        .unwrap();

        let markets = market_configs_from_file(&config.markets).unwrap();
        assert_eq!(markets.len(), 2);
        assert_eq!(markets[0].symbol, "MON/USDC");
        assert_eq!(
            address_hex(&markets[1].address),
            "0xa6afd386135b7d41a6c40c525abc4a1019b0d132"
        );
    }

    #[test]
    fn decodes_flipped_order_created_as_order_created() {
        let data_words = abi_words(
            "0x\
             0000000000000000000000000000000000000000000000000000000002ec7130\
             0000000000000000000000000000000000000000000000000000000000000000\
             000000000000000000000000f7fb0e8ee62d9fcb03400da745ca6e7bf3ca4a09\
             000000000000000000000000000000000000000000000000000001e264acb54f\
             000000000000000000000000000000000000000000000000000000000024eb2c\
             000000000000000000000000000000000000000000000000000000000024ed20\
             0000000000000000000000000000000000000000000000000000000000000001",
        )
        .unwrap();

        let payload =
            decode_flip_order_created_payload(&data_words, FLIPPED_ORDER_CREATED_TOPIC0).unwrap();
        match payload {
            EventPayload::OrderCreated {
                order_id,
                owner,
                side,
                price_raw,
                size_raw,
            } => {
                assert_eq!(order_id, 49_049_904);
                assert_eq!(
                    address_hex(&owner),
                    "0xf7fb0e8ee62d9fcb03400da745ca6e7bf3ca4a09"
                );
                assert_eq!(side, Side::Buy);
                assert_eq!(price_raw, 2_419_500);
                assert_eq!(size_raw, BigUint::from(2_071_863_276_879u64));
            }
            _ => panic!("expected normalized OrderCreated payload"),
        }
    }
}
