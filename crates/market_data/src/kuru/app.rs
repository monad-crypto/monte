use super::*;

pub(super) struct App {
    pub(super) config: Config,
    pub(super) incremental_schema: &'static Schema,
    pub(super) snapshot_schema: &'static Schema,
    pub(super) rpc: RpcClient,
    pub(super) clickhouse: Option<ClickHouseClient>,
    pub(super) markets: HashMap<String, MarketRuntime>,
    pub(super) checkpoint: CheckpointFile,
    pub(super) next_block: u64,
    /// Latest finalized block; capture never goes past it.
    pub(super) finalized_head: u64,
    pub(super) block_cache: HashMap<u64, BlockInfo>,
    pub(super) publisher: BestEffortNatsPublisher,
    pub(super) publisher_session_id: String,
}

pub(super) struct KuruConfigRefresh {
    pub(super) config: Config,
    pub(super) markets: Vec<PreparedKuruMarket>,
}

pub(super) struct PreparedKuruMarket {
    pub(super) config: MarketConfig,
    pub(super) params: MarketParams,
}

impl App {
    pub(super) async fn new(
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
        let clickhouse = match (config.end_block, config.clickhouse_url.as_deref()) {
            (Some(_), Some(url)) => Some(ClickHouseClient::new(url, config.rpc_timeout_secs)?),
            _ => None,
        };
        if clickhouse.is_some() {
            eprintln!("using ClickHouse as the Kuru historical log source");
        }
        let publisher = BestEffortNatsPublisher::from_env("kuru-market-data-writer");
        let publisher_session_id = new_publisher_session_id("kuru");
        // Live and RPC capture only process finalized blocks, so nothing
        // archived or published can be reorganized away.
        let finalized_head = if let (Some(end_block), Some(_)) = (config.end_block, &clickhouse) {
            end_block
        } else {
            rpc.finalized_block().await?
        };
        let confirmed_head = finalized_head;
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
            let normalizer = normalizer_from_active_orders(orders.values(), &params)?;

            let codec = config.avro_codec.codec();
            let incremental_writer = new_rotating_writer(
                &config,
                DatasetKind::Incremental,
                incremental_schema,
                codec,
                market_cfg,
                cp_market.and_then(|m| m.incremental_file.clone()),
            )?;
            let snapshot_writer = new_rotating_writer(
                &config,
                DatasetKind::Snapshot,
                snapshot_schema,
                codec,
                market_cfg,
                cp_market.and_then(|m| m.snapshot_file.clone()),
            )?;

            markets.insert(
                address_hex(&market_cfg.address),
                MarketRuntime {
                    config: market_cfg.clone(),
                    params,
                    publisher: publisher.clone(),
                    publisher_session_id: publisher_session_id.clone(),
                    live_sequence_number: 0,
                    orders,
                    normalizer,
                    last_position: cp_market
                        .and_then(|market| market.last_position.clone())
                        .map(|position| position.to_position())
                        .transpose()?,
                    last_snapshot_minute_ns: cp_market.and_then(|m| m.last_snapshot_minute_ns),
                    incremental_writer,
                    snapshot_writer,
                },
            );
        }

        let mut app = Self {
            config,
            incremental_schema,
            snapshot_schema,
            rpc,
            clickhouse,
            markets,
            checkpoint,
            next_block,
            finalized_head,
            block_cache: HashMap::new(),
            publisher,
            publisher_session_id,
        };

        app.seed_snapshot_cursors(confirmed_head).await?;
        Ok(app)
    }

    pub(super) async fn run(&mut self) -> Result<()> {
        self.catch_up_to_confirmed().await?;
        self.flush_and_checkpoint().await?;

        if self.config.end_block.is_some() {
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

    pub(super) async fn live_loop(&mut self) -> Result<()> {
        let mut tracker = MonadBlockTracker::new(self.rpc.evm().clone(), "Kuru");

        let mut tick = time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        let refresh_rpc = self.rpc.clone();
        let mut config_refresh = spawn_config_watcher(
            &["MARKET_DATA_CONFIG", "KURU_MARKET_DATA_CONFIG"],
            move || {
                let rpc = refresh_rpc.clone();
                async move {
                    let config = Config::from_env()?;
                    let mut markets = Vec::with_capacity(config.markets.len());
                    for market in &config.markets {
                        let params =
                            rpc.market_params(market.address).await.with_context(|| {
                                format!("failed to load market params for {}", market.symbol)
                            })?;
                        markets.push(PreparedKuruMarket {
                            config: market.clone(),
                            params,
                        });
                    }
                    Ok(KuruConfigRefresh { config, markets })
                }
            },
        )?;

        loop {
            tokio::select! {
                _ = tick.tick() => {
                    let now_ns = Utc::now().timestamp_nanos_opt().context("system clock returned no nanos")?;
                    // Snapshot boundaries are advanced by confirmed block processing.
                    // Advancing them from wall-clock time can write snapshots ahead of
                    // the confirmed event stream when confirmations lag the clock.
                    self.close_expired_writers(now_ns)?;
                    self.flush_and_checkpoint().await?;
                }
                refresh = recv_refresh(&mut config_refresh) => {
                    if let Some(refresh) = refresh {
                        self.refresh_config(refresh)?;
                    } else {
                        config_refresh = None;
                    }
                }
                event = tracker.next_event() => {
                    if let BlockEvent::Finalized(head) = event? {
                        self.finalized_head = self.finalized_head.max(head.number);
                        self.catch_up_to_confirmed().await?;
                        self.flush_and_checkpoint().await?;
                    }
                }
            }
        }
    }

    pub(super) fn refresh_config(&mut self, refresh: KuruConfigRefresh) -> Result<()> {
        let KuruConfigRefresh {
            config: new_config,
            markets,
        } = refresh;
        let new_markets = markets
            .into_iter()
            .filter(|market| {
                !self
                    .markets
                    .contains_key(&address_hex(&market.config.address))
            })
            .collect::<Vec<_>>();
        for market in new_markets {
            let symbol = market.config.symbol.clone();
            let address = address_hex(&market.config.address);
            self.add_market(market)?;
            eprintln!("hot-added Kuru market {} {}", symbol, address);
        }
        self.config.markets = new_config.markets;
        Ok(())
    }

    pub(super) fn add_market(&mut self, market: PreparedKuruMarket) -> Result<()> {
        let market_cfg = market.config;
        let params = market.params;
        let cp_market = self.checkpoint.market(&market_cfg.address);
        let orders = cp_market
            .map(|m| {
                m.orders
                    .iter()
                    .map(|order| Ok((order.order_id, order.to_active_order()?)))
                    .collect::<Result<HashMap<_, _>>>()
            })
            .transpose()?
            .unwrap_or_default();
        let normalizer = normalizer_from_active_orders(orders.values(), &params)?;

        let codec = self.config.avro_codec.codec();
        let incremental_writer = new_rotating_writer(
            &self.config,
            DatasetKind::Incremental,
            self.incremental_schema,
            codec,
            &market_cfg,
            cp_market.and_then(|m| m.incremental_file.clone()),
        )?;
        let snapshot_writer = new_rotating_writer(
            &self.config,
            DatasetKind::Snapshot,
            self.snapshot_schema,
            codec,
            &market_cfg,
            cp_market.and_then(|m| m.snapshot_file.clone()),
        )?;

        self.markets.insert(
            address_hex(&market_cfg.address),
            MarketRuntime {
                config: market_cfg,
                params,
                publisher: self.publisher.clone(),
                publisher_session_id: self.publisher_session_id.clone(),
                live_sequence_number: 0,
                orders,
                normalizer,
                last_position: cp_market
                    .and_then(|market| market.last_position.clone())
                    .map(|position| position.to_position())
                    .transpose()?,
                last_snapshot_minute_ns: cp_market.and_then(|m| m.last_snapshot_minute_ns),
                incremental_writer,
                snapshot_writer,
            },
        );
        Ok(())
    }

    pub(super) async fn catch_up_to_confirmed(&mut self) -> Result<()> {
        let confirmed_head = if self.uses_clickhouse_history() {
            self.config.end_block.unwrap_or(self.finalized_head)
        } else {
            self.finalized_head
        };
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

    pub(super) async fn process_range(&mut self, from_block: u64, to_block: u64) -> Result<()> {
        let mut events = Vec::new();
        let market_fetches = self
            .markets
            .values()
            .map(|market| (market.config.address, market.config.symbol.clone()))
            .collect::<Vec<_>>();
        for (market_address, market_symbol) in market_fetches {
            let raw_logs = self
                .logs_for_market(market_address, &market_symbol, from_block, to_block)
                .await?;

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

    pub(super) async fn decode_log(&mut self, raw: RpcLog) -> Result<DecodedEvent> {
        let market_address = parse_address(
            raw.address
                .as_deref()
                .ok_or_else(|| anyhow!("Kuru log is missing address"))?,
        )?;
        let market_key = address_hex(&market_address);
        if !self.markets.contains_key(&market_key) {
            bail!("received log for unconfigured market {market_key}");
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
            received_timestamp_ns: raw.received_timestamp_ns.unwrap_or(timestamp_ns),
            transaction_hash,
            block_hash,
            payload,
        })
    }

    pub(super) fn apply_event(&mut self, event: DecodedEvent) -> Result<()> {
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
        market.remove_crossed_orders(&event)?;
        market.last_position = Some(PersistedPosition::from_event(&event));

        match &event.payload {
            EventPayload::OrderCreated {
                order_id,
                owner,
                side,
                price_raw,
                size_raw,
                ..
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
            market.publish_live_incremental_event(&event);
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

    pub(super) fn emit_snapshots_through(&mut self, target_minute_ns: i64) -> Result<()> {
        let write_start_ns = self.config.write_start_ns;
        let write_end_ns = self.config.write_end_ns;
        for market in self.markets.values_mut() {
            while market.next_snapshot_boundary(target_minute_ns) {
                let snapshot_time = market
                    .last_snapshot_minute_ns
                    .expect("snapshot boundary set");
                if should_write_timestamp(snapshot_time, write_start_ns, write_end_ns) {
                    let snapshot_value = build_snapshot_avro(snapshot_time, market)?;
                    market.publish_live_snapshot(snapshot_time);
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

    pub(super) async fn flush_and_checkpoint(&mut self) -> Result<()> {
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
                    last_position: market.last_position.clone(),
                    orders: market
                        .orders
                        .values()
                        .cloned()
                        .map(PersistedOrder::from_active_order)
                        .collect(),
                    incremental_file: market.incremental_writer.current_file_state()?,
                    snapshot_file: market.snapshot_writer.current_file_state()?,
                })
            })
            .collect::<Result<Vec<_>>>()?;

        self.checkpoint.save(&self.config.checkpoint_path)
    }

    pub(super) async fn finalize_and_checkpoint(&mut self) -> Result<()> {
        for market in self.markets.values_mut() {
            market.incremental_writer.close()?;
            market.snapshot_writer.close()?;
        }
        self.flush_and_checkpoint().await
    }

    pub(super) fn close_expired_writers(&mut self, now_ns: i64) -> Result<()> {
        for market in self.markets.values_mut() {
            market.incremental_writer.close_expired(now_ns)?;
            market.snapshot_writer.close_expired(now_ns)?;
        }
        Ok(())
    }

    pub(super) async fn block_info(&mut self, block_number: u64) -> Result<BlockInfo> {
        if let Some(info) = self.block_cache.get(&block_number) {
            return Ok(info.clone());
        }

        let info = if let Some(clickhouse) = &self.clickhouse {
            clickhouse.block_info(block_number).await
        } else {
            self.rpc.block_info(block_number).await
        }?;
        self.block_cache.insert(block_number, info.clone());
        Ok(info)
    }

    pub(super) async fn logs_for_market(
        &self,
        market_address: Address20,
        market_symbol: &str,
        from_block: u64,
        to_block: u64,
    ) -> Result<Vec<RpcLog>> {
        if let Some(clickhouse) = &self.clickhouse {
            return clickhouse
                .logs_by_address(
                    &address_hex(&market_address),
                    KURU_MARKET_EVENT_TOPIC0S,
                    from_block,
                    to_block,
                )
                .await
                .with_context(|| {
                    format!(
                        "failed to fetch Kuru ClickHouse logs for {market_symbol} in blocks {from_block}..{to_block}"
                    )
                });
        }
        self.rpc
            .logs(market_address, from_block, to_block)
            .await
            .with_context(|| {
                format!(
                    "failed to fetch Kuru RPC logs for {market_symbol} in blocks {from_block}..{to_block}"
                )
            })
    }

    pub(super) fn uses_clickhouse_history(&self) -> bool {
        self.clickhouse.is_some() && self.config.end_block.is_some()
    }

    pub(super) async fn seed_snapshot_cursors(&mut self, confirmed_head: u64) -> Result<()> {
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

    pub(super) fn should_write_timestamp(&self, timestamp_ns: i64) -> bool {
        should_write_timestamp(
            timestamp_ns,
            self.config.write_start_ns,
            self.config.write_end_ns,
        )
    }
}

fn new_rotating_writer(
    config: &Config,
    dataset_kind: DatasetKind,
    schema: &'static Schema,
    codec: Codec,
    market: &MarketConfig,
    resume_state: Option<PersistedOpenFile>,
) -> Result<RotatingAvroWriter> {
    if config.end_block.is_none() {
        RotatingAvroWriter::new_background(
            dataset_kind,
            schema,
            codec,
            config.data_dir.clone(),
            market,
            config.segment_duration,
            resume_state,
        )
    } else {
        Ok(RotatingAvroWriter::new(
            dataset_kind,
            schema,
            codec,
            config.data_dir.clone(),
            market,
            config.segment_duration,
            resume_state,
        ))
    }
}
