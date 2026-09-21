use super::*;

pub(super) struct App {
    pub(super) config: Config,
    pub(super) event_schema: &'static Schema,
    pub(super) snapshot_schema: &'static Schema,
    pub(super) rpc: RpcClient,
    pub(super) clickhouse: Option<ClickHouseClient>,
    pub(super) markets: HashMap<u64, MarketRuntime>,
    pub(super) checkpoint: CheckpointFile,
    pub(super) next_block: u64,
    pub(super) latest_head: u64,
    pub(super) block_cache: HashMap<u64, BlockInfo>,
    pub(super) current_transaction: Option<Hash32>,
    pub(super) order_context: Option<PendingOrderContext>,
    pub(super) unconfigured_market_diagnostics: SummarizedDiagnostics<u64>,
    pub(super) publisher: BestEffortNatsPublisher,
    pub(super) publisher_session_id: String,
}

impl App {
    pub(super) async fn new(
        config: Config,
        event_schema: &'static Schema,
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
            eprintln!("using ClickHouse as the Perpl historical log source");
        }
        let publisher = BestEffortNatsPublisher::from_env("perpl-market-data-writer");
        let publisher_session_id = new_publisher_session_id("perpl");
        let latest_head = if let (Some(end_block), Some(_)) = (config.end_block, &clickhouse) {
            end_block
        } else {
            rpc.block_number().await?
        };
        let confirmed_head = if let (Some(end_block), Some(_)) = (config.end_block, &clickhouse) {
            end_block
        } else {
            latest_head.saturating_sub(config.confirmations)
        };
        let checkpoint = CheckpointFile::load(&config.checkpoint_path)?;
        let next_block = checkpoint.next_block.unwrap_or_else(|| {
            config
                .start_block
                .unwrap_or(confirmed_head.saturating_add(1))
        });

        let mut markets = HashMap::new();
        for market_cfg in &config.markets {
            let cp_market = checkpoint.market(market_cfg.id);
            let orders = cp_market
                .map(|market| {
                    market
                        .orders
                        .iter()
                        .map(|order| {
                            let active = order.to_active_order()?;
                            Ok((active.key(), active))
                        })
                        .collect::<Result<HashMap<_, _>>>()
                })
                .transpose()?
                .unwrap_or_default();
            let codec = config.avro_codec.codec();
            let event_writer = RotatingAvroWriter::new_background(
                DatasetKind::OrderEvent,
                event_schema,
                codec,
                config.data_dir.clone(),
                market_cfg,
                config.instance_address,
                config.segment_duration,
                cp_market.and_then(|market| market.event_file.clone()),
            )?;
            let snapshot_writer = RotatingAvroWriter::new_background(
                DatasetKind::OrderBookSnapshot,
                snapshot_schema,
                codec,
                config.data_dir.clone(),
                market_cfg,
                config.instance_address,
                config.segment_duration,
                cp_market.and_then(|market| market.snapshot_file.clone()),
            )?;
            markets.insert(
                market_cfg.id,
                MarketRuntime {
                    config: market_cfg.clone(),
                    publisher: publisher.clone(),
                    publisher_session_id: publisher_session_id.clone(),
                    live_sequence_number: 0,
                    orders,
                    expired_orders: restore_expired_orders(cp_market)?,
                    next_queue_sequence: cp_market
                        .and_then(|market| market.next_queue_sequence)
                        .unwrap_or(1),
                    last_snapshot_minute_ns: cp_market.and_then(|m| m.last_snapshot_minute_ns),
                    last_position: cp_market
                        .and_then(|market| market.last_position.clone())
                        .map(|position| position.to_position())
                        .transpose()?,
                    event_writer,
                    snapshot_writer,
                },
            );
        }

        let mut app = Self {
            config,
            event_schema,
            snapshot_schema,
            rpc,
            clickhouse,
            markets,
            checkpoint,
            next_block,
            latest_head,
            block_cache: HashMap::new(),
            current_transaction: None,
            order_context: None,
            unconfigured_market_diagnostics: SummarizedDiagnostics::new(Duration::from_secs(
                DIAGNOSTIC_FLUSH_INTERVAL_SECS,
            )),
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
                    eprintln!("Perpl websocket loop failed: {error:#}");
                    time::sleep(Duration::from_secs(3)).await;
                }
            }
        }
    }

    pub(super) async fn live_loop(&mut self) -> Result<()> {
        let (mut ws, subscription_id) = self.rpc.subscribe_new_heads().await?;
        eprintln!("subscribed to Perpl new heads: {subscription_id}");

        let mut tick = time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        let mut config_refresh = spawn_config_watcher(
            &["PERPL_MARKET_DATA_CONFIG", "MARKET_DATA_CONFIG"],
            || async { Config::from_env() },
        )?;
        loop {
            tokio::select! {
                _ = tick.tick() => {
                    let now_ns = Utc::now()
                        .timestamp_nanos_opt()
                        .context("system clock returned no nanos")?;
                    // Snapshot boundaries are advanced by confirmed block processing.
                    // Advancing them from wall-clock time can write snapshots ahead of
                    // the confirmed event stream when confirmations lag the clock.
                    self.close_expired_writers(now_ns)?;
                    self.flush_and_checkpoint().await?;
                }
                refresh = recv_refresh(&mut config_refresh) => {
                    if let Some(new_config) = refresh {
                        self.refresh_config(new_config)?;
                    } else {
                        config_refresh = None;
                    }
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

    pub(super) fn refresh_config(&mut self, new_config: Config) -> Result<()> {
        if new_config.instance_address != self.config.instance_address {
            eprintln!(
                "Perpl instance address changed; restart required to apply connection settings"
            );
            return Ok(());
        }

        let new_markets = new_config
            .markets
            .iter()
            .filter(|market| !self.markets.contains_key(&market.id))
            .cloned()
            .collect::<Vec<_>>();
        for market in new_markets {
            self.add_market(market.clone())?;
            eprintln!("hot-added Perpl market {} id {}", market.symbol, market.id);
        }
        self.config.markets = new_config.markets;
        Ok(())
    }

    pub(super) fn add_market(&mut self, market_cfg: MarketConfig) -> Result<()> {
        let cp_market = self.checkpoint.market(market_cfg.id);
        let orders = cp_market
            .map(|market| {
                market
                    .orders
                    .iter()
                    .map(|order| {
                        let active = order.to_active_order()?;
                        Ok((active.key(), active))
                    })
                    .collect::<Result<HashMap<_, _>>>()
            })
            .transpose()?
            .unwrap_or_default();
        let codec = self.config.avro_codec.codec();
        let event_writer = RotatingAvroWriter::new_background(
            DatasetKind::OrderEvent,
            self.event_schema,
            codec,
            self.config.data_dir.clone(),
            &market_cfg,
            self.config.instance_address,
            self.config.segment_duration,
            cp_market.and_then(|market| market.event_file.clone()),
        )?;
        let snapshot_writer = RotatingAvroWriter::new_background(
            DatasetKind::OrderBookSnapshot,
            self.snapshot_schema,
            codec,
            self.config.data_dir.clone(),
            &market_cfg,
            self.config.instance_address,
            self.config.segment_duration,
            cp_market.and_then(|market| market.snapshot_file.clone()),
        )?;
        self.markets.insert(
            market_cfg.id,
            MarketRuntime {
                config: market_cfg,
                publisher: self.publisher.clone(),
                publisher_session_id: self.publisher_session_id.clone(),
                live_sequence_number: 0,
                orders,
                expired_orders: restore_expired_orders(cp_market)?,
                next_queue_sequence: cp_market
                    .and_then(|market| market.next_queue_sequence)
                    .unwrap_or(1),
                last_snapshot_minute_ns: cp_market.and_then(|m| m.last_snapshot_minute_ns),
                last_position: cp_market
                    .and_then(|market| market.last_position.clone())
                    .map(|position| position.to_position())
                    .transpose()?,
                event_writer,
                snapshot_writer,
            },
        );
        Ok(())
    }

    pub(super) async fn catch_up_to_confirmed(&mut self) -> Result<()> {
        if !self.uses_clickhouse_history() {
            let latest_head = self.rpc.block_number().await?;
            if latest_head > self.latest_head {
                self.latest_head = latest_head;
            }
        }

        let confirmed_head = if self.uses_clickhouse_history() {
            self.config.end_block.unwrap_or(self.latest_head)
        } else {
            self.latest_head.saturating_sub(self.config.confirmations)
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
            let to_block = upper_bound
                .min(from_block.saturating_add(self.config.rpc_log_block_span.saturating_sub(1)));
            self.process_range(from_block, to_block).await?;
            self.next_block = to_block.saturating_add(1);
            self.flush_and_checkpoint().await?;
        }
        Ok(())
    }

    pub(super) async fn process_range(&mut self, from_block: u64, to_block: u64) -> Result<()> {
        self.prefetch_block_infos(from_block, to_block).await?;
        let raw_logs = self.logs_for_range(from_block, to_block).await?;
        let mut events = Vec::new();
        for raw_log in raw_logs {
            if raw_log.removed.unwrap_or(false) {
                continue;
            }
            if let Some(event) = self.decode_log(raw_log).await? {
                events.push(event);
            }
        }
        events.sort_by_key(|event| (event.block_number, event.transaction_index, event.log_index));

        self.process_ordered_events(from_block, to_block, events)
            .await?;
        Ok(())
    }

    pub(super) async fn decode_log(&mut self, raw: RpcLog) -> Result<Option<DecodedEvent>> {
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
        let topic0 = raw
            .topics
            .first()
            .map(|topic| topic.to_ascii_lowercase())
            .ok_or_else(|| anyhow!("Perpl log missing topic0"))?;
        let words = abi_words(&raw.data)?;
        let Some(payload) = decode_payload(&topic0, &words)? else {
            return Ok(None);
        };
        Ok(Some(DecodedEvent {
            block_number,
            transaction_index,
            log_index,
            timestamp_ns,
            received_timestamp_ns: raw.received_timestamp_ns.unwrap_or(timestamp_ns),
            transaction_hash,
            block_hash,
            payload,
        }))
    }

    pub(super) fn apply_event(&mut self, event: DecodedEvent) -> Result<()> {
        if self.current_transaction != Some(event.transaction_hash) {
            self.current_transaction = Some(event.transaction_hash);
            self.order_context = None;
        }

        self.prune_expired_orders_before(event.block_number, Some(event.timestamp_ns))?;
        let normalized = self.normalize_event(&event)?;

        let Some(normalized) = normalized else {
            self.update_order_context(&event);
            return Ok(());
        };
        let should_write = self.should_write_timestamp(event.timestamp_ns);
        let market = self
            .markets
            .get_mut(&normalized.market_id)
            .ok_or_else(|| anyhow!("missing Perpl market {}", normalized.market_id))?;
        let live_updates = if should_write {
            Some(market.live_order_updates(&event, &normalized.payload))
        } else {
            None
        };
        market.last_position = Some(PersistedPosition::from_event(&event));

        match &normalized.payload {
            NormalizedPayload::OrderPlaced(order) => {
                market.insert_order(order, &event);
            }
            NormalizedPayload::OrderChanged(order) => {
                market.change_order(order, &event);
            }
            NormalizedPayload::OrderCancelled {
                account_id,
                order_id,
                ..
            }
            | NormalizedPayload::AuthorityCancelled {
                account_id,
                order_id,
                ..
            } => {
                market.remove_order(*account_id, *order_id);
            }
            NormalizedPayload::ClearingOrder {
                reason,
                account_id,
                order_id,
                ..
            } if *reason != ClearingReason::RemainingLockBeyondBalance => {
                market.remove_order(*account_id, *order_id);
            }
            NormalizedPayload::MakerOrderFilled(fill) => {
                market.fill_maker_order(fill, &event);
            }
            NormalizedPayload::MakerOrderSettlementFailed {
                account_id,
                order_id,
                ..
            } => {
                market.remove_order(*account_id, *order_id);
            }
            NormalizedPayload::OrderExpired { .. }
            | NormalizedPayload::OrderRequest(_)
            | NormalizedPayload::TakerOrderFilled(_)
            | NormalizedPayload::ClearingOrder { .. }
            | NormalizedPayload::OrderPostFailed { .. }
            | NormalizedPayload::UnableToCancelOrder { .. }
            | NormalizedPayload::OrderBatchCompleted(_)
            | NormalizedPayload::PositionClosed(_) => {}
        }

        if should_write {
            let avro_value = build_order_event_avro(&event, market, &normalized.payload)?;
            market
                .event_writer
                .append(event.timestamp_ns, avro_value)
                .with_context(|| {
                    format!(
                        "failed to append Perpl order event for {}",
                        market.config.symbol
                    )
                })?;
            if let Some(live_updates) = live_updates {
                match live_updates {
                    Ok(updates) if !updates.is_empty() => {
                        market.publish_live_updates(
                            event.timestamp_ns,
                            event.received_timestamp_ns,
                            updates,
                        );
                    }
                    Ok(_) => {}
                    Err(error) => eprintln!(
                        "failed to build Perpl live market-data update for {}: {error:#}",
                        market.config.symbol
                    ),
                }
            }
        }
        self.update_order_context(&event);
        Ok(())
    }

    pub(super) fn update_order_context(&mut self, event: &DecodedEvent) {
        match &event.payload {
            RawPayload::OrderRequest(request) => {
                self.order_context = Some(PendingOrderContext::new(request.clone()));
            }
            RawPayload::OrderBatchCompleted(_) => {
                self.order_context = None;
            }
            RawPayload::PositionClosed(_) => {
                if let Some(context) = self.order_context.as_mut() {
                    context.position_closed_at_log_index = Some(event.log_index);
                }
            }
            RawPayload::ClearingOrder(clearing)
                if matches!(clearing.reason, ClearingReason::RemainingLockBeyondBalance) =>
            {
                if let Some(context) = self.order_context.as_mut() {
                    context.clearing_remaining_order = true;
                }
            }
            _ => {}
        }
    }

    pub(super) fn normalize_event(
        &mut self,
        event: &DecodedEvent,
    ) -> Result<Option<NormalizedEvent>> {
        let context = self.order_context.clone();
        let context_request = context.as_ref().map(|context| context.request.clone());
        let payload = match &event.payload {
            RawPayload::OrderRequest(request) => NormalizedPayload::OrderRequest(request.clone()),
            RawPayload::OrderPlaced(placed) => {
                let Some(request) = context_request.clone() else {
                    eprintln!(
                        "Perpl OrderPlaced at {}:{} missing preceding OrderRequest",
                        event.block_number, event.log_index
                    );
                    return Ok(None);
                };
                let Some(side) = request.order_type.side() else {
                    return Ok(None);
                };
                NormalizedPayload::OrderPlaced(NormalizedOrder {
                    order_id: placed.order_id,
                    account_id: request.account_id,
                    order_type: request.order_type,
                    side,
                    price_raw: request.price_pns.clone(),
                    lot_raw: placed.lot_lns.clone(),
                    expiry_block: request.expiry_block,
                    locked_balance_cns: Some(placed.locked_balance_cns.clone()),
                    amount_cns: Some(placed.amount_cns.clone()),
                    balance_cns: Some(placed.balance_cns.clone()),
                })
            }
            RawPayload::OrderChanged(changed) => {
                let Some(request) = context_request.clone() else {
                    eprintln!(
                        "Perpl OrderChanged for unknown order {} at {}:{}",
                        changed.order_id, event.block_number, event.log_index
                    );
                    return Ok(None);
                };
                let Some((order_type, side)) =
                    self.order_change_book_attrs(&request, changed.order_id)
                else {
                    return Ok(None);
                };
                NormalizedPayload::OrderChanged(NormalizedOrder {
                    order_id: changed.order_id,
                    account_id: request.account_id,
                    order_type,
                    side,
                    price_raw: changed.price_pns.clone(),
                    lot_raw: changed.lot_lns.clone(),
                    expiry_block: changed.expiry_block,
                    locked_balance_cns: Some(changed.locked_balance_cns.clone()),
                    amount_cns: None,
                    balance_cns: Some(changed.balance_cns.clone()),
                })
            }
            RawPayload::OrderCancelled(cancelled) => {
                let Some(request) = context_request.clone() else {
                    eprintln!(
                        "Perpl OrderCancelled at {}:{} missing preceding OrderRequest",
                        event.block_number, event.log_index
                    );
                    return Ok(None);
                };
                NormalizedPayload::OrderCancelled {
                    order_id: request.order_id,
                    account_id: request.account_id,
                    locked_balance_cns: cancelled.locked_balance_cns.clone(),
                    amount_cns: cancelled.amount_cns.clone(),
                    balance_cns: cancelled.balance_cns.clone(),
                }
            }
            RawPayload::AuthorityCancelled(cancelled) => NormalizedPayload::AuthorityCancelled {
                authority: cancelled.authority,
                account_id: cancelled.account_id,
                order_id: cancelled.order_id,
                locked_balance_cns: cancelled.locked_balance_cns.clone(),
            },
            RawPayload::MakerOrderFilled(fill) => {
                let remaining = self
                    .markets
                    .get(&fill.perp_id)
                    .and_then(|market| {
                        market
                            .orders
                            .get(&OrderKey::new(fill.account_id, fill.order_id))
                    })
                    .map(|order| {
                        if context.as_ref().is_some_and(|context| {
                            context.maker_fill_forces_removal(event.log_index, order.order_type)
                        }) {
                            BigUint::zero()
                        } else if order.lot_raw > fill.lot_lns {
                            &order.lot_raw - &fill.lot_lns
                        } else {
                            BigUint::zero()
                        }
                    });
                NormalizedPayload::MakerOrderFilled(NormalizedMakerFill {
                    account_id: fill.account_id,
                    order_id: fill.order_id,
                    price_raw: fill.price_pns.clone(),
                    filled_lot_raw: fill.lot_lns.clone(),
                    fee_cns: fill.fee_cns.clone(),
                    locked_balance_cns: fill.locked_balance_cns.clone(),
                    amount_cns: fill.amount_cns.clone(),
                    balance_cns: fill.balance_cns.clone(),
                    remaining_lot_raw: remaining,
                })
            }
            RawPayload::TakerOrderFilled(fill) => NormalizedPayload::TakerOrderFilled(fill.clone()),
            RawPayload::ClearingOrder(clearing) => NormalizedPayload::ClearingOrder {
                reason: clearing.reason,
                account_id: clearing.account_id,
                order_id: clearing.order_id,
                price_raw: clearing.price_pns.clone(),
                remaining_lot_raw: clearing.remaining_lot_lns.clone(),
                locked_balance_cns: clearing.locked_balance_cns.clone(),
                excessive_locked_balance_cns: clearing.excessive_locked_balance_cns.clone(),
                recycler_account_id: clearing.recycler_account_id,
                recycler_amount_cns: clearing.recycler_amount_cns.clone(),
                recycler_balance_cns: clearing.recycler_balance_cns.clone(),
            },
            RawPayload::OrderPostFailed(failed) => {
                let Some(request) = context_request.clone() else {
                    return Ok(None);
                };
                NormalizedPayload::OrderPostFailed {
                    reason: failed.reason,
                    account_id: request.account_id,
                    order_id: request.order_id,
                }
            }
            RawPayload::UnableToCancelOrder(unable) => {
                let account_id = context_request
                    .as_ref()
                    .map(|request| request.account_id)
                    .unwrap_or(0);
                NormalizedPayload::UnableToCancelOrder {
                    account_id,
                    order_id: unable.order_id,
                }
            }
            RawPayload::MakerOrderSettlementFailed(failed) => {
                NormalizedPayload::MakerOrderSettlementFailed {
                    account_id: failed.account_id,
                    order_id: failed.order_id,
                    order_type: failed.order_type,
                    price_raw: failed.price_pns.clone(),
                    lot_raw: failed.lot_lns.clone(),
                    reason: failed.reason,
                }
            }
            RawPayload::OrderBatchCompleted(completed) => {
                NormalizedPayload::OrderBatchCompleted(completed.clone())
            }
            RawPayload::PositionClosed(position) => {
                NormalizedPayload::PositionClosed(position.clone())
            }
        };

        let market_id = match &event.payload {
            RawPayload::OrderRequest(request) => request.perp_id,
            RawPayload::AuthorityCancelled(cancelled) => cancelled.perp_id,
            RawPayload::MakerOrderFilled(fill) => fill.perp_id,
            RawPayload::ClearingOrder(clearing) => clearing.perp_id,
            RawPayload::UnableToCancelOrder(unable) => unable.perp_id,
            RawPayload::MakerOrderSettlementFailed(failed) => failed.perp_id,
            RawPayload::OrderPlaced(_)
            | RawPayload::OrderChanged(_)
            | RawPayload::OrderCancelled(_)
            | RawPayload::OrderPostFailed(_)
            | RawPayload::TakerOrderFilled(_)
            | RawPayload::OrderBatchCompleted(_)
            | RawPayload::PositionClosed(_) => normalized_payload_market(&payload)
                .or_else(|| context_request.clone().map(|request| request.perp_id))
                .unwrap_or(0),
        };
        if !self.markets.contains_key(&market_id) {
            self.record_unconfigured_market(market_id, event);
            return Ok(None);
        }
        Ok(Some(NormalizedEvent { market_id, payload }))
    }

    pub(super) fn record_unconfigured_market(&mut self, market_id: u64, event: &DecodedEvent) {
        let result = self.unconfigured_market_diagnostics.record(
            market_id,
            event.block_number,
            event.log_index,
        );
        if let Some(summary) = result.summary {
            Self::report_unconfigured_market_summary(&summary);
        }
        if result.first_seen_key {
            eprintln!(
                "Perpl skipping unconfigured market {market_id} first seen at {}:{}; subsequent events summarized",
                event.block_number, event.log_index
            );
        }
    }

    pub(super) fn flush_diagnostics_due(&mut self) {
        if let Some(summary) = self.unconfigured_market_diagnostics.flush_due() {
            Self::report_unconfigured_market_summary(&summary);
        }
    }

    pub(super) fn flush_diagnostics(&mut self) {
        if let Some(summary) = self.unconfigured_market_diagnostics.flush() {
            Self::report_unconfigured_market_summary(&summary);
        }
    }

    fn report_unconfigured_market_summary(summary: &DiagnosticSummary<u64>) {
        Self::log_unconfigured_market_summary(summary);
        spool_diagnostic_summary("PERPL", "unconfigured_market", summary);
    }

    pub(super) fn log_unconfigured_market_summary(summary: &DiagnosticSummary<u64>) {
        let markets = summary
            .keys
            .iter()
            .map(|key| format!("market {}={}", key.key, key.count))
            .collect::<Vec<_>>()
            .join(", ");
        eprintln!(
            "Perpl skipped {} events for unconfigured markets over {}s: {}; blocks {}:{}..{}:{}",
            summary.total_count,
            summary.elapsed.as_secs(),
            markets,
            summary.first_block,
            summary.first_log_index,
            summary.last_block,
            summary.last_log_index
        );
    }

    pub(super) fn order_change_book_attrs(
        &self,
        request: &OrderRequest,
        order_id: u64,
    ) -> Option<(OrderType, BookSide)> {
        order_change_book_attrs(&self.markets, request, order_id)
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
                    market
                        .snapshot_writer
                        .append(snapshot_time, snapshot_value)
                        .with_context(|| {
                            format!(
                                "failed to append Perpl orderbook snapshot for {}",
                                market.config.symbol
                            )
                        })?;
                    market.publish_live_snapshot(snapshot_time);
                }
            }
        }
        Ok(())
    }

    pub(super) async fn flush_and_checkpoint(&mut self) -> Result<()> {
        self.prune_expired_orders_before(self.next_block, None)?;
        self.checkpoint.next_block = Some(self.next_block);
        self.checkpoint.markets = self
            .markets
            .values_mut()
            .map(|market| {
                market.event_writer.flush()?;
                market.snapshot_writer.flush()?;
                Ok(PersistedMarketState {
                    market_id: market.config.id,
                    symbol: market.config.symbol.clone(),
                    last_snapshot_minute_ns: market.last_snapshot_minute_ns,
                    next_queue_sequence: Some(market.next_queue_sequence),
                    last_position: market.last_position.clone(),
                    orders: market
                        .orders
                        .values()
                        .cloned()
                        .map(PersistedOrder::from_active_order)
                        .collect(),
                    expired_orders: {
                        // Sorted so an unchanged map produces an unchanged file.
                        let mut expired: Vec<_> = market
                            .expired_orders
                            .iter()
                            .map(|(key, attrs)| PersistedExpiredOrder::new(*key, *attrs))
                            .collect();
                        expired.sort_by_key(PersistedExpiredOrder::key);
                        expired
                    },
                    event_file: market.event_writer.current_file_state()?,
                    snapshot_file: market.snapshot_writer.current_file_state()?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        self.checkpoint.save(&self.config.checkpoint_path)?;
        self.flush_diagnostics_due();
        Ok(())
    }

    pub(super) async fn finalize_and_checkpoint(&mut self) -> Result<()> {
        for market in self.markets.values_mut() {
            market.event_writer.close()?;
            market.snapshot_writer.close()?;
        }
        self.flush_and_checkpoint().await?;
        self.flush_diagnostics();
        Ok(())
    }

    pub(super) fn close_expired_writers(&mut self, now_ns: i64) -> Result<()> {
        for market in self.markets.values_mut() {
            market.event_writer.close_expired(now_ns)?;
            market.snapshot_writer.close_expired(now_ns)?;
        }
        Ok(())
    }

    pub(super) fn prune_expired_orders_before(
        &mut self,
        block_number: u64,
        live_timestamp_ns: Option<i64>,
    ) -> Result<()> {
        let should_publish = live_timestamp_ns.is_some_and(|timestamp_ns| {
            should_write_timestamp(
                timestamp_ns,
                self.config.write_start_ns,
                self.config.write_end_ns,
            )
        });
        // Same end-of-block position the expiry records carry, so a removal
        // published here is indistinguishable from one published by expiry.rs.
        let live_event = live_timestamp_ns
            .filter(|_| should_publish)
            .map(|timestamp_ns| {
                synthetic_expiry_event(block_number.saturating_sub(1), timestamp_ns)
            });
        for market in self.markets.values_mut() {
            let live_updates =
                market.prune_expired_orders_before(block_number, live_event.as_ref())?;
            if should_publish && !live_updates.is_empty() {
                let timestamp_ns = live_timestamp_ns.expect("should_publish requires a timestamp");
                let received_timestamp_ns =
                    Utc::now().timestamp_nanos_opt().unwrap_or(timestamp_ns);
                market.publish_live_updates(timestamp_ns, received_timestamp_ns, live_updates);
            }
        }
        Ok(())
    }

    /// Load every block timestamp in the range up front. `process_ordered_events`
    /// needs a timestamp for each block an order expires in, and those blocks
    /// usually carry no market log, so without this each one is its own round
    /// trip. Only ClickHouse can answer in bulk; the RPC path stays lazy.
    pub(super) async fn prefetch_block_infos(
        &mut self,
        from_block: u64,
        to_block: u64,
    ) -> Result<()> {
        let Some(clickhouse) = &self.clickhouse else {
            return Ok(());
        };
        let infos = clickhouse.block_infos(from_block, to_block).await?;
        // Bounded by one span: the cache is only consulted for the range in
        // flight, so retaining earlier spans would grow without limit.
        self.block_cache.clear();
        self.block_cache.extend(infos);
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

    pub(super) async fn seed_snapshot_cursors(&mut self, confirmed_head: u64) -> Result<()> {
        if self
            .markets
            .values()
            .all(|market| market.last_snapshot_minute_ns.is_some())
        {
            return Ok(());
        }
        let seed_ts = if self.next_block <= confirmed_head {
            self.block_info(self.next_block).await?.timestamp_ns
        } else {
            Utc::now()
                .timestamp_nanos_opt()
                .context("system clock returned no nanos")?
        };
        for market in self.markets.values_mut() {
            if market.last_snapshot_minute_ns.is_some() {
                continue;
            }
            market.last_snapshot_minute_ns = Some(floor_to_minute(seed_ts) - MINUTE_NS);
        }
        Ok(())
    }

    pub(super) async fn logs_for_range(
        &self,
        from_block: u64,
        to_block: u64,
    ) -> Result<Vec<RpcLog>> {
        if let Some(clickhouse) = &self.clickhouse {
            return clickhouse
                .logs_by_address(
                    &address_hex(&self.config.instance_address),
                    ORDER_EVENT_TOPIC0S,
                    from_block,
                    to_block,
                )
                .await
                .with_context(|| {
                    format!(
                        "failed to fetch Perpl ClickHouse logs in blocks {from_block}..{to_block}"
                    )
                });
        }
        self.rpc
            .logs(self.config.instance_address, from_block, to_block)
            .await
            .with_context(|| {
                format!("failed to fetch Perpl RPC logs in blocks {from_block}..{to_block}")
            })
    }

    pub(super) fn uses_clickhouse_history(&self) -> bool {
        self.clickhouse.is_some() && self.config.end_block.is_some()
    }

    pub(super) fn should_write_timestamp(&self, timestamp_ns: i64) -> bool {
        should_write_timestamp(
            timestamp_ns,
            self.config.write_start_ns,
            self.config.write_end_ns,
        )
    }
}
