//! Kuru live trading on the shared loop in `live.rs`.

use super::live::{LiveRunner, LiveRuntime, LiveVenue};
use super::*;
use algo_mm_execution::{LiveOrder, OrderManager};
use algo_mm_runtime::venue_position::venue_starting_positions;
use algo_mm_runtime::{
    Kuru2PassiveFill, build_guarded_kuru_runner_starting_at, kuru2_unmatched_own_fills,
};
use algo_mm_venues::kuru::CancelRemoval;

type KuruLiveClient = GuardedKuruExecutionClient<KuruAsyncExecutionClient>;
pub(super) type KuruLiveVenue = KuruLiveSafetyVenue<KuruLiveClient>;

/// Kuru sends are confirmed within a block or two, so a short grace is enough.
const KURU_SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// How long a fill of ours that market data reports before the receipt naming
/// its order is held. A receipt follows its block within about a second.
const KURU2_HELD_FILL_NS: u64 = 30_000_000_000;

/// Build the Kuru runtime: market parameters from chain, the async RPC client
/// behind the configured limits, and the local-book safety venue around it.
pub(super) fn kuru_live_runtime(
    config: &RuntimeConfig,
    sink: RuntimePostTradeSink,
    prod_strategy_id: u64,
) -> Result<LiveRuntime<KuruLiveVenue>, CliError> {
    kuru_protocol_live_runtime(config, sink, prod_strategy_id, |tx_client, market| {
        Ok(tx_client.fetch_orderbook_params(&market.market_address)?)
    })
}

/// Build the KURU2 runtime: Kuru's runtime, sending KURU2 calls through Kuru
/// Relay unless the venue's `order_entry` is `direct`. Startup reads the market's scales,
/// resolves and checks the trading account, logs in to Relay, and, once every
/// check has passed, cancels the orders the account already rests in the
/// market.
pub(super) fn kuru2_live_runtime(
    config: &RuntimeConfig,
    sink: RuntimePostTradeSink,
    prod_strategy_id: u64,
) -> Result<LiveRuntime<KuruLiveVenue>, CliError> {
    let account_id = kuru2_account_id(&config.venue)?;
    let tick_size = config.venue.tick_size();
    let order_entry = Kuru2OrderEntry::from_config(
        config
            .venue
            .as_kuru2()
            .and_then(|venue| venue.params.get("order_entry"))
            .and_then(|value| value.as_str()),
    )?;
    // A Relay trading key owns no account, so the config names the owner's.
    if order_entry == Kuru2OrderEntry::Relay && account_id.is_none() {
        return Err(CliError::Live(
            "venue.account_id is required for KURU2 through Kuru Relay: set it to the owner's \
             account, which kuru2_onboard prints"
                .into(),
        ));
    }
    kuru_protocol_live_runtime(config, sink, prod_strategy_id, |tx_client, market| {
        let params = fetch_kuru2_params(
            tx_client,
            &market.market_address,
            account_id,
            Kuru2Gas::from_env()?,
        )?;
        check_kuru2_tick_size(&params, tick_size)?;
        // Other keys may trade the same account, so claim it as well as the
        // signer: two strategies on one account would net into one balance.
        if let KuruProtocol::V2(context) = &params.protocol {
            algo_mm_runtime::wallet_lock::claim_account(&format!(
                "kuru2-{}-account-{}",
                tx_client.chain_id(),
                context.account_id
            ))?;
        }
        // Each extra trading key is a wallet like the signer: lock it too.
        for wallet in connect_kuru2_order_entry(tx_client, &params, order_entry)? {
            algo_mm_runtime::wallet_lock::claim(&wallet)?;
        }
        cancel_kuru2_resting_at_startup(tx_client, &params)?;
        Ok(params)
    })
}

/// The strategy's tick must be a whole number of chain ticks, or quotes it
/// rounds to would be refused by the contract.
fn check_kuru2_tick_size(
    params: &KuruOrderBookParams,
    tick_size: Option<f64>,
) -> Result<(), CliError> {
    let KuruProtocol::V2(context) = &params.protocol else {
        return Ok(());
    };
    let tick_size =
        tick_size.ok_or_else(|| CliError::Live("venue.tick_size is required".into()))?;
    let raw = tick_size * params.price_precision as f64;
    let ticks = raw / context.tick_size as f64;
    if (ticks - ticks.round()).abs() > 1e-9 || ticks.round() < 1.0 {
        return Err(CliError::Live(format!(
            "venue.tick_size {tick_size} is not a multiple of the KURU2 tick {}",
            context.tick_size as f64 / params.price_precision as f64
        )));
    }
    Ok(())
}

fn kuru_protocol_live_runtime(
    config: &RuntimeConfig,
    sink: RuntimePostTradeSink,
    prod_strategy_id: u64,
    params: impl FnOnce(
        &mut KuruRpcTransactionClient,
        &KuruMarket,
    ) -> Result<KuruOrderBookParams, CliError>,
) -> Result<LiveRuntime<KuruLiveVenue>, CliError> {
    let signal_registry = SignalRegistry::with_builtins();
    let market = build_kuru_market(&config.venue)?;
    let mut tx_client = KuruRpcTransactionClient::from_env()?;
    // Both protocols trade from the signer's wallet, so both claim it before
    // reading anything from chain.
    algo_mm_runtime::wallet_lock::claim(&tx_client.address_hex())?;
    let params = params(&mut tx_client, &market)?;
    // Read once the startup cancels have left nothing resting, so no fill
    // moves the account before the first quote.
    let starting_positions = venue_starting_positions(config).map_err(CliError::Live)?;
    let onchain_client = KuruAsyncExecutionClient::new(tx_client, params);
    let runner = build_guarded_kuru_runner_starting_at(
        config,
        onchain_client,
        sink,
        &signal_registry,
        prod_strategy_id,
        starting_positions,
    )?;
    let runner = StrategyRunner::new(
        runner.engine,
        KuruLiveSafetyVenue::new(runner.venue),
        runner.post_trade_sink,
    );
    LiveRuntime::new(runner, config, KURU_SHUTDOWN_GRACE)
}

impl LiveVenue for KuruLiveVenue {
    fn venue_label(&self) -> String {
        "kuru".to_owned()
    }

    fn gas_spent_mon(&self) -> f64 {
        self.inner.client().inner().gas_spent().mon()
    }

    /// Forget orders market data explicitly removes, so cancels of them are
    /// expired locally; and turn trades against our orders into passive fills,
    /// which Kuru receipts do not report. A KURU2 fill of ours that no order
    /// matches yet is held until its order's acceptance arrives.
    fn on_market_data_packet(
        runner: &mut LiveRunner<Self>,
        packet: &MarketDataPacket,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, CliError> {
        runner.venue.apply_market_data_packet(packet);
        if let Some(account_id) = runner.venue.inner.client().kuru2_account_id() {
            let orders: Vec<&LiveOrder> = runner.engine.order_manager.orders().values().collect();
            let unmatched = kuru2_unmatched_own_fills(packet, &orders, account_id);
            runner.venue.hold_fills(unmatched, packet.timestamp());
        }
        let cycles = process_kuru_market_data_order_fills(runner, packet)
            .map_err(|error| CliError::Live(format!("{error:?}")))?;
        runner
            .venue
            .check_cancel_removals(&runner.engine.order_manager, packet.timestamp());
        Ok(cycles)
    }

    /// Through Relay, sweep the KURU2 account's slots (see
    /// `KuruAsyncExecutionClient::sweep_after_shutdown`).
    fn sweep_after_shutdown(&mut self) -> Result<Option<String>, CliError> {
        let swept = self
            .inner
            .client_mut()
            .inner_mut()
            .sweep_after_shutdown()
            .map_err(|error| CliError::Live(format!("KURU2 shutdown sweep failed: {error}")))?;
        Ok(swept.map(|cancels| format!("kuru2_shutdown_sweep_cancels={cancels}")))
    }
}

pub(super) struct KuruLiveSafetyVenue<C> {
    pub(super) inner: KuruExecutionVenue<C>,
    pub(super) live_venue_order_ids: BTreeSet<VenueOrderId>,
    client_venue_order_ids: BTreeMap<InternalOrderId, VenueOrderId>,
    /// Orders whose fill is on its way to the strategy but has not reached
    /// it: the current market data packet's trades, and held fills released
    /// behind the acceptance that named their order. The strategy can still
    /// cancel one before its own fill arrives.
    filled_by_packet: BTreeSet<VenueOrderId>,
    pending_events: VecDeque<TimedOrderEvent>,
    pending_action_lifecycle_timestamps: VecDeque<TimedActionLifecycle>,
    /// KURU2 fills of ours market data reported before the receipt that gives
    /// their order its id: an order placed and filled in one block.
    held_fills: Vec<Kuru2PassiveFill>,
    /// What acknowledged KURU2 cancels took off the book, not yet compared
    /// with their orders.
    pub(super) cancel_removals: Vec<CancelRemoval>,
    /// Canceled orders part of which filled just before the cancel, without
    /// that fill having reached the strategy yet.
    pub(super) cancel_shortfalls: Vec<CancelShortfall>,
}

/// A cancel that removed less than its order had left unfilled.
pub(super) struct CancelShortfall {
    internal_order_id: InternalOrderId,
    removed_quantity: f64,
    /// When it was first seen, by market data time.
    since_ns: u64,
}

/// What a canceled order filled before the cancel, beyond the fills the
/// strategy has: its unfilled quantity less what the cancel removed.
fn unaccounted_fill(order: &LiveOrder, removed_quantity: f64) -> f64 {
    let gap = order.quantity - order.filled_quantity - removed_quantity;
    // Sizes are decimal amounts summed in floating point.
    if gap > order.quantity * 1e-9 {
        gap
    } else {
        0.0
    }
}

impl<C> KuruLiveSafetyVenue<C> {
    pub(super) fn new(inner: KuruExecutionVenue<C>) -> Self {
        Self {
            inner,
            live_venue_order_ids: BTreeSet::new(),
            client_venue_order_ids: BTreeMap::new(),
            filled_by_packet: BTreeSet::new(),
            pending_events: VecDeque::new(),
            pending_action_lifecycle_timestamps: VecDeque::new(),
            held_fills: Vec::new(),
            cancel_removals: Vec::new(),
            cancel_shortfalls: Vec::new(),
        }
    }

    /// Compare each acknowledged cancel's removed size with what its order
    /// had left unfilled. Less means part of the order filled just before
    /// the cancel; market data carries that fill a little after the cancel's
    /// receipt, and once it lands the order is accounted for. One still short
    /// [`KURU2_HELD_FILL_NS`] later never reached the strategy: its position
    /// is wrong by that much until a restart reads the account.
    /// Returns the orders whose fill went missing.
    pub(super) fn check_cancel_removals(
        &mut self,
        orders: &OrderManager,
        now_ns: u64,
    ) -> Vec<InternalOrderId> {
        let mut missing_fills = Vec::new();
        for removal in self.cancel_removals.drain(..) {
            let short = orders
                .live_order(&removal.internal_order_id)
                .is_some_and(|order| unaccounted_fill(order, removal.removed_quantity) > 0.0);
            if short {
                self.cancel_shortfalls.push(CancelShortfall {
                    internal_order_id: removal.internal_order_id,
                    removed_quantity: removal.removed_quantity,
                    since_ns: now_ns,
                });
            }
        }
        self.cancel_shortfalls.retain(|shortfall| {
            let Some(order) = orders.live_order(&shortfall.internal_order_id) else {
                return false;
            };
            let missing = unaccounted_fill(order, shortfall.removed_quantity);
            if missing <= 0.0 {
                return false;
            }
            if now_ns.saturating_sub(shortfall.since_ns) <= KURU2_HELD_FILL_NS {
                return true;
            }
            eprintln!(
                "KURU2 missing fill: the cancel of {} removed {} of the {} it had \
                 left unfilled, so {missing} filled before the cancel, but that fill \
                 never reached the strategy within {}s; its position is off by it",
                shortfall.internal_order_id,
                shortfall.removed_quantity,
                order.quantity - order.filled_quantity,
                KURU2_HELD_FILL_NS / 1_000_000_000
            );
            missing_fills.push(shortfall.internal_order_id.clone());
            false
        });
        missing_fills
    }

    /// Hold `fills` until an acceptance names their order, and drop held
    /// fills older than [`KURU2_HELD_FILL_NS`] at `now_ns`.
    pub(super) fn hold_fills(&mut self, fills: Vec<Kuru2PassiveFill>, now_ns: u64) {
        self.held_fills.retain(|fill| {
            let keep = now_ns.saturating_sub(fill.timestamp) <= KURU2_HELD_FILL_NS;
            if !keep {
                eprintln!(
                    "KURU2 dropping fill {} of our order {}: no acceptance named it within {}s",
                    fill.fill_id,
                    fill.venue_order_id,
                    KURU2_HELD_FILL_NS / 1_000_000_000
                );
            }
            keep
        });
        self.held_fills.extend(fills);
    }

    /// Follow each acceptance in `events` with the fills held for its order.
    /// Returns the orders those fills emptied: market data reported their
    /// removal before the receipt rested them, so they are gone again.
    fn release_held_fills(&mut self, events: Vec<TimedOrderEvent>) -> Vec<VenueOrderId> {
        let mut gone = Vec::new();
        for timed_event in events {
            let accepted = match &timed_event.event {
                OrderEvent::Accepted {
                    internal_order_id,
                    venue_order_id,
                    ..
                } if !self.held_fills.is_empty() => {
                    Some((internal_order_id.clone(), venue_order_id.clone()))
                }
                _ => None,
            };
            self.pending_events.push_back(timed_event);
            let Some((internal_order_id, venue_order_id)) = accepted else {
                continue;
            };
            let (released, held): (Vec<_>, Vec<_>) = std::mem::take(&mut self.held_fills)
                .into_iter()
                .partition(|fill| fill.venue_order_id == venue_order_id);
            self.held_fills = held;
            for fill in released {
                eprintln!(
                    "KURU2 applying fill {} of {internal_order_id}, reported before its acceptance",
                    fill.fill_id
                );
                if fill.left_book {
                    gone.push(venue_order_id.clone());
                }
                self.pending_events.push_back(TimedOrderEvent::untimed(
                    fill.filled(internal_order_id.clone()),
                ));
            }
        }
        gone
    }

    pub(super) fn apply_market_data_packet(&mut self, packet: &MarketDataPacket)
    where
        C: KuruExecutionClient,
    {
        let mut gone = Vec::new();
        self.filled_by_packet.clear();
        for update in packet.updates() {
            if update.instrument() != &self.inner.market().instrument {
                continue;
            }
            if let Some(order_update) = update.as_order_book_update() {
                let venue_order_id = VenueOrderId::from(order_update.order_id.as_str());
                if order_update.order_qty_after > f64::EPSILON {
                    self.live_venue_order_ids.insert(venue_order_id);
                } else {
                    self.live_venue_order_ids.remove(&venue_order_id);
                    if matches!(
                        update.payload,
                        algo_mm_engine::MarketDataUpdatePayload::TradeOrder(_)
                    ) {
                        self.filled_by_packet.insert(venue_order_id.clone());
                    }
                    gone.push(venue_order_id);
                }
            }
        }
        // Only an explicit removal frees a slot or forgets an order. Snapshots
        // are ignored: market data lags our receipts, so one can predate an
        // order a receipt has already confirmed.
        if !gone.is_empty() {
            self.inner.client_mut().on_venue_orders_gone(&gone);
        }
    }

    fn record_order_event(&mut self, event: &OrderEvent) {
        match event {
            OrderEvent::Accepted {
                internal_order_id,
                venue_order_id,
                ..
            } => {
                self.live_venue_order_ids.insert(venue_order_id.clone());
                self.client_venue_order_ids
                    .insert(internal_order_id.clone(), venue_order_id.clone());
            }
            OrderEvent::CancelAccepted {
                internal_order_id, ..
            }
            | OrderEvent::Expired {
                internal_order_id, ..
            } => self.forget_client_order(internal_order_id),
            _ => {}
        }
    }

    fn forget_client_order(&mut self, internal_order_id: &InternalOrderId) {
        if let Some(venue_order_id) = self.client_venue_order_ids.remove(internal_order_id) {
            self.live_venue_order_ids.remove(&venue_order_id);
        }
    }

    /// Answer, rather than send, a cancel for an order absent from the local
    /// order book; on chain it would revert. An order a trade in this packet
    /// took off the book gets "already filled": its fill is still on its way
    /// to the strategy, and a cancel reject is valid before or after it,
    /// where an expiry after the fill is not. Any other absent order was
    /// removed some other way and will not fill, so it expires.
    fn suppress_absent_cancel(&mut self, request: &CancelOrderRequest) -> bool {
        let Some(venue_order_id) = request.venue_order_id.as_ref() else {
            return false;
        };
        if self.live_venue_order_ids.contains(venue_order_id) {
            return false;
        }
        eprintln!(
            "kuru suppressing cancel for {} venue_order_id={} because it is absent from the local order book",
            request.internal_order_id, venue_order_id
        );
        self.forget_client_order(&request.internal_order_id);
        let internal_order_id = request.internal_order_id.clone();
        let event = if self.filled_by_packet.contains(venue_order_id) {
            // The reason a receipt gives a cancel of an emptied slot, so the
            // answer here is the one the order would have got from chain.
            OrderEvent::CancelRejected {
                timestamp: request.timestamp,
                internal_order_id: internal_order_id.clone(),
                reason: ORDER_ALREADY_FILLED_REASON.to_owned(),
                transaction_hash: None,
            }
        } else {
            OrderEvent::Expired {
                timestamp: request.timestamp,
                internal_order_id: internal_order_id.clone(),
                transaction_hash: None,
            }
        };
        self.pending_events
            .push_back(TimedOrderEvent::untimed(event));
        self.pending_action_lifecycle_timestamps
            .push_back(TimedActionLifecycle::new(
                internal_order_id,
                ActionLifecycleTimestamps::default(),
            ));
        true
    }

    fn poll_events(&mut self) -> Vec<TimedOrderEvent> {
        let events = self.pending_events.drain(..).collect::<Vec<_>>();
        for timed_event in events.iter() {
            self.record_order_event(&timed_event.event);
        }
        events
    }
}

impl<C: KuruExecutionClient> ExecutionVenue for KuruLiveSafetyVenue<C> {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        self.inner.submit(request)
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        if self.suppress_absent_cancel(&request) {
            return Ok(());
        }
        self.inner.cancel(request)
    }

    /// A replace's cancel can be for an order already gone, so replaces are
    /// split here, before absent cancels are expired locally.
    fn send_batch(&mut self, requests: &[OrderRequest]) -> Result<(), BatchSendError> {
        let mut completed = Vec::new();
        let requests: Vec<OrderRequest> = split_replaces(requests)
            .iter()
            .filter(|request| {
                if let OrderRequest::Cancel(cancel) = request
                    && self.suppress_absent_cancel(cancel)
                {
                    completed.push(cancel.internal_order_id.clone());
                    return false;
                }
                true
            })
            .cloned()
            .collect();
        self.inner.send_batch(&requests).map_err(|mut error| {
            error.sent_internal_order_ids.extend(completed);
            error
        })
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        self.poll_with_timing()
            .into_iter()
            .map(|timed_event| timed_event.event)
            .collect()
    }

    fn poll_with_timing(&mut self) -> Vec<TimedOrderEvent> {
        let events = self.inner.poll_with_timing();
        self.cancel_removals
            .extend(self.inner.take_cancel_removals());
        let gone = self.release_held_fills(events);
        let events = self.poll_events();
        // After the acceptances are recorded, which mark these orders live.
        if !gone.is_empty() {
            for venue_order_id in &gone {
                self.live_venue_order_ids.remove(venue_order_id);
                // The released fill has not reached the strategy yet, so a
                // cancel it sends for this order is refused as already
                // filled rather than expired.
                self.filled_by_packet.insert(venue_order_id.clone());
            }
            self.inner.client_mut().on_venue_orders_gone(&gone);
        }
        events
    }

    fn defers_action_records_until_timing(&self) -> bool {
        self.inner.defers_action_records_until_timing()
    }

    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        let mut actions = self
            .pending_action_lifecycle_timestamps
            .drain(..)
            .collect::<Vec<_>>();
        actions.extend(self.inner.poll_action_lifecycle_timestamps());
        actions
    }

    fn check_health(&mut self) -> Result<(), ExecutionError> {
        self.inner.check_health()
    }
}
