//! Kuru live trading on the shared loop in `live.rs`.

use super::live::{LiveRunner, LiveRuntime, LiveVenue};
use super::*;

type KuruLiveClient = GuardedKuruExecutionClient<KuruAsyncExecutionClient>;
pub(super) type KuruLiveVenue = KuruLiveSafetyVenue<KuruLiveClient>;

/// Kuru sends are confirmed within a block or two, so a short grace is enough.
const KURU_SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// Build the Kuru runtime: market parameters from chain, the async RPC client
/// behind the configured limits, and the local-book safety venue around it.
pub(super) fn kuru_live_runtime(
    config: &RuntimeConfig,
    sink: RuntimePostTradeSink,
    prod_strategy_id: u64,
) -> Result<LiveRuntime<KuruLiveVenue>, CliError> {
    let signal_registry = SignalRegistry::with_builtins();
    let market = build_kuru_market(&config.venue)?;
    let tx_client = KuruRpcTransactionClient::from_env()?;
    algo_mm_runtime::wallet_lock::claim(&tx_client.address_hex())?;
    let params = tx_client.fetch_orderbook_params(&market.market_address)?;
    let onchain_client = KuruAsyncExecutionClient::new(tx_client, params);
    let runner = build_guarded_kuru_runner_with_prod_strategy_id(
        config,
        onchain_client,
        sink,
        &signal_registry,
        prod_strategy_id,
    )?;
    let runner = StrategyRunner::new(
        runner.engine,
        KuruLiveSafetyVenue::new(runner.venue),
        runner.post_trade_sink,
    );
    LiveRuntime::new(runner, config, KURU_SHUTDOWN_GRACE)
}

impl LiveVenue for KuruLiveVenue {
    const VENUE: &'static str = "kuru";

    /// Track which orders the book shows, so cancels of vanished orders are
    /// expired locally; and turn trades against our orders into passive fills,
    /// which Kuru receipts do not report.
    fn on_market_data_packet(
        runner: &mut LiveRunner<Self>,
        packet: &MarketDataPacket,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, CliError> {
        runner.venue.apply_market_data_packet(packet);
        process_kuru_market_data_order_fills(runner, packet)
            .map_err(|error| CliError::Live(format!("{error:?}")))
    }
}

pub(super) struct KuruLiveSafetyVenue<C> {
    pub(super) inner: KuruExecutionVenue<C>,
    pub(super) live_venue_order_ids: BTreeSet<VenueOrderId>,
    client_venue_order_ids: BTreeMap<ClientOrderId, VenueOrderId>,
    pending_events: VecDeque<TimedOrderEvent>,
    pending_action_lifecycle_timestamps: VecDeque<TimedActionLifecycle>,
}

impl<C> KuruLiveSafetyVenue<C> {
    pub(super) fn new(inner: KuruExecutionVenue<C>) -> Self {
        Self {
            inner,
            live_venue_order_ids: BTreeSet::new(),
            client_venue_order_ids: BTreeMap::new(),
            pending_events: VecDeque::new(),
            pending_action_lifecycle_timestamps: VecDeque::new(),
        }
    }

    pub(super) fn apply_market_data_packet(&mut self, packet: &MarketDataPacket) {
        for update in packet.updates() {
            if update.instrument() != &self.inner.market().instrument {
                continue;
            }
            if let Some(snapshot) = update.as_book_snapshot() {
                self.apply_book_snapshot(snapshot);
            }
            if let Some(order_update) = update.as_order_book_update() {
                let venue_order_id = VenueOrderId::from(order_update.order_id.as_str());
                if order_update.order_qty_after > f64::EPSILON {
                    self.live_venue_order_ids.insert(venue_order_id);
                } else {
                    self.live_venue_order_ids.remove(&venue_order_id);
                }
            }
        }
    }

    fn apply_book_snapshot(&mut self, snapshot: &BookSnapshot) {
        let mut venue_order_ids = BTreeSet::new();
        collect_named_venue_order_ids(&snapshot.bids, &mut venue_order_ids);
        collect_named_venue_order_ids(&snapshot.asks, &mut venue_order_ids);
        if !venue_order_ids.is_empty() {
            self.live_venue_order_ids = venue_order_ids;
        }
    }

    fn record_order_event(&mut self, event: &OrderEvent) {
        match event {
            OrderEvent::Accepted {
                client_order_id,
                venue_order_id,
                ..
            } => {
                self.live_venue_order_ids.insert(venue_order_id.clone());
                self.client_venue_order_ids
                    .insert(client_order_id.clone(), venue_order_id.clone());
            }
            OrderEvent::CancelAccepted {
                client_order_id, ..
            }
            | OrderEvent::Expired {
                client_order_id, ..
            } => self.forget_client_order(client_order_id),
            _ => {}
        }
    }

    fn forget_client_order(&mut self, client_order_id: &ClientOrderId) {
        if let Some(venue_order_id) = self.client_venue_order_ids.remove(client_order_id) {
            self.live_venue_order_ids.remove(&venue_order_id);
        }
    }

    /// Expire, rather than send, a cancel for an order absent from the local
    /// order book; on chain it would revert.
    fn suppress_absent_cancel(&mut self, request: &CancelOrderRequest) -> bool {
        let Some(venue_order_id) = request.venue_order_id.as_ref() else {
            return false;
        };
        if self.live_venue_order_ids.contains(venue_order_id) {
            return false;
        }
        eprintln!(
            "kuru suppressing cancel for {} venue_order_id={} because it is absent from the local order book",
            request.client_order_id, venue_order_id
        );
        self.forget_client_order(&request.client_order_id);
        let client_order_id = request.client_order_id.clone();
        self.pending_events
            .push_back(TimedOrderEvent::untimed(OrderEvent::Expired {
                timestamp: request.timestamp,
                client_order_id: client_order_id.clone(),
                transaction_hash: None,
            }));
        self.pending_action_lifecycle_timestamps
            .push_back(TimedActionLifecycle::new(
                client_order_id,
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

    fn modify(&mut self, request: ModifyOrderRequest) -> Result<(), ExecutionError> {
        self.inner.modify(request)
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        if self.suppress_absent_cancel(&request) {
            return Ok(());
        }
        self.inner.cancel(request)
    }

    fn send_batch(&mut self, requests: &[OrderRequest]) -> Result<(), BatchSendError> {
        let mut completed = Vec::new();
        let requests: Vec<OrderRequest> = requests
            .iter()
            .filter(|request| {
                if let OrderRequest::Cancel(cancel) = request
                    && self.suppress_absent_cancel(cancel)
                {
                    completed.push(cancel.client_order_id.clone());
                    return false;
                }
                true
            })
            .cloned()
            .collect();
        self.inner.send_batch(&requests).map_err(|mut error| {
            error.sent_client_order_ids.extend(completed);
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
        self.pending_events.extend(self.inner.poll_with_timing());
        self.poll_events()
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

fn collect_named_venue_order_ids(
    levels: &[algo_mm_feed::FeedBookLevel],
    venue_order_ids: &mut BTreeSet<VenueOrderId>,
) {
    for level in levels {
        for order in &level.orders {
            if order.quantity > f64::EPSILON
                && let Some(order_id) = order.order_id.as_ref()
            {
                venue_order_ids.insert(VenueOrderId::from(order_id.as_str()));
            }
        }
    }
}
