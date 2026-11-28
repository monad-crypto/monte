//! KURU2 order entry for the shared live loop in `live.rs`: startup, and the
//! safety venue that keeps cancels of orders already gone off chain.

use super::*;
use algo_mm_runtime::order_rules::kuru2_order_rules;
use algo_mm_runtime::{Kuru2PassiveFill, build_kuru_execution_limits};
use algo_mm_strategy::OrderSizeRules;
use algo_mm_venues::evm::fees::FeeCaps;
use algo_mm_venues::kuru::KuruRpcTransactionClientConfig;

type KuruLiveClient = GuardedKuruExecutionClient<KuruAsyncExecutionClient>;
pub(super) type KuruLiveVenue = KuruLiveSafetyVenue<KuruLiveClient>;

/// Kuru sends are confirmed within a block or two, so a short grace is enough.
const KURU_SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// How long a fill of ours that market data reports before the receipt naming
/// its order is held. A receipt follows its block within about a second.
const KURU2_HELD_FILL_NS: u64 = 30_000_000_000;

/// Build a KURU2 venue, sending its calls through Kuru Relay unless the
/// venue's `order_entry` is `direct`. Startup reads the market's scales,
/// resolves and checks the trading account, logs in to Relay, and, once every
/// check has passed, cancels the orders the account already rests in the
/// market. Returns the venue, its market's size rules, and how long graceful
/// shutdown waits for its cancels.
pub(super) fn kuru2_live_venue(
    venue: &VenueConfig,
) -> Result<(KuruLiveVenue, OrderSizeRules, Duration), CliError> {
    let account_id = kuru2_account_id(venue)?;
    let tick_size = venue.tick_size();
    let order_entry = Kuru2OrderEntry::from_config(
        venue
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
    let market = build_kuru_market(venue)?;
    let mut tx_config = KuruRpcTransactionClientConfig::from_env_with_key(venue.private_key_env())?;
    tx_config.fees = kuru2_config_fees(venue, tx_config.fees);
    tx_config
        .fees
        .validate()
        .map_err(|error| CliError::Live(error.to_string()))?;
    let mut tx_client = KuruRpcTransactionClient::try_new(tx_config)?;
    // Claim the signer's wallet before reading anything from chain.
    algo_mm_runtime::wallet_lock::claim(&tx_client.address_hex())?;
    let params = fetch_kuru2_params(
        &tx_client,
        &market.market_address,
        account_id,
        Kuru2Gas::from_env_over(kuru2_config_gas(venue))?,
    )?;
    check_kuru2_tick_size(&params, tick_size)?;
    // Other keys may trade the same account, so claim it as well as the
    // signer: two strategies on one account would net into one balance.
    algo_mm_runtime::wallet_lock::claim_account(&format!(
        "kuru2-{}-account-{}",
        tx_client.chain_id(),
        params.kuru2.account_id
    ))?;
    // Each extra trading key is a wallet like the signer: lock it too.
    for wallet in connect_kuru2_order_entry(&mut tx_client, &params, order_entry)? {
        algo_mm_runtime::wallet_lock::claim(&wallet)?;
    }
    cancel_kuru2_resting_at_startup(&mut tx_client, &params)?;
    let order_rules = kuru2_order_rules(&params);
    let client = GuardedKuruExecutionClient::new(
        KuruAsyncExecutionClient::new(tx_client, params),
        build_kuru_execution_limits(venue)?,
    );
    Ok((
        KuruLiveSafetyVenue::new(KuruExecutionVenue::new(client, market)),
        order_rules,
        KURU_SHUTDOWN_GRACE,
    ))
}

/// The defaults with `venue.gas` applied; the environment can still override
/// each limit (`Kuru2Gas::from_env_over`).
fn kuru2_config_gas(venue: &VenueConfig) -> Kuru2Gas {
    let mut gas = Kuru2Gas::default();
    let Some(config) = venue
        .as_kuru2()
        .and_then(|venue| venue.params.get("gas"))
        .and_then(serde_json::Value::as_object)
    else {
        return gas;
    };
    let limit = |key: &str| config.get(key).and_then(serde_json::Value::as_u64);
    gas.packed_base = limit("packed_base").unwrap_or(gas.packed_base);
    gas.packed_per_op = limit("packed_per_op").unwrap_or(gas.packed_per_op);
    gas.ioc = limit("ioc").unwrap_or(gas.ioc);
    gas
}

/// Fee caps from the environment, with each one it leaves unset taken from
/// `venue.max_fee_per_gas_gwei` / `venue.max_priority_fee_per_gas_gwei`. An
/// unset cap still follows the network gas price.
fn kuru2_config_fees(venue: &VenueConfig, env: FeeCaps) -> FeeCaps {
    let wei = |key: &str| {
        venue
            .as_kuru2()
            .and_then(|venue| venue.params.get(key))
            .and_then(serde_json::Value::as_f64)
            .map(|gwei| (gwei * 1e9).round() as u128)
    };
    FeeCaps {
        max_fee_per_gas_wei: env
            .max_fee_per_gas_wei
            .or_else(|| wei("max_fee_per_gas_gwei")),
        max_priority_fee_per_gas_wei: env
            .max_priority_fee_per_gas_wei
            .or_else(|| wei("max_priority_fee_per_gas_gwei")),
    }
}

/// The strategy's tick must be a whole number of chain ticks, or quotes it
/// rounds to would be refused by the contract.
fn check_kuru2_tick_size(
    params: &KuruOrderBookParams,
    tick_size: Option<f64>,
) -> Result<(), CliError> {
    let context = &params.kuru2;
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
        }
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
                reason: RejectReason::OrderAlreadyFilled,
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

#[cfg(test)]
mod tests {
    use super::*;

    fn kuru2_venue(extra: serde_json::Value) -> VenueConfig {
        let mut venue = serde_json::json!({
            "type": "Kuru2",
            "instrument": "KURU2.MONUSDC",
            "market_address": "0xc9dE998e272d59a19CEA3783C8dd44f87A86405D",
            "order_entry": "direct",
        });
        venue
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        serde_json::from_value(venue).unwrap()
    }

    #[test]
    fn venue_gas_replaces_only_the_limits_it_names() {
        assert_eq!(
            kuru2_config_gas(&kuru2_venue(serde_json::json!({}))),
            Kuru2Gas::default()
        );
        let gas = kuru2_config_gas(&kuru2_venue(
            serde_json::json!({"gas": {"packed_base": 260_000}}),
        ));
        assert_eq!(
            gas,
            Kuru2Gas {
                packed_base: 260_000,
                ..Kuru2Gas::default()
            }
        );
    }

    /// Config fee caps fill only what the environment leaves unset; gwei
    /// convert to whole wei.
    #[test]
    fn venue_fee_caps_fill_what_the_environment_leaves_unset() {
        let venue = kuru2_venue(serde_json::json!({
            "max_fee_per_gas_gwei": 250,
            "max_priority_fee_per_gas_gwei": 2.5,
        }));
        assert_eq!(
            kuru2_config_fees(&venue, FeeCaps::default()),
            FeeCaps::fixed(250_000_000_000, 2_500_000_000)
        );
        let env = FeeCaps {
            max_fee_per_gas_wei: None,
            max_priority_fee_per_gas_wei: Some(7),
        };
        assert_eq!(
            kuru2_config_fees(&venue, env),
            FeeCaps::fixed(250_000_000_000, 7)
        );
        assert_eq!(
            kuru2_config_fees(&kuru2_venue(serde_json::json!({})), FeeCaps::default()),
            FeeCaps::default()
        );
    }
}
