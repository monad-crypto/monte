use crate::config::ViewerConfig;
use crate::strategy_log::{StrategyLogBatch, StrategyLogs, ViewerLogLine};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

/// Log events a client may have queued before it is dropped. It reconnects and
/// reloads history, so a stalled client never holds more than this.
pub(crate) const LOG_EVENT_BACKLOG: usize = 1024;

#[derive(Clone)]
pub(crate) struct SharedState {
    inner: Arc<Mutex<ViewerState>>,
    interests: Arc<Mutex<BTreeMap<String, usize>>>,
}

impl SharedState {
    pub(crate) fn new(config: ViewerConfig) -> Self {
        Self {
            inner: Arc::new(Mutex::new(ViewerState::new(config))),
            interests: Arc::default(),
        }
    }

    pub(crate) fn open_ladders(&self, instruments: BTreeSet<String>) -> LadderInterest {
        let mut interests = self.interests.lock().expect("viewer interests poisoned");
        for instrument in &instruments {
            *interests.entry(instrument.clone()).or_default() += 1;
        }
        LadderInterest {
            shared: self.clone(),
            instruments,
        }
    }

    pub(crate) fn requested_instruments(&self) -> BTreeSet<String> {
        self.interests
            .lock()
            .expect("viewer interests poisoned")
            .keys()
            .cloned()
            .collect()
    }

    pub(crate) fn clear_books_except(&self, instruments: &BTreeSet<String>) {
        let mut state = self.inner.lock().expect("viewer state poisoned");
        let removed: Vec<String> = state
            .books
            .keys()
            .chain(state.feeds.keys())
            .filter(|instrument| !instruments.contains(*instrument))
            .cloned()
            .collect();
        state
            .books
            .retain(|instrument, _| instruments.contains(instrument));
        state
            .feeds
            .retain(|instrument, _| instruments.contains(instrument));
        state.changed("books");
        for instrument in removed {
            state.item_versions.remove(&Item::Book(instrument.clone()));
            state.item_versions.remove(&Item::Feed(instrument.clone()));
            let version = state.version;
            state.removed_books.insert(instrument, version);
        }
    }

    pub(crate) fn set_subjects(&self, subjects: Vec<String>) {
        let mut state = self.inner.lock().expect("viewer state poisoned");
        state.status.subjects = subjects;
        state.changed("status");
        state.touch(Item::Status);
    }

    /// The full snapshot, for `/state.json` and a client's first SSE event.
    /// Only this one lists `available_instruments`: the catalog never changes,
    /// so the streamed snapshots leave it out.
    pub(crate) fn snapshot(&self) -> ViewerSnapshot {
        let mut snapshot = self.inner.lock().expect("viewer state poisoned").snapshot();
        snapshot.available_instruments =
            algo_mm_market_data::instrument_metadata::InstrumentMetadataCatalog::configured()
                .map(|catalog| catalog.instruments().map(str::to_owned).collect())
                .unwrap_or_default();
        snapshot
    }

    /// Subscribe to strategy log events. Snapshots are not queued: clients poll
    /// `snapshot_event_since` instead.
    pub(crate) fn subscribe(&self) -> Receiver<String> {
        let (tx, rx) = mpsc::sync_channel(LOG_EVENT_BACKLOG);
        self.inner
            .lock()
            .expect("viewer state poisoned")
            .clients
            .push(tx);
        rx
    }

    /// The latest snapshot event and its version, if anything changed after
    /// version `seen`. It is serialized once per change however many clients
    /// ask, and a market data message only marks the state changed, so a slow
    /// client skips intermediate snapshots instead of queueing them.
    pub(crate) fn snapshot_event_since(&self, seen: u64) -> Option<(u64, Arc<str>)> {
        let mut state = self.inner.lock().expect("viewer state poisoned");
        if state.version == seen {
            return None;
        }
        let version = state.version;
        if let Some((cached_version, event)) = &state.snapshot_event
            && *cached_version == version
        {
            return Some((version, event.clone()));
        }
        let event: Arc<str> = sse_event(state.last_change, &state.snapshot()).into();
        state.snapshot_event = Some((version, event.clone()));
        Some((version, event))
    }

    /// A `delta` event with only what changed after version `seen`, and the
    /// version it brings the client to. Each book, feed, and strategy is sent
    /// whole when it changed, so the next version of an item follows close
    /// behind the last in the stream and gzip still finds it to compress
    /// against, however large the full state grows.
    pub(crate) fn delta_event_since(&self, seen: u64) -> Option<(u64, Arc<str>)> {
        let state = self.inner.lock().expect("viewer state poisoned");
        if state.version == seen {
            return None;
        }
        let event = sse_json("delta", &state.delta_since(seen));
        Some((state.version, event.into()))
    }

    /// The current version, for a client about to send its initial snapshot.
    pub(crate) fn version(&self) -> u64 {
        self.inner.lock().expect("viewer state poisoned").version
    }

    pub(crate) fn set_connection(&self, connection: impl Into<String>, message: impl Into<String>) {
        let mut state = self.inner.lock().expect("viewer state poisoned");
        state.status.connection = connection.into();
        state.status.message = message.into();
        state.status.updated_unix_ms = unix_time_ms();
        state.changed("status");
        state.touch(Item::Status);
    }

    pub(crate) fn apply_books(&self, update: AppliedEnvelope) {
        let mut state = self.inner.lock().expect("viewer state poisoned");
        state.status.connection = "connected".to_owned();
        state.status.message = "receiving market data".to_owned();
        state.status.updated_unix_ms = unix_time_ms();
        state.snapshot_sequence = state.snapshot_sequence.saturating_add(1);
        state.changed("books");
        state.touch(Item::Status);
        for book in update.books {
            state.removed_books.remove(&book.instrument);
            state.touch(Item::Book(book.instrument.clone()));
            state.books.insert(book.instrument.clone(), book);
        }
        for feed in update.feeds {
            state.touch(Item::Feed(feed.instrument.clone()));
            state.feeds.insert(feed.instrument.clone(), feed);
        }
    }

    pub(crate) fn apply_strategy(&self, mut strategy: ViewerStrategy) {
        let mut state = self.inner.lock().expect("viewer state poisoned");
        if !should_apply_strategy_status(state.strategies.get(&strategy.strategy_id), &strategy) {
            return;
        }
        strategy.received_unix_ms = unix_time_ms();
        state.snapshot_sequence = state.snapshot_sequence.saturating_add(1);
        state.changed("strategies");
        state.touch(Item::Strategy(strategy.strategy_id.clone()));
        state
            .strategies
            .insert(strategy.strategy_id.clone(), strategy);
    }

    pub(crate) fn apply_strategy_log(&self, batch: StrategyLogBatch) {
        let mut state = self.inner.lock().expect("viewer state poisoned");
        let strategy_id = batch.strategy_id.clone();
        let lines = state.logs.apply(batch);
        if lines.is_empty() {
            return;
        }
        let event = sse_json("strategy_log", &StrategyLogUpdate { strategy_id, lines });
        state
            .clients
            .retain(|client| match client.try_send(event.clone()) {
                Ok(()) => true,
                Err(TrySendError::Full(_)) => {
                    eprintln!("market data viewer dropped an SSE client with a full log backlog");
                    false
                }
                Err(TrySendError::Disconnected(_)) => false,
            });
    }

    pub(crate) fn strategy_log(&self, strategy_id: &str) -> StrategyLogUpdate {
        let state = self.inner.lock().expect("viewer state poisoned");
        StrategyLogUpdate {
            strategy_id: strategy_id.to_owned(),
            lines: state.logs.lines(strategy_id),
        }
    }

    pub(crate) fn strategy_control_subject(&self, strategy_id: &str) -> Option<String> {
        self.inner
            .lock()
            .expect("viewer state poisoned")
            .strategies
            .get(strategy_id)
            .map(|strategy| strategy.control_subject.clone())
    }
}

/// An SSE connection owns its ladder requests, including on write failure.
pub(crate) struct LadderInterest {
    shared: SharedState,
    instruments: BTreeSet<String>,
}

impl Drop for LadderInterest {
    fn drop(&mut self) {
        let mut interests = self
            .shared
            .interests
            .lock()
            .expect("viewer interests poisoned");
        for instrument in &self.instruments {
            if let Some(count) = interests.get_mut(instrument) {
                *count -= 1;
                if *count == 0 {
                    interests.remove(instrument);
                }
            }
        }
    }
}

fn should_apply_strategy_status(
    existing: Option<&ViewerStrategy>,
    incoming: &ViewerStrategy,
) -> bool {
    let Some(existing) = existing else {
        return true;
    };
    if existing.session_id != incoming.session_id {
        return true;
    }
    incoming.sequence >= existing.sequence
}

struct ViewerState {
    config: ViewerConfig,
    pub(crate) status: ViewerStatus,
    pub(crate) books: BTreeMap<String, ViewerBook>,
    pub(crate) feeds: BTreeMap<String, ViewerFeed>,
    pub(crate) strategies: BTreeMap<String, ViewerStrategy>,
    logs: StrategyLogs,
    clients: Vec<SyncSender<String>>,
    snapshot_sequence: u64,
    /// Bumped by every change a snapshot shows, including status.
    version: u64,
    /// The SSE event name for the most recent change.
    last_change: &'static str,
    snapshot_event: Option<(u64, Arc<str>)>,
    /// The version at which each item last changed.
    item_versions: BTreeMap<Item, u64>,
    /// Books dropped when no ladder wanted them, and the version they went at.
    removed_books: BTreeMap<String, u64>,
}

/// One part of the state a delta sends whole when it changed.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Item {
    Status,
    Book(String),
    Feed(String),
    Strategy(String),
}

impl ViewerState {
    pub(crate) fn new(config: ViewerConfig) -> Self {
        Self {
            status: ViewerStatus {
                connection: "starting".to_owned(),
                message: "starting viewer".to_owned(),
                nats_url: config.nats_label.clone(),
                subjects: Vec::new(),
                updated_unix_ms: unix_time_ms(),
            },
            config,
            books: BTreeMap::new(),
            feeds: BTreeMap::new(),
            strategies: BTreeMap::new(),
            logs: StrategyLogs::default(),
            clients: Vec::new(),
            snapshot_sequence: 0,
            version: 0,
            last_change: "status",
            snapshot_event: None,
            item_versions: BTreeMap::new(),
            removed_books: BTreeMap::new(),
        }
    }

    fn changed(&mut self, event: &'static str) {
        self.version = self.version.wrapping_add(1);
        self.last_change = event;
    }

    /// Marks `item` changed at the current version, for deltas.
    fn touch(&mut self, item: Item) {
        self.item_versions.insert(item, self.version);
    }

    fn delta_since(&self, seen: u64) -> ViewerDelta {
        let mut delta = ViewerDelta {
            now_unix_ms: unix_time_ms(),
            status: None,
            feeds: Vec::new(),
            books: Vec::new(),
            strategies: Vec::new(),
            removed_books: self
                .removed_books
                .iter()
                .filter(|(_, version)| **version > seen)
                .map(|(instrument, _)| instrument.clone())
                .collect(),
        };
        for (item, version) in &self.item_versions {
            if *version <= seen {
                continue;
            }
            match item {
                Item::Status => delta.status = Some(self.status.clone()),
                Item::Book(instrument) => delta.books.extend(self.books.get(instrument).cloned()),
                Item::Feed(instrument) => delta.feeds.extend(self.feeds.get(instrument).cloned()),
                Item::Strategy(id) => delta.strategies.extend(self.strategies.get(id).cloned()),
            }
        }
        delta
    }

    pub(crate) fn snapshot(&self) -> ViewerSnapshot {
        ViewerSnapshot {
            available_instruments: Vec::new(),
            sequence: self.snapshot_sequence,
            now_unix_ms: unix_time_ms(),
            book_depth: self.config.book_depth,
            status: self.status.clone(),
            feeds: self.feeds.values().cloned().collect(),
            books: self.books.values().cloned().collect(),
            strategies: self.strategies.values().cloned().collect(),
        }
    }
}

#[derive(Clone, Serialize)]
pub(crate) struct ViewerSnapshot {
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) available_instruments: Vec<String>,
    pub(crate) sequence: u64,
    pub(crate) now_unix_ms: u128,
    pub(crate) book_depth: usize,
    pub(crate) status: ViewerStatus,
    pub(crate) feeds: Vec<ViewerFeed>,
    pub(crate) books: Vec<ViewerBook>,
    pub(crate) strategies: Vec<ViewerStrategy>,
}

/// What changed since the version a client last saw. A client merges it into
/// the state it built from its initial snapshot.
#[derive(Serialize)]
pub(crate) struct ViewerDelta {
    pub(crate) now_unix_ms: u128,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) status: Option<ViewerStatus>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) feeds: Vec<ViewerFeed>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) books: Vec<ViewerBook>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) strategies: Vec<ViewerStrategy>,
    /// Books the viewer dropped because no open ladder wants them.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) removed_books: Vec<String>,
}

#[derive(Clone, Serialize)]
pub(crate) struct ViewerStatus {
    pub(crate) connection: String,
    pub(crate) message: String,
    pub(crate) nats_url: String,
    pub(crate) subjects: Vec<String>,
    pub(crate) updated_unix_ms: u128,
}

#[derive(Clone, Serialize)]
pub(crate) struct ViewerFeed {
    pub(crate) feed_id: String,
    pub(crate) instrument: String,
    pub(crate) exchange: String,
    pub(crate) channel: String,
    pub(crate) publisher_sequence: Option<u64>,
    pub(crate) publisher_session_id: Option<String>,
    pub(crate) event_ts_ns: Option<u64>,
    pub(crate) received_ts_ns: Option<u64>,
    pub(crate) normalized_ts_ns: Option<u64>,
    pub(crate) published_ts_ns: Option<u64>,
}

#[derive(Clone, Serialize)]
pub(crate) struct ViewerBook {
    pub(crate) instrument: String,
    /// False until the feed has applied a snapshot. The ladder below is then
    /// only what arrived since the viewer connected, not the resting book.
    pub(crate) valid: bool,
    pub(crate) bids: Vec<ViewerLevel>,
    pub(crate) asks: Vec<ViewerLevel>,
    pub(crate) best_bid: Option<ViewerLevel>,
    pub(crate) best_ask: Option<ViewerLevel>,
    pub(crate) mid: Option<f64>,
    pub(crate) spread_bps: Option<f64>,
    pub(crate) last_update_ns: Option<u64>,
    pub(crate) publisher_sequence: Option<u64>,
}

#[derive(Clone, Serialize)]
pub(crate) struct ViewerLevel {
    pub(crate) price: f64,
    pub(crate) quantity: f64,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct ViewerStrategy {
    pub(crate) schema_version: u64,
    pub(crate) message_type: String,
    pub(crate) strategy_id: String,
    pub(crate) prod_strategy_id: u64,
    pub(crate) session_id: String,
    pub(crate) status_subject: String,
    pub(crate) control_subject: String,
    pub(crate) timestamp_ns: u64,
    pub(crate) sequence: u64,
    #[serde(default)]
    pub(crate) received_unix_ms: u128,
    #[serde(default)]
    pub(crate) wallet: Option<serde_json::Value>,
    pub(crate) mode: String,
    #[serde(default)]
    pub(crate) positions: Vec<ViewerStrategyPosition>,
    pub(crate) pnl: Option<f64>,
    pub(crate) high_water_mark: f64,
    pub(crate) drawdown: Option<f64>,
    pub(crate) drawdown_reduce: f64,
    pub(crate) drawdown_shutdown: f64,
    /// Strategies built before the glossary rename send `pnl_valuation_valid`.
    #[serde(alias = "pnl_valuation_valid")]
    pub(crate) pnl_mark_valid: bool,
    pub(crate) fair_value: Option<f64>,
    #[serde(default)]
    pub(crate) submit_actions_sent: u64,
    #[serde(default)]
    pub(crate) cancel_actions_sent: u64,
    #[serde(default)]
    pub(crate) fills: u64,
    #[serde(default)]
    pub(crate) fill_volume_quote: f64,
    /// A publisher that predates feed validity reports nothing here, and a
    /// strategy it runs is not being held back, so the default is valid.
    #[serde(default = "feeds_valid_default")]
    pub(crate) feeds_valid: bool,
    #[serde(default)]
    pub(crate) feeds: Vec<ViewerStrategyFeed>,
    #[serde(default)]
    pub(crate) actors: Vec<ViewerStrategyActor>,
    #[serde(default)]
    pub(crate) active_orders: Vec<ViewerStrategyOrder>,
}

fn feeds_valid_default() -> bool {
    true
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct ViewerStrategyFeed {
    pub(crate) instrument: String,
    pub(crate) valid: bool,
    #[serde(default)]
    pub(crate) stale: bool,
    #[serde(default)]
    pub(crate) crossed: bool,
    #[serde(default)]
    pub(crate) gapped: bool,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct ViewerStrategyPosition {
    pub(crate) instrument: String,
    pub(crate) position: f64,
    pub(crate) starting_position: f64,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct ViewerStrategyActor {
    pub(crate) actor_id: String,
    pub(crate) actor_type: String,
    pub(crate) instrument: String,
    pub(crate) valuation: String,
    pub(crate) fair_value: Option<serde_json::Value>,
    pub(crate) fair_value_number: Option<f64>,
    pub(crate) fair_value_is_valid: bool,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct ViewerStrategyOrder {
    pub(crate) internal_order_id: String,
    pub(crate) venue_order_id: Option<String>,
    pub(crate) actor_id: String,
    pub(crate) instrument: String,
    pub(crate) side: String,
    pub(crate) order_type: String,
    pub(crate) time_in_force: String,
    pub(crate) price: f64,
    pub(crate) quantity: f64,
    pub(crate) remaining_quantity: f64,
    pub(crate) filled_quantity: f64,
    pub(crate) fee_quote: f64,
    pub(crate) status: String,
    pub(crate) created_timestamp: u64,
    pub(crate) updated_timestamp: u64,
}

#[derive(Serialize)]
pub(crate) struct StrategyLogUpdate {
    pub(crate) strategy_id: String,
    pub(crate) lines: Vec<ViewerLogLine>,
}

pub(crate) struct AppliedEnvelope {
    pub(crate) feeds: Vec<ViewerFeed>,
    pub(crate) books: Vec<ViewerBook>,
}

pub(crate) fn sse_event(event: &str, snapshot: &ViewerSnapshot) -> String {
    sse_json(event, snapshot)
}

fn sse_json(event: &str, value: &impl Serialize) -> String {
    let data = serde_json::to_string(value).expect("viewer event must serialize");
    format!("event: {event}\ndata: {data}\n\n")
}

pub(crate) fn unix_time_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}
