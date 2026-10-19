use crate::config::ViewerConfig;
use crate::strategy_log::{StrategyLogBatch, StrategyLogs, ViewerLogLine};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone)]
pub(crate) struct SharedState {
    inner: Arc<Mutex<ViewerState>>,
}

impl SharedState {
    pub(crate) fn new(config: ViewerConfig) -> Self {
        Self {
            inner: Arc::new(Mutex::new(ViewerState::new(config))),
        }
    }

    pub(crate) fn snapshot(&self) -> ViewerSnapshot {
        self.inner.lock().expect("viewer state poisoned").snapshot()
    }

    pub(crate) fn subscribe(&self) -> Receiver<SseEvent> {
        let (tx, rx) = mpsc::channel();
        self.inner
            .lock()
            .expect("viewer state poisoned")
            .clients
            .push(tx);
        rx
    }

    pub(crate) fn set_connection(&self, connection: impl Into<String>, message: impl Into<String>) {
        let event = {
            let mut state = self.inner.lock().expect("viewer state poisoned");
            state.status.connection = connection.into();
            state.status.message = message.into();
            state.status.updated_unix_ms = unix_time_ms();
            SseEvent::snapshot(sse_event("status", &state.snapshot()))
        };
        self.broadcast(event);
    }

    pub(crate) fn apply_books(&self, update: AppliedEnvelope) {
        let event = {
            let mut state = self.inner.lock().expect("viewer state poisoned");
            state.status.connection = "connected".to_owned();
            state.status.message = "receiving market data".to_owned();
            state.status.updated_unix_ms = unix_time_ms();
            for book in update.books {
                state.books.insert(book.instrument.clone(), book);
            }
            for feed in update.feeds {
                state.feeds.insert(feed.instrument.clone(), feed);
            }
            state.snapshot_sequence = state.snapshot_sequence.saturating_add(1);
            SseEvent::snapshot(sse_event("books", &state.snapshot()))
        };
        self.broadcast(event);
    }

    pub(crate) fn apply_strategy(&self, mut strategy: ViewerStrategy) {
        let event = {
            let mut state = self.inner.lock().expect("viewer state poisoned");
            if !should_apply_strategy_status(state.strategies.get(&strategy.strategy_id), &strategy)
            {
                return;
            }
            strategy.received_unix_ms = unix_time_ms();
            state
                .strategies
                .insert(strategy.strategy_id.clone(), strategy);
            state.snapshot_sequence = state.snapshot_sequence.saturating_add(1);
            SseEvent::snapshot(sse_event("strategies", &state.snapshot()))
        };
        self.broadcast(event);
    }

    pub(crate) fn apply_strategy_log(&self, batch: StrategyLogBatch) {
        let event = {
            let mut state = self.inner.lock().expect("viewer state poisoned");
            let strategy_id = batch.strategy_id.clone();
            let lines = state.logs.apply(batch);
            if lines.is_empty() {
                return;
            }
            SseEvent::log(sse_json(
                "strategy_log",
                &StrategyLogUpdate { strategy_id, lines },
            ))
        };
        self.broadcast(event);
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

    fn broadcast(&self, event: SseEvent) {
        let mut state = self.inner.lock().expect("viewer state poisoned");
        state
            .clients
            .retain(|client| client.send(event.clone()).is_ok());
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
    clients: Vec<Sender<SseEvent>>,
    snapshot_sequence: u64,
}

impl ViewerState {
    pub(crate) fn new(config: ViewerConfig) -> Self {
        Self {
            status: ViewerStatus {
                connection: "starting".to_owned(),
                message: "starting viewer".to_owned(),
                nats_url: config.nats_label.clone(),
                subjects: config.subjects.clone(),
                updated_unix_ms: unix_time_ms(),
            },
            config,
            books: BTreeMap::new(),
            feeds: BTreeMap::new(),
            strategies: BTreeMap::new(),
            logs: StrategyLogs::default(),
            clients: Vec::new(),
            snapshot_sequence: 0,
        }
    }

    pub(crate) fn snapshot(&self) -> ViewerSnapshot {
        ViewerSnapshot {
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
    pub(crate) sequence: u64,
    pub(crate) now_unix_ms: u128,
    pub(crate) book_depth: usize,
    pub(crate) status: ViewerStatus,
    pub(crate) feeds: Vec<ViewerFeed>,
    pub(crate) books: Vec<ViewerBook>,
    pub(crate) strategies: Vec<ViewerStrategy>,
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
    pub(crate) mode: String,
    pub(crate) position: f64,
    #[serde(default)]
    pub(crate) positions: Vec<ViewerStrategyPosition>,
    pub(crate) pnl: Option<f64>,
    pub(crate) high_water_mark: f64,
    pub(crate) drawdown: Option<f64>,
    pub(crate) drawdown_reduce: f64,
    pub(crate) drawdown_shutdown: f64,
    pub(crate) pnl_valuation_valid: bool,
    pub(crate) fair_value: Option<f64>,
    #[serde(default)]
    pub(crate) submit_actions_sent: u64,
    #[serde(default)]
    pub(crate) cancel_actions_sent: u64,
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
    pub(crate) client_order_id: String,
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

/// One server-sent event. Snapshots supersede each other, so a slow client only
/// needs the latest; log events each carry new lines and must all be sent.
#[derive(Clone)]
pub(crate) struct SseEvent {
    pub(crate) payload: String,
    pub(crate) coalesce: bool,
}

impl SseEvent {
    fn snapshot(payload: String) -> Self {
        Self {
            payload,
            coalesce: true,
        }
    }

    fn log(payload: String) -> Self {
        Self {
            payload,
            coalesce: false,
        }
    }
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
