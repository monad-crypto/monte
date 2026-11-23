//! Monad block lifecycle from the `monadNewHeads` subscription.
//!
//! Monad announces every block several times as consensus progresses:
//! `Proposed`, then `Voted`, `Finalized` (about 0.65s after proposal), and
//! `Verified`. [`BlockLifecycle`] turns those notifications into events:
//! a block proposed, a block finalized, or a proposal abandoned because a
//! different block finalized at its height. Archive writers act only on
//! finalized blocks, so nothing they record can be reorganized away;
//! speculative consumers can act on proposals and undo abandoned ones.
use crate::evm_rpc::{EvmRpcClient, NewHeadsWebSocket, parse_hex_u64};
use anyhow::{Context, Result, anyhow};
use futures_util::{FutureExt, StreamExt};
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};
use std::{collections::BTreeMap, time::Duration};
use tokio_tungstenite::tungstenite::Message;

/// Consensus stage of a block announcement.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
pub enum CommitState {
    Proposed,
    Voted,
    Finalized,
    Verified,
}

/// One `monadNewHeads` notification.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MonadHead {
    pub number: u64,
    /// Consensus identifier; differs between competing proposals at a height.
    pub block_id: String,
    pub hash: String,
    pub parent_hash: String,
    pub timestamp_s: u64,
    pub state: CommitState,
    /// The header's `logsBloom`, which checks a proposed block's receipts are
    /// complete. `None` for a head learned over RPC.
    pub logs_bloom: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BlockEvent {
    Proposed(MonadHead),
    Finalized(MonadHead),
    /// A proposal that will never finalize: another block won its height.
    Abandoned {
        number: u64,
        block_id: String,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct HeadFields {
    number: String,
    block_id: String,
    hash: String,
    parent_hash: String,
    timestamp: String,
    commit_state: CommitState,
    #[serde(default)]
    logs_bloom: Option<String>,
}

/// Parse a websocket text frame; `None` for anything but a head notification
/// on `subscription`.
pub fn parse_monad_head(text: &str, subscription: &str) -> Result<Option<MonadHead>> {
    let value: JsonValue =
        serde_json::from_str(text).with_context(|| format!("invalid websocket message: {text}"))?;
    if value.get("method").and_then(JsonValue::as_str) != Some("eth_subscription")
        || value["params"]["subscription"].as_str() != Some(subscription)
    {
        return Ok(None);
    }
    let fields: HeadFields = serde_json::from_value(value["params"]["result"].clone())
        .with_context(|| format!("invalid monadNewHeads notification: {text}"))?;
    Ok(Some(MonadHead {
        number: parse_hex_u64(&fields.number)?,
        block_id: fields.block_id,
        hash: fields.hash,
        parent_hash: fields.parent_hash,
        timestamp_s: parse_hex_u64(&fields.timestamp)?,
        state: fields.commit_state,
        logs_bloom: fields.logs_bloom,
    }))
}

/// Turns head notifications into proposal, finalization, and abandonment
/// events. Duplicates and out-of-order notifications produce no events.
#[derive(Default)]
pub struct BlockLifecycle {
    finalized: Option<MonadHead>,
    /// Unresolved proposals above the finalized height, by number.
    proposals: BTreeMap<u64, Vec<String>>,
}

impl BlockLifecycle {
    pub fn finalized(&self) -> Option<&MonadHead> {
        self.finalized.as_ref()
    }

    pub fn observe(&mut self, head: MonadHead) -> Vec<BlockEvent> {
        let finalized_number = self.finalized.as_ref().map(|head| head.number);
        if finalized_number.is_some_and(|number| head.number <= number) {
            return Vec::new();
        }
        match head.state {
            CommitState::Proposed => {
                let ids = self.proposals.entry(head.number).or_default();
                if ids.contains(&head.block_id) {
                    return Vec::new();
                }
                ids.push(head.block_id.clone());
                vec![BlockEvent::Proposed(head)]
            }
            CommitState::Voted | CommitState::Verified => Vec::new(),
            CommitState::Finalized => {
                let mut events = Vec::new();
                // Only a different block finalizing at the same height proves
                // a proposal abandoned; lower heights may simply have had
                // their finalization notifications missed.
                let resolved = self.proposals.split_off(&(head.number + 1));
                let at_height = std::mem::replace(&mut self.proposals, resolved);
                for block_id in at_height.get(&head.number).into_iter().flatten() {
                    if *block_id != head.block_id {
                        events.push(BlockEvent::Abandoned {
                            number: head.number,
                            block_id: block_id.clone(),
                        });
                    }
                }
                self.finalized = Some(head.clone());
                events.push(BlockEvent::Finalized(head));
                events
            }
        }
    }

    /// Record a finalized block learned from RPC, for example after a
    /// reconnect. Returns the event if it advances the finalized height.
    fn observe_finalized_rpc(&mut self, number: u64, hash: String) -> Option<BlockEvent> {
        let head = MonadHead {
            number,
            block_id: String::new(),
            hash,
            parent_hash: String::new(),
            timestamp_s: 0,
            state: CommitState::Finalized,
            logs_bloom: None,
        };
        self.observe(head)
            .into_iter()
            .find(|event| matches!(event, BlockEvent::Finalized(_)))
    }
}

const POLL_INTERVAL: Duration = Duration::from_millis(250);
const MAX_RECONNECT_DELAY: Duration = Duration::from_secs(30);

enum Source {
    Disconnected,
    Subscribed {
        socket: Box<NewHeadsWebSocket>,
        subscription: String,
    },
    /// The endpoint does not offer `monadNewHeads`: poll the finalized tag.
    Polling,
}

/// Follows the chain's block lifecycle over a websocket, reconnecting with
/// backoff. After a reconnect it reads the finalized head over RPC so
/// consumers catch up on anything missed while disconnected.
pub struct MonadBlockTracker {
    rpc: EvmRpcClient,
    label: &'static str,
    source: Source,
    lifecycle: BlockLifecycle,
    pending: std::collections::VecDeque<BlockEvent>,
    reconnect_delay: Duration,
    abandoned: u64,
}

impl MonadBlockTracker {
    /// Without a websocket URL, or if the endpoint lacks `monadNewHeads`, the
    /// tracker polls the finalized block instead.
    pub fn new(rpc: EvmRpcClient, label: &'static str) -> Self {
        let source = match rpc.has_websocket() {
            true => Source::Disconnected,
            false => Source::Polling,
        };
        Self {
            rpc,
            label,
            source,
            lifecycle: BlockLifecycle::default(),
            pending: Default::default(),
            reconnect_delay: Duration::from_secs(1),
            abandoned: 0,
        }
    }

    /// Latest finalized block seen so far.
    pub fn finalized(&self) -> Option<&MonadHead> {
        self.lifecycle.finalized()
    }

    /// Wait for the finalized height to pass `after` and return the newest
    /// finalized height known, having first taken every notification already
    /// waiting. The caller then fetches through that height in one go.
    ///
    /// Without the drain this returned on the first notification past `after`,
    /// so a caller that spends longer per call than a block takes learned of
    /// one block per call while notifications piled up unread, falling ever
    /// further behind the chain.
    pub async fn finalized_after(&mut self, after: u64) -> Result<u64> {
        loop {
            if self
                .lifecycle
                .finalized()
                .is_some_and(|head| head.number > after)
            {
                while self.take_ready_event()?.is_some() {}
                let head = self.lifecycle.finalized().expect("finalized above");
                return Ok(head.number);
            }
            self.next_event().await?;
        }
    }

    /// Next lifecycle event. Cancel-safe while waiting on the websocket, so
    /// it can sit in a `tokio::select!` beside timers.
    pub async fn next_event(&mut self) -> Result<BlockEvent> {
        loop {
            if let Some(event) = self.pop_pending() {
                return Ok(event);
            }
            match &mut self.source {
                Source::Disconnected => self.connect().await?,
                Source::Polling => {
                    tokio::time::sleep(POLL_INTERVAL).await;
                    self.catch_up_finalized().await?;
                }
                Source::Subscribed { socket, .. } => {
                    let message = socket.next().await;
                    self.apply_message(message)?;
                }
            }
        }
    }

    /// Every event available without waiting, in order.
    pub fn ready_events(&mut self) -> Result<Vec<BlockEvent>> {
        let mut events = Vec::new();
        while let Some(event) = self.take_ready_event()? {
            events.push(event);
        }
        Ok(events)
    }

    /// The next event without waiting: a queued one, else one from a
    /// notification the websocket already holds. `None` once neither is ready.
    fn take_ready_event(&mut self) -> Result<Option<BlockEvent>> {
        loop {
            if let Some(event) = self.pop_pending() {
                return Ok(Some(event));
            }
            let Source::Subscribed { socket, .. } = &mut self.source else {
                return Ok(None);
            };
            let Some(message) = socket.next().now_or_never() else {
                return Ok(None);
            };
            self.apply_message(message)?;
        }
    }

    fn pop_pending(&mut self) -> Option<BlockEvent> {
        let event = self.pending.pop_front()?;
        if let BlockEvent::Abandoned { number, block_id } = &event {
            self.abandoned += 1;
            eprintln!(
                "{}: proposed block {number} ({block_id}) was abandoned ({} so far)",
                self.label, self.abandoned
            );
        }
        Some(event)
    }

    /// Fold one websocket read into the lifecycle, or drop to reconnecting
    /// if the socket is gone.
    fn apply_message(
        &mut self,
        message: Option<Result<Message, tokio_tungstenite::tungstenite::Error>>,
    ) -> Result<()> {
        let Source::Subscribed { subscription, .. } = &self.source else {
            return Ok(());
        };
        let lost = match message {
            Some(Ok(Message::Text(text))) => {
                if let Some(head) = parse_monad_head(&text, subscription)? {
                    self.reconnect_delay = Duration::from_secs(1);
                    self.pending.extend(self.lifecycle.observe(head));
                }
                None
            }
            Some(Ok(Message::Close(frame))) => Some(anyhow!("closed: {frame:?}")),
            Some(Ok(_)) => None,
            Some(Err(error)) => Some(error.into()),
            None => Some(anyhow!("stream ended")),
        };
        if let Some(error) = lost {
            eprintln!("{}: monadNewHeads websocket lost: {error:#}", self.label);
            self.source = Source::Disconnected;
        }
        Ok(())
    }

    async fn connect(&mut self) -> Result<()> {
        match self.rpc.subscribe(json!(["monadNewHeads"])).await {
            Ok((socket, subscription)) => {
                self.source = Source::Subscribed {
                    socket: Box::new(socket),
                    subscription,
                };
            }
            Err(error) if format!("{error:#}").contains("eth_subscribe failed") => {
                eprintln!(
                    "{}: monadNewHeads unavailable ({error:#}); polling the finalized block",
                    self.label
                );
                self.source = Source::Polling;
            }
            Err(error) => {
                eprintln!(
                    "{}: websocket connect failed: {error:#}; retrying in {:?}",
                    self.label, self.reconnect_delay
                );
                tokio::time::sleep(self.reconnect_delay).await;
                self.reconnect_delay = (self.reconnect_delay * 2).min(MAX_RECONNECT_DELAY);
                return Ok(());
            }
        }
        self.catch_up_finalized().await
    }

    async fn catch_up_finalized(&mut self) -> Result<()> {
        let (number, hash) = self.rpc.finalized_head().await?;
        if let Some(event) = self.lifecycle.observe_finalized_rpc(number, hash) {
            self.pending.push_back(event);
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "monad_blocks_tests.rs"]
mod tests;
