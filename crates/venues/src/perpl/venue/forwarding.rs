//! The venue's side of order forwarding: requests go to Perpl's API instead
//! of this account's own transactions, and what they did is read from the
//! chain as before, by request ID (see [`crate::perpl::forward`]).
//!
//! The API adds three things to settle:
//!
//! - a refusal rejects its request. Most come before the chain, but the API
//!   also reports a request that executed and failed on chain, so a refused
//!   request's log may still arrive, and may only show it failed;
//! - a cancel or change must name the API's ID for its order, which the API
//!   reports after the order lands; one requested before then waits for it;
//! - a request neither refused nor seen on chain once polling has loaded its
//!   last execution block can no longer execute, and is rejected as not sent.

use super::reconcile::{forwarded_key, rejected};
use super::{Action, ChainTransport, Order, Pending, PerplExecutionVenue, Result, error};
use crate::perpl::forward::{
    ForwardReport, ForwardedOrder, ORDER_DESC_ID_TOO_LOW, OrderForwarder, refusal, status,
};
use crate::worker::now_timestamp_ns;
use algo_mm_core::{ActionLifecycleTimestamps, InternalOrderId};
use algo_mm_execution::{OrderEvent, RejectReason, Replacement, TimedActionLifecycle};
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

/// How long a cancel or change may wait for the API to report the ID of the
/// order it names before it is rejected as not sent.
const OID_WAIT: Duration = Duration::from_secs(10);

/// Order forwarding's state.
pub(in crate::perpl) struct Forwarding {
    forwarder: Box<dyn OrderForwarder>,
    /// How many blocks past the head a request may execute in.
    ttl_blocks: u64,
    /// The API's ID for each order of ours it has reported.
    api_oids: HashMap<InternalOrderId, u64>,
    /// The order each forwarded submit or change creates, by request ID.
    created_by: HashMap<u64, InternalOrderId>,
    /// Requests waiting for the API's ID of the order they name: their
    /// pending key, and since when.
    waiting: Vec<(String, Instant)>,
    next_wait: u64,
    /// The account's last forwarded request ID, as the API last reported it.
    last_forwarded: u64,
    /// Requests startup sent, whose logs are not this venue's to apply.
    startup_desc_ids: HashSet<u64>,
}

impl Forwarding {
    pub(in crate::perpl) fn new(
        forwarder: Box<dyn OrderForwarder>,
        ttl_blocks: u64,
        last_forwarded: u64,
        startup_desc_ids: HashSet<u64>,
    ) -> Self {
        Self {
            forwarder,
            ttl_blocks,
            api_oids: HashMap::new(),
            created_by: HashMap::new(),
            waiting: Vec::new(),
            next_wait: 0,
            last_forwarded,
            startup_desc_ids,
        }
    }

    pub(super) fn fault(&self) -> Option<algo_mm_execution::ExecutionError> {
        self.forwarder.fault()
    }

    pub(super) fn startup_desc_ids(&self) -> &HashSet<u64> {
        &self.startup_desc_ids
    }

    pub(in crate::perpl) fn forwarder_mut(&mut self) -> &mut dyn OrderForwarder {
        self.forwarder.as_mut()
    }

    #[cfg(test)]
    pub(in crate::perpl) fn expire_waiting(&mut self) {
        let expired = Instant::now() - OID_WAIT - Duration::from_secs(1);
        for (_, since) in &mut self.waiting {
            *since = expired;
        }
    }
}

/// The order a cancel or change names.
fn target(pending: &Pending) -> Option<&InternalOrderId> {
    match &pending.action {
        Action::Submit => None,
        Action::Cancel => Some(&pending.id),
        Action::Replace { parent } => Some(parent),
    }
}

impl<T: ChainTransport> PerplExecutionVenue<T> {
    /// Forward requests from now on, continuing request IDs from `next_rq`.
    pub(in crate::perpl) fn with_forwarding(
        mut self,
        forwarding: Forwarding,
        next_rq: u64,
    ) -> Self {
        self.next_desc_id = next_rq.max(forwarding.last_forwarded + 1);
        self.forwarding = Some(Box::new(forwarding));
        self
    }

    pub(in crate::perpl) fn forwarding_mut(&mut self) -> Option<&mut Forwarding> {
        self.forwarding.as_deref_mut()
    }

    /// The next request ID, and the forwarder, for cancels sent outside the
    /// venue's own tracking.
    pub(in crate::perpl) fn next_rq_and_forwarder(
        &mut self,
    ) -> Option<(&mut u64, &mut dyn OrderForwarder)> {
        let forwarding = self.forwarding.as_deref_mut()?;
        Some((&mut self.next_desc_id, forwarding.forwarder.as_mut()))
    }

    /// Wait, up to `limit`, until the API's head is past the last block of
    /// every request still in flight, so none can land after what follows.
    pub(in crate::perpl) fn wait_out_forwarded(&self, limit: Duration) {
        let Some(forwarding) = self.forwarding.as_ref() else {
            return;
        };
        let Some(last) = self
            .state
            .pending
            .values()
            .chain(self.state.refused.values())
            .filter_map(|pending| pending.last_block)
            .max()
        else {
            return;
        };
        let deadline = Instant::now() + limit;
        while forwarding.forwarder.head_block() <= last && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// Forward `pending` now, or hold it until the API reports the ID of the
    /// order it names.
    pub(super) fn forward(&mut self, pending: Pending) -> Result<()> {
        let forwarding = self.forwarding.as_mut().expect("forwarded venue");
        if let Some(target) = target(&pending)
            && !forwarding.api_oids.contains_key(target)
        {
            let key = format!("wait:{}", forwarding.next_wait);
            forwarding.next_wait += 1;
            forwarding.waiting.push((key.clone(), Instant::now()));
            self.state.pending.insert(key, pending);
            return Ok(());
        }
        self.dispatch(pending)
    }

    /// Send `pending` to the API under a fresh request ID, and track it under
    /// that ID.
    fn dispatch(&mut self, mut pending: Pending) -> Result<()> {
        let head = self.transport.head_block();
        let forwarding = self.forwarding.as_mut().expect("forwarded venue");
        let rq = self.next_desc_id.max(forwarding.last_forwarded + 1);
        let oid = target(&pending).and_then(|target| forwarding.api_oids.get(target).copied());
        // The API checks the last execution block against its own head, which
        // can trail our node's by a block or two: a window counted from our
        // head is refused as "last exec block too high". Its heartbeats name
        // its head; our node's is only for before the first heartbeat.
        let api_head = forwarding.forwarder.head_block();
        let last_block = if api_head > 0 { api_head } else { head } + forwarding.ttl_blocks;
        let order = ForwardedOrder::new(
            &pending.call,
            rq,
            self.params.perp_id,
            self.account_id,
            oid,
            self.leverage_hdths,
            last_block,
        );
        let started = now_timestamp_ns();
        forwarding
            .forwarder
            .send(order)
            .map_err(|error| error.rejecting_as(RejectReason::NotSent))?;
        let done = now_timestamp_ns();
        self.next_desc_id = rq + 1;
        if !matches!(pending.action, Action::Cancel) {
            forwarding.created_by.insert(rq, pending.id.clone());
        }
        if !pending.retried {
            self.timings.push(TimedActionLifecycle::new(
                pending.id.clone(),
                ActionLifecycleTimestamps {
                    send_start_ts: Some(started),
                    send_done_ts: Some(done),
                    ..ActionLifecycleTimestamps::default()
                },
            ));
        }
        pending.desc_id = rq;
        pending.last_block = Some(last_block);
        self.state.pending.insert(forwarded_key(rq), pending);
        Ok(())
    }

    /// The events for `pending`, refused before it changed anything.
    fn refused(&self, pending: &Pending, reason: RejectReason) -> Vec<OrderEvent> {
        let timestamp = now_timestamp_ns();
        match &pending.action {
            Action::Replace { parent } => {
                let replacement = Replacement {
                    parent: parent.clone(),
                    child: pending.id.clone(),
                };
                if self
                    .state
                    .orders
                    .get(parent)
                    .is_some_and(|order| order.live)
                {
                    replacement
                        .rejected(timestamp, reason, None)
                        .into_iter()
                        .collect()
                } else {
                    // The rejection's own text is fixed, so this is the only
                    // record of what the venue said.
                    eprintln!(
                        "Perpl replace request {} refused after its order left the book: {}",
                        pending.desc_id,
                        reason.message()
                    );
                    vec![replacement.parent_gone(timestamp, None)]
                }
            }
            _ => vec![rejected(pending, timestamp, None, reason)],
        }
    }

    /// Apply what the API reported: refusals, retries of a stale request ID,
    /// the API's order IDs, and the account's forwarding permission.
    pub(super) fn apply_forward_reports(&mut self) -> Vec<OrderEvent> {
        let Some(forwarding) = self.forwarding.as_mut() else {
            return Vec::new();
        };
        let reports = forwarding.forwarder.take_reports();
        let mut events = Vec::new();
        for report in reports {
            match report {
                ForwardReport::Account {
                    forwarding: allowed,
                    last_forwarded,
                } => {
                    let forwarding = self.forwarding.as_mut().expect("forwarded venue");
                    forwarding.last_forwarded = forwarding.last_forwarded.max(last_forwarded);
                    if !allowed {
                        self.health = Some(error(
                            "Perpl order forwarding is no longer allowed for this account; \
                             call allowOrderForwarding(true) from its wallet",
                        ));
                        return events;
                    }
                }
                ForwardReport::Order {
                    rq,
                    status: status::FAILED,
                    reason,
                    ..
                } => {
                    let Some(mut pending) = self.state.pending.remove(&forwarded_key(rq)) else {
                        // A late failure of a request already settled.
                        continue;
                    };
                    let forwarding = self.forwarding.as_mut().expect("forwarded venue");
                    forwarding.created_by.remove(&rq);
                    if reason == ORDER_DESC_ID_TOO_LOW && !pending.retried {
                        pending.retried = true;
                        let id = pending.id.clone();
                        let action = pending.action.clone();
                        let call = pending.call.clone();
                        if let Err(failed) = self.dispatch(pending) {
                            let pending = Pending {
                                id,
                                action,
                                desc_id: rq,
                                call,
                                last_block: None,
                                retried: true,
                            };
                            events.extend(self.refused(&pending, failed.reject_reason()));
                        }
                        continue;
                    }
                    let refusal = refusal(reason);
                    if refusal.fatal {
                        self.health = Some(error(format!(
                            "{}; every request would be refused",
                            refusal.reason
                        )));
                    }
                    events.extend(self.refused(&pending, refusal.reason));
                    // A failure the chain reports too: its request log may
                    // still arrive.
                    self.state.refused.insert(rq, pending);
                }
                ForwardReport::Order { rq, oid, .. } if oid != 0 => {
                    let forwarding = self.forwarding.as_mut().expect("forwarded venue");
                    if let Some(id) = forwarding.created_by.get(&rq) {
                        forwarding.api_oids.insert(id.clone(), oid);
                    }
                }
                ForwardReport::Order { .. } => {}
            }
        }
        events
    }

    /// Time each request still waiting for an API order ID as never sent once
    /// the venue is unhealthy: polling no longer settles it, so it never
    /// will be sent.
    pub(super) fn time_abandoned_waits(&mut self) {
        if self.health.is_none() {
            return;
        }
        let Some(forwarding) = self.forwarding.as_mut() else {
            return;
        };
        for (key, _) in std::mem::take(&mut forwarding.waiting) {
            if let Some(pending) = self.state.pending.get(&key) {
                self.timings.push(TimedActionLifecycle::new(
                    pending.id.clone(),
                    ActionLifecycleTimestamps::default(),
                ));
            }
        }
    }

    /// After polling: send what waited for an API order ID, and reject what
    /// can no longer execute.
    pub(super) fn settle_forwarded(&mut self) -> Vec<OrderEvent> {
        let Some(forwarding) = self.forwarding.as_mut() else {
            return Vec::new();
        };
        let mut events = Vec::new();
        let waiting = std::mem::take(&mut forwarding.waiting);
        for (key, since) in waiting {
            let Some(pending) = self.state.pending.get(&key) else {
                continue;
            };
            let target = target(pending)
                .expect("only cancels and changes wait")
                .clone();
            let known = self
                .forwarding
                .as_ref()
                .is_some_and(|f| f.api_oids.contains_key(&target));
            let live = self
                .state
                .orders
                .get(&target)
                .is_some_and(|order| order.live);
            if known && live {
                let pending = self.state.pending.remove(&key).expect("checked above");
                if let Err(failed) = self.dispatch(pending.clone()) {
                    self.timings.push(TimedActionLifecycle::new(
                        pending.id.clone(),
                        ActionLifecycleTimestamps::default(),
                    ));
                    events.extend(self.refused(&pending, failed.reject_reason()));
                }
            } else if !live {
                // A fill or removal took the order off the book first.
                let pending = self.state.pending.remove(&key).expect("checked above");
                self.timings.push(TimedActionLifecycle::new(
                    pending.id.clone(),
                    ActionLifecycleTimestamps::default(),
                ));
                events.extend(gone(&pending, &self.state.orders));
            } else if since.elapsed() > OID_WAIT {
                let pending = self.state.pending.remove(&key).expect("checked above");
                self.timings.push(TimedActionLifecycle::new(
                    pending.id.clone(),
                    ActionLifecycleTimestamps::default(),
                ));
                events.extend(
                    self.refused(
                        &pending,
                        RejectReason::NotSent(
                            "Perpl's API never reported the order's ID, which a cancel or change \
                         must name"
                                .to_owned(),
                        ),
                    ),
                );
            } else {
                let forwarding = self.forwarding.as_mut().expect("forwarded venue");
                forwarding.waiting.push((key, since));
            }
        }
        let loaded = self.transport.loaded_through();
        // A refused request can no longer show up once its last block is in.
        self.state
            .refused
            .retain(|_, pending| pending.last_block.is_some_and(|last| last > loaded));
        let expired: Vec<String> = self
            .state
            .pending
            .iter()
            .filter(|(_, pending)| pending.last_block.is_some_and(|last| last <= loaded))
            .map(|(key, _)| key.clone())
            .collect();
        for key in expired {
            let pending = self.state.pending.remove(&key).expect("listed above");
            if let Some(forwarding) = self.forwarding.as_mut() {
                forwarding.created_by.remove(&pending.desc_id);
            }
            self.state.expired.insert(pending.desc_id);
            events.extend(self.refused(
                &pending,
                RejectReason::NotSent(format!(
                    "forwarded request {} did not reach the chain by its last block {}",
                    pending.desc_id,
                    pending.last_block.unwrap_or_default()
                )),
            ));
        }
        events
    }
}

/// The answer to a cancel or change whose order left the book before it was
/// sent.
fn gone(
    pending: &Pending,
    orders: &std::collections::BTreeMap<InternalOrderId, Order>,
) -> Vec<OrderEvent> {
    let timestamp = now_timestamp_ns();
    match &pending.action {
        Action::Cancel => vec![OrderEvent::CancelAccepted {
            timestamp,
            internal_order_id: pending.id.clone(),
            transaction_hash: None,
        }],
        Action::Replace { parent } => {
            let _ = orders;
            vec![
                Replacement {
                    parent: parent.clone(),
                    child: pending.id.clone(),
                }
                .parent_gone(timestamp, None),
            ]
        }
        Action::Submit => Vec::new(),
    }
}
