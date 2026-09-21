//! Advance at event and expiry blocks, never apply a future expiry to a snapshot.
use super::*;

impl App {
    pub(super) async fn process_ordered_events(
        &mut self,
        from_block: u64,
        to_block: u64,
        events: Vec<DecodedEvent>,
    ) -> Result<()> {
        let mut events = events.into_iter().peekable();
        let mut cursor = from_block;
        loop {
            let next_expiry = self
                .markets
                .values()
                .flat_map(|m| m.orders.values())
                .filter_map(|o| o.expiry_block)
                .map(|block| block.max(cursor))
                .filter(|block| *block <= to_block)
                .min();
            let next_event = events.peek().map(|e| e.block_number);
            let Some(block) = next_expiry.into_iter().chain(next_event).min() else {
                break;
            };
            let timestamp_ns = match events.peek().filter(|e| e.block_number == block) {
                Some(event) => event.timestamp_ns,
                None => self.block_info(block).await?.timestamp_ns,
            };
            self.emit_snapshots_through(floor_to_minute(timestamp_ns.saturating_sub(1)))?;
            while events
                .peek()
                .is_some_and(|event| event.block_number == block)
            {
                self.apply_event(events.next().expect("peeked event"))?;
            }
            // Orders remain executable throughout their expiry block, then
            // disappear from displayed depth, matching the SDK's end-of-block pass.
            self.expire_at_block(block, timestamp_ns)?;
            cursor = block.saturating_add(1);
            if cursor > to_block {
                break;
            }
        }
        let timestamp_ns = self.block_info(to_block).await?.timestamp_ns;
        // Several blocks can share a timestamp. Do not finalize that second's
        // minute snapshot until a later timestamp proves the boundary complete.
        self.emit_snapshots_through(floor_to_minute(timestamp_ns.saturating_sub(1)))?;
        Ok(())
    }

    pub(super) fn expire_at_block(&mut self, block: u64, timestamp_ns: i64) -> Result<()> {
        let should_write = self.should_write_timestamp(timestamp_ns);
        for market in self.markets.values_mut() {
            let mut keys: Vec<_> = market
                .orders
                .values()
                .filter(|o| o.expires_before(block.saturating_add(1)))
                .map(ActiveOrder::key)
                .collect();
            keys.sort_by_key(|k| (k.account_id, k.order_id));
            if keys.is_empty() {
                continue;
            }
            let event = synthetic_expiry_event(block, timestamp_ns);
            if should_write {
                for key in keys {
                    let payload = NormalizedPayload::OrderExpired {
                        account_id: key.account_id,
                        order_id: key.order_id,
                    };
                    let value = build_order_event_avro(&event, market, &payload)?;
                    market.event_writer.append(timestamp_ns, value)?;
                }
            }
            let updates = market.prune_expired_orders_before(
                block.saturating_add(1),
                should_write.then_some(&event),
            )?;
            market.last_position = Some(PersistedPosition::from_event(&event));
            if should_write && !updates.is_empty() {
                market.publish_live_updates(timestamp_ns, timestamp_ns, updates);
            }
        }
        Ok(())
    }
}

/// End-of-block position for expiries, which have no log of their own. It sorts
/// after every real log in the block, and is persisted so a seed snapshot
/// excludes all already-applied expiry records even when later files share the
/// same timestamp.
pub(super) fn synthetic_expiry_event(block: u64, timestamp_ns: i64) -> DecodedEvent {
    DecodedEvent {
        block_number: block,
        transaction_index: i64::MAX as u64,
        log_index: i64::MAX as u64,
        timestamp_ns,
        received_timestamp_ns: timestamp_ns,
        transaction_hash: [0; 32],
        block_hash: None,
        payload: RawPayload::OrderBatchCompleted(OrderBatchCompleted { gas_left: 0 }),
    }
}
