//! Bounded one-second native state telemetry for a read-only replay portal.
use monte_core::{Side, Timestamp};
use monte_strategy::StrategyEngine;
use serde_json::json;
use std::{
    fs::File,
    io::{self, BufWriter, Write},
    path::Path,
};

pub(crate) struct PortfolioOutput {
    writer: BufWriter<File>,
    next_ns: Timestamp,
    bytes: usize,
    latest_path: std::path::PathBuf,
    path: std::path::PathBuf,
    segment: usize,
    segment_limit: usize,
    max_segments: usize,
    recovery: Option<(usize, u64, u64, bool)>,
    last_policy_version: Option<u64>,
    last_alpha_revision: u64,
}

impl PortfolioOutput {
    pub(crate) fn create(path: &Path) -> io::Result<Self> {
        Ok(Self {
            writer: BufWriter::new(File::create(path)?),
            next_ns: 0,
            bytes: 0,
            latest_path: path.with_extension("latest.json"),
            path: path.to_owned(),
            segment: 0,
            segment_limit: 64 * 1024 * 1024,
            max_segments: 16,
            recovery: None,
            last_policy_version: None,
            last_alpha_revision: 0,
        })
    }
    pub(crate) fn with_max_segments(mut self, max_segments: usize) -> io::Result<Self> {
        if !(1..=1024).contains(&max_segments) {
            return Err(io::Error::other(
                "telemetry_max_segments must be between 1 and 1024",
            ));
        }
        self.max_segments = max_segments;
        Ok(self)
    }
    pub(crate) fn set_recovery(
        &mut self,
        waiting: usize,
        discarded: u64,
        episodes: u64,
        draining: bool,
    ) {
        if self
            .recovery
            .is_none_or(|old| old.0 != waiting || old.2 != episodes || old.3 != draining)
        {
            self.force_next_sample();
        }
        self.recovery = Some((waiting, discarded, episodes, draining));
    }
    pub(crate) fn force_next_sample(&mut self) {
        self.next_ns = 0;
    }
    pub(crate) fn write(
        &mut self,
        timestamp: Timestamp,
        engine: &StrategyEngine,
        fees: f64,
        fills: usize,
        cancels: usize,
    ) -> io::Result<()> {
        let policy = engine
            .strategy
            .portfolio_policy
            .as_ref()
            .ok_or_else(|| io::Error::other("portfolio telemetry requires portfolio policy"))?;
        let version = policy.config.continuous.as_ref().map(|p| p.version);
        let alpha_changed=policy.alpha_revision!=self.last_alpha_revision;
        // Every accepted version is synchronously retained, even when several
        // controls arrive inside one ordinary one-second sample interval.
        if timestamp < self.next_ns && version == self.last_policy_version && policy.alpha_revision == self.last_alpha_revision {
            return Ok(());
        }
        self.last_policy_version = version;
        self.last_alpha_revision = policy.alpha_revision;
        self.next_ns = timestamp.saturating_add(1_000_000_000);
        let positions = engine.strategy.positions_by_instrument();
        let exposure = policy.exposure(positions, &engine.order_manager);
        let pnl_marks = engine
            .pnl_mark_values()
            .unwrap_or_else(|| policy.marks.clone());
        let pnl = engine.strategy.state.quote_pnl
            + positions
                .iter()
                .map(|(i, q)| q * pnl_marks.get(i).copied().unwrap_or(0.0))
                .sum::<f64>();
        let markets: Vec<_> = engine.strategy.actors().iter().map(|slot| {
            let position = engine.strategy.position_for_instrument(&slot.instrument);
            let fv = engine.market_data.signal_snapshot(&slot.valuation)
                .filter(|s| s.is_valid).and_then(|s| s.value.as_f64());
            let side_fair = |id: &Option<monte_core::SignalId>| match id {
                Some(id) => engine.market_data.signal_snapshot(id).filter(|s|s.is_valid).and_then(|s|s.value.as_f64()),
                None => fv,
            };
            let alpha = policy.alpha_diagnostics(&slot.instrument,slot.tick_size,positions);
            let adjust=|fair|policy.alpha_fair_value(&slot.instrument,slot.tick_size,positions,fair);
            let bid_fv=side_fair(&slot.bid_valuation).map(adjust);
            let ask_fv=side_fair(&slot.ask_valuation).map(adjust);
            let effective_fv=fv.map(adjust);
            let (tick, q) = policy.quote_with_fair_values(&slot.instrument,slot.tick_size,slot.order_rules,positions,bid_fv,ask_fv);
            let mid=policy.marks.get(&slot.instrument).copied();
            let bid_target=bid_fv.map(|fair|fair-q.bid_target_ticks*tick);
            let ask_target=ask_fv.map(|fair|fair+q.ask_target_ticks*tick);
            let price = |side| engine.order_manager.orders().values()
                .find(|o| o.is_open() && o.instrument == slot.instrument && o.side == side).map(|o|o.price);
            let references: std::collections::BTreeMap<_,_> = policy.config.reference_diagnostics.get(&slot.instrument).into_iter().flat_map(|m|m.iter()).map(|(key,id)| (key,engine.market_data.signal_snapshot(id).filter(|s|s.is_valid).and_then(|s|s.value.as_f64()))).collect();
            let valid = q.valid && engine.market_data.feed_is_valid(&slot.instrument) && fv.is_some();
            let pressure = policy.continuous_diagnostics(&slot.instrument, tick, positions);
            json!({"instrument":slot.instrument.as_str(),"fair_value":effective_fv,"reference_fair_value":fv,"alpha":alpha,"position":position,
                "pnl_mark_price":pnl_marks.get(&slot.instrument).copied(),
                "midpoint":policy.marks.get(&slot.instrument).copied(),
                "fair_offset_bps":fv.zip(policy.marks.get(&slot.instrument)).map(|(fair,mid)|(fair/mid-1.0)*10_000.0),
                "position_usd":position * policy.marks.get(&slot.instrument).copied().unwrap_or(0.0),
                "valid":valid,"reason":if valid{"valid · portfolio pressure + causal range"}else if !q.valid && policy.ready(){"invalid quote distance; quoting canceled"}else{"warming up / stale or invalid feed"},
                "quantity":q.quantity,"tick_size":tick,"references":references,
                "quote_control":pressure.map(|d|json!({"net_pressure":d.net_pressure,
                    "asset_pressure":d.asset_pressure,"pressure":d.pressure,
                    "minimum_bps":d.minimum_bps,"adaptive_base_bps":d.base_bps,
                    "bid_distance_bps":d.bid_bps,"ask_distance_bps":d.ask_bps})),
                "bid":{"price":price(Side::Buy),"target_price":bid_target,"midpoint_distance_bps":bid_target.zip(mid).map(|(p,m)|(m-p)/m*10_000.0),"target_ticks":q.bid_target_ticks,"inner_ticks":q.bid_inner_ticks,"outer_ticks":q.bid_outer_ticks},
                "ask":{"price":price(Side::Sell),"target_price":ask_target,"midpoint_distance_bps":ask_target.zip(mid).map(|(p,m)|(p-m)/m*10_000.0),"target_ticks":q.ask_target_ticks,"inner_ticks":q.ask_inner_ticks,"outer_ticks":q.ask_outer_ticks}})
        }).collect();
        let open_orders: Vec<_> = engine.order_manager.orders().values().filter(|o|o.is_open()).map(|o|json!({
            "id":o.internal_order_id.as_str(),"instrument":o.instrument.as_str(),"side":format!("{:?}",o.side),
            "price":o.price,"remaining_quantity":o.remaining_quantity,"status":format!("{:?}",o.status),"post_only":o.post_only})).collect();
        let feed_health:Vec<_>=engine.market_data.feeds.keys().map(|i|json!({"instrument":i.as_str(),"valid":engine.market_data.feed_is_valid(i),"stale":engine.market_data.feed_is_stale(i),"gapped":engine.market_data.feed_is_gapped(i),"crossed":engine.market_data.feed_is_crossed(i)})).collect();
        let row = json!({"market_time_ns":timestamp,"pnl_after_fees":pnl,"fees_paid":fees,
            "alpha_policy_updated_at":policy.alpha_policy_updated_at,"alpha_policy":policy.config.alpha,"alpha_revision":policy.alpha_revision,
            "alpha_snapshot":policy.alpha_snapshot,
            "quote_policy":policy.config.continuous,"quote_policy_updated_at":policy.policy_updated_at,
            "net_exposure":exposure.net,"gross_exposure":exposure.gross,
            "reserved_net":exposure.reserved_net,"reserved_gross":exposure.reserved_gross,
            "high_water_mark":engine.strategy.state.high_water_mark,
            "drawdown":(engine.strategy.state.high_water_mark-pnl).max(0.0),
            "fill_count":fills,"cancel_count":cancels,"open_order_count":open_orders.len(),
            "open_orders":open_orders,"markets":markets,"feed_health":feed_health,"risk_rejections":policy.rejected_orders,
            "data_recovery":self.recovery.map(|(waiting,discarded,episodes,draining)|json!({"awaiting_snapshots":waiting,"discarded_envelopes":discarded,"episodes":episodes,"draining_backlog":draining})),
            "risk_reason":policy.last_gate_reason,"strategy_mode":format!("{:?}",engine.strategy.state.mode)});
        let mut bytes = serde_json::to_vec(&row)?;
        bytes.push(b'\n');
        self.write_bytes(&bytes)?;
        if alpha_changed { self.writer.get_ref().sync_data()?; }
        Ok(())
    }

    fn write_bytes(&mut self, bytes: &[u8]) -> io::Result<()> {
        if bytes.len() > self.segment_limit {
            return Err(io::Error::other(
                "portfolio telemetry row exceeds segment limit",
            ));
        }
        if self.bytes + bytes.len() > self.segment_limit {
            let segment = self.segment + 1;
            if segment >= self.max_segments {
                return Err(io::Error::other(
                    "portfolio telemetry reaches bounded session segment cap",
                ));
            }
            self.writer.flush()?;
            let stem = self.path.file_stem().unwrap().to_string_lossy();
            let path = self
                .path
                .with_file_name(format!("{stem}.{segment:04}.jsonl"));
            let file = File::options().write(true).create_new(true).open(path)?;
            self.writer = BufWriter::new(file);
            self.segment = segment;
            self.bytes = 0;
        }
        self.writer.write_all(bytes)?;
        self.writer.flush()?;
        self.bytes += bytes.len();
        let temporary = self.latest_path.with_extension("tmp");
        std::fs::write(&temporary, bytes)?;
        std::fs::rename(temporary, &self.latest_path)
    }
    pub(crate) fn flush(&mut self) -> io::Result<()> {
        self.writer.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rotation_preserves_rows_and_latest_and_stops_at_total_cap() {
        let root =
            std::env::temp_dir().join(format!("monte-telemetry-rotation-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join("session-portfolio.jsonl");
        let mut output = PortfolioOutput::create(&path)
            .unwrap()
            .with_max_segments(2)
            .unwrap();
        output.segment_limit = 4;
        for row in [b"1\n", b"2\n", b"3\n", b"4\n"] {
            output.write_bytes(row).unwrap();
        }
        assert_eq!(std::fs::read(&path).unwrap(), b"1\n2\n");
        assert_eq!(
            std::fs::read(root.join("session-portfolio.0001.jsonl")).unwrap(),
            b"3\n4\n"
        );
        assert_eq!(std::fs::read(&output.latest_path).unwrap(), b"4\n");
        assert!(
            output
                .write_bytes(b"5\n")
                .unwrap_err()
                .to_string()
                .contains("session segment cap")
        );
        assert!(!root.join("session-portfolio.0002.jsonl").exists());
        drop(output);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn segment_configuration_stays_finite() {
        let path = std::env::temp_dir().join(format!(
            "monte-telemetry-limits-{}.jsonl",
            std::process::id()
        ));
        for limit in [0, 1025, usize::MAX] {
            assert!(
                PortfolioOutput::create(&path)
                    .unwrap()
                    .with_max_segments(limit)
                    .is_err()
            );
        }
        assert!(
            PortfolioOutput::create(&path)
                .unwrap()
                .with_max_segments(1024)
                .is_ok()
        );
        std::fs::remove_file(path).unwrap();
    }
}
