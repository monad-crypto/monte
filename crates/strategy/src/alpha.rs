//! Causal Topic90 overlay; accounting/risk marks and inventory pressure are untouched.
use crate::portfolio::PortfolioPolicy;
use monte_config::{AlphaConfig, AlphaSnapshot};
use monte_core::InstrumentId;
use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Clone, Debug, Serialize)]
pub struct AlphaDiagnostics {
    pub reason: String,
    pub version: Option<u64>,
    pub nonce: Option<u64>,
    pub publication_height: Option<u64>,
    pub received_ns: Option<u64>,
    pub source_health_ns: Option<u64>,
    pub expires_ns: Option<u64>,
    pub total_log_return: Option<f64>,
    pub residual_log_return: Option<f64>,
    pub cap_bps: f64,
    pub applied_bps: f64,
}
impl PortfolioPolicy {
    /// A quiet market must still remove expired alpha at the native clock edge.
    pub fn alpha_clock_transition(&mut self) -> bool {
        let active = self.config.alpha.as_ref().is_some_and(|c| c.enabled)
            && self.alpha_source_health.is_some_and(|(stamp, healthy)| {
                healthy && stamp <= self.now && self.now - stamp <= 15_000_000_000
            })
            && self.alpha_snapshot.as_ref().is_some_and(|s| {
                self.now >= s.received_ns
                    && self.now < s.expires_ns
                    && s.assets.values().any(|a| {
                        a.off_reason.is_none()
                            && a.anchor_price.is_some_and(|p| p.is_finite() && p > 0.)
                            && a.total_log_return.is_some_and(|r| r.is_finite())
                            && a.anchor_open_ns == s.target_start_ns.checked_sub(60_000_000_000)
                            && a.anchor_observed_ns >= s.received_ns
                            && a.anchor_observed_ns <= self.now
                    })
            });
        let changed = active != self.alpha_last_clock_active;
        self.alpha_last_clock_active = active;
        changed
    }
    pub fn update_alpha_config(&mut self, config: AlphaConfig) -> Result<(), String> {
        config.validate()?;
        if self.config.continuous.is_none() {
            return Err("alpha requires continuous quote policy".into());
        }
        if self
            .config
            .alpha
            .as_ref()
            .is_some_and(|p| config.version <= p.version)
        {
            return Err("alpha policy version must increase".into());
        }
        self.config.alpha = Some(config);
        self.alpha_policy_updated_at = Some(self.now);
        self.alpha_revision = self.alpha_revision.saturating_add(1);
        Ok(())
    }
    pub fn update_alpha_source_health(
        &mut self,
        received_ns: u64,
        healthy: bool,
    ) -> Result<(), String> {
        if received_ns > self.now.saturating_add(2_000_000_000)
            || self
                .alpha_source_health
                .is_some_and(|(old, _)| received_ns <= old)
        {
            return Err("future or reordered alpha source health".into());
        }
        self.alpha_source_health = Some((received_ns, healthy));
        Ok(())
    }
    pub fn update_alpha_snapshot(&mut self, snapshot: AlphaSnapshot) -> Result<(), String> {
        snapshot.validate()?;
        if self.alpha_snapshot.as_ref().is_some_and(|old| {
            snapshot.nonce <= old.nonce || snapshot.publication_height <= old.publication_height
        }) {
            return Err("duplicate or reordered alpha publication".into());
        }
        if snapshot.received_ns > self.now.saturating_add(2_000_000_000) {
            return Err("future alpha receipt".into());
        }
        self.alpha_snapshot = Some(snapshot);
        self.alpha_revision = self.alpha_revision.saturating_add(1);
        Ok(())
    }
    pub fn alpha_diagnostics(
        &self,
        instrument: &InstrumentId,
        tick: f64,
        positions: &BTreeMap<InstrumentId, f64>,
    ) -> AlphaDiagnostics {
        let snapshot = self.alpha_snapshot.as_ref();
        let mut d = AlphaDiagnostics {
            reason: "disabled".into(),
            version: self.config.alpha.as_ref().map(|c| c.version),
            nonce: snapshot.map(|s| s.nonce),
            publication_height: snapshot.map(|s| s.publication_height),
            received_ns: snapshot.map(|s| s.received_ns),
            source_health_ns: self.alpha_source_health.map(|(stamp, _)| stamp),
            expires_ns: snapshot.map(|s| s.expires_ns),
            total_log_return: None,
            residual_log_return: None,
            cap_bps: 0.0,
            applied_bps: 0.0,
        };
        let Some(config) = self.config.alpha.as_ref().filter(|c| c.enabled) else {
            return d;
        };
        if !self.alpha_source_health.is_some_and(|(stamp, healthy)| {
            healthy && stamp <= self.now && self.now - stamp <= 15_000_000_000
        }) {
            d.reason = "source health unavailable or stale (15s lease)".into();
            return d;
        }
        let Some(snapshot) = snapshot else {
            d.reason = "awaiting verified publication".into();
            return d;
        };
        if self.now < snapshot.received_ns || self.now >= snapshot.expires_ns {
            d.reason = "not yet available or target expired".into();
            return d;
        }
        let Some(asset) = snapshot.assets.get(instrument) else {
            d.reason = "asset absent".into();
            return d;
        };
        if let Some(reason) = &asset.off_reason {
            d.reason = reason.clone();
            return d;
        }
        let Some(anchor) = asset.anchor_price.filter(|p| p.is_finite() && *p > 0.0) else {
            d.reason = "unverified anchor".into();
            return d;
        };
        let Some(total_return) = asset.total_log_return.filter(|r| r.is_finite()) else {
            d.reason = "missing or invalid forecast".into();
            return d;
        };
        if !self.histories.contains_key(instrument)
            || asset.anchor_open_ns != snapshot.target_start_ns.checked_sub(60_000_000_000)
            || asset.anchor_observed_ns < snapshot.received_ns
            || asset.anchor_observed_ns > self.now
        {
            d.reason = "invalid asset or anchor timing".into();
            return d;
        }
        let Some(mid) = self
            .marks
            .get(instrument)
            .copied()
            .filter(|p| p.is_finite() && *p > 0.0)
        else {
            d.reason = "invalid midpoint".into();
            return d;
        };
        let Some(quote) = self.continuous_diagnostics(instrument, tick, positions) else {
            d.reason = "invalid discretionary range".into();
            return d;
        };
        let residual = total_return - libm::log(mid / anchor);
        let raw = config.gain * 10_000.0 * residual;
        if !raw.is_finite() {
            d.reason = "nonfinite residual".into();
            return d;
        }
        d.total_log_return = Some(total_return);
        d.residual_log_return = Some(residual);
        d.cap_bps = config.max_bps.min(config.base_fraction * quote.base_bps);
        d.applied_bps = raw.clamp(-d.cap_bps, d.cap_bps);
        d.reason = "active".into();
        d
    }
    pub fn alpha_fair_value(
        &self,
        instrument: &InstrumentId,
        tick: f64,
        positions: &BTreeMap<InstrumentId, f64>,
        fair: f64,
    ) -> f64 {
        fair * libm::exp(
            self.alpha_diagnostics(instrument, tick, positions)
                .applied_bps
                / 10_000.0,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_config::{AlphaAsset, PortfolioPolicyConfig};
    const T: u64 = 1_800_000_000_000;
    fn policy() -> PortfolioPolicy {
        let config:PortfolioPolicyConfig=serde_json::from_value(serde_json::json!({
            "gross_budget_usd":10000.,"net_limit_usd":2000.,"asset_limit_usd":5000.,
            "lookback_seconds":1.,"horizon_seconds":1.,"range_multiplier":0.,
            "target_ticks":5.,"min_ticks":2.,"band_half_ticks":2.,"net_pressure_ticks":10.,
            "asset_pressure_ticks":2.,"maker_fee_bps":1.5,"max_feed_age_seconds":2.,
            "continuous":{"version":1,"base_bps":0.5,"net_gain":8.,"gross_gain":3.,"pressure_limit":4.,"band_fraction":0.4}})).unwrap();
        let mut p = PortfolioPolicy::new(config, std::iter::once("A".into())).unwrap();
        p.update_midpoints(T, true, |_| Some(100.));
        p.update_midpoints(T + 50_000_000_000, true, |_| Some(100.));
        p.observe_book_packet(&"A".into(), p.now);
        p.update_alpha_source_health(p.now, true).unwrap();
        p.update_alpha_config(AlphaConfig {
            version: 1,
            enabled: true,
            gain: 0.1,
            max_bps: 1.,
            base_fraction: 0.25,
        })
        .unwrap();
        p
    }
    fn snapshot(r: f64) -> AlphaSnapshot {
        AlphaSnapshot {
            network: "allora-testnet-1".into(),
            topic_id: 90,
            nonce: 100,
            publication_height: 106,
            publication_hash: "A".repeat(64),
            nonce_time_ns: T + 20_000_000_000,
            publication_time_ns: T + 40_000_000_000,
            received_ns: T + 48_000_000_000,
            target_start_ns: T,
            expires_ns: T + 180_000_000_000,
            anchor_source: "atlas_hl_1min_completed_close".into(),
            assets: BTreeMap::from([(
                "A".into(),
                AlphaAsset {
                    total_log_return: Some(r),
                    anchor_price: Some(100.),
                    anchor_open_ns: Some(T - 60_000_000_000),
                    anchor_observed_ns: T + 49_000_000_000,
                    off_reason: None,
                },
            )]),
        }
    }
    #[test]
    fn residual_sign_cap_once_and_inventory_policy_unchanged() {
        let mut p = policy();
        let positions = BTreeMap::from([("A".into(), 5.)]);
        let before = p
            .continuous_diagnostics(&"A".into(), 0.001, &positions)
            .unwrap();
        p.update_alpha_snapshot(snapshot(0.001)).unwrap();
        let d = p.alpha_diagnostics(&"A".into(), 0.001, &positions);
        assert_eq!(d.applied_bps, 0.125);
        assert_eq!(d.cap_bps, 0.125);
        let after = p
            .continuous_diagnostics(&"A".into(), 0.001, &positions)
            .unwrap();
        assert_eq!(before.pressure, after.pressure);
        assert_eq!(before.bid_bps, after.bid_bps);
        let fair = p.alpha_fair_value(&"A".into(), 0.001, &positions, 100.);
        assert!((libm::log(fair / 100.) * 10000. - 0.125).abs() < 1e-10);
        p.marks.insert("A".into(), 100. * libm::exp(0.002));
        assert_eq!(
            p.alpha_diagnostics(&"A".into(), 0.001, &positions)
                .applied_bps,
            -0.125
        );
    }
    #[test]
    fn quiet_clock_forces_expiry_and_lease_transitions_once() {
        let mut p = policy();
        assert!(!p.alpha_clock_transition());
        p.update_alpha_snapshot(snapshot(0.001)).unwrap();
        assert!(p.alpha_clock_transition());
        assert!(!p.alpha_clock_transition());
        p.now += 16_000_000_000;
        assert!(p.alpha_clock_transition());
        assert!(!p.alpha_clock_transition());
        p.update_alpha_source_health(p.now, true).unwrap();
        assert!(p.alpha_clock_transition());
        p.now = T + 180_000_000_000;
        p.update_alpha_source_health(p.now, true).unwrap();
        assert!(p.alpha_clock_transition());
        assert!(!p.alpha_clock_transition());
        assert_eq!(
            p.alpha_diagnostics(&"A".into(), 0.001, &BTreeMap::new())
                .applied_bps,
            0.
        );
    }
    #[test]
    fn positive_overlay_keeps_hyperliquid_significant_digit_grid_valid() {
        let mut p = policy();
        let native: InstrumentId = "HYPERLIQUID.AUSDCP".into();
        let other: InstrumentId = "B".into();
        let mid = 9978.1;
        let history = p.histories.remove(&"A".into()).unwrap();
        p.histories.insert(native.clone(), history);
        p.histories.insert(other.clone(), Default::default());
        p.marks.remove(&"A".into());
        p.update_midpoints(T + 50_000_000_000, true, |i| {
            Some(if i == &native { mid } else { 100. })
        });
        p.update_midpoints(T + 52_000_000_000, true, |i| {
            Some(if i == &native { mid } else { 100. })
        });
        p.observe_book_packet(&native, p.now);
        p.observe_book_packet(&other, p.now);
        p.config.continuous.as_mut().unwrap().base_bps = 4.;
        let mut s = snapshot(0.001);
        let mut asset = s.assets.remove(&"A".into()).unwrap();
        asset.anchor_price = Some(mid);
        s.assets.insert(native.clone(), asset);
        p.update_alpha_snapshot(s).unwrap();
        let positions = BTreeMap::from([(native.clone(), 5000. / mid), (other, -30.)]);
        let fair = p.alpha_fair_value(&native, 0.1, &positions, mid * 1.002);
        let (tick, q) = p.quote_with_fair_values(
            &native,
            0.1,
            monte_actors::OrderSizeRules {
                size_units: Some(100.),
                ..Default::default()
            },
            &positions,
            Some(fair),
            Some(fair),
        );
        assert!(q.valid);
        assert_eq!(
            tick, 1.0,
            "positive alpha crosses the10000price threshold; fractional integer prices would be invalid"
        );
        let mut disabled = p.config.alpha.clone().unwrap();
        disabled.version = 2;
        disabled.enabled = false;
        p.update_alpha_config(disabled).unwrap();
        let (baseline_tick, _) = p.quote_with_fair_values(
            &native,
            0.1,
            monte_actors::OrderSizeRules {
                size_units: Some(100.),
                ..Default::default()
            },
            &positions,
            Some(mid * 1.002),
            Some(mid * 1.002),
        );
        assert_eq!(
            baseline_tick, 0.1,
            "alpha-off retains the original venue-grid behavior"
        );
    }

    #[test]
    fn overlay_is_price_and_tick_scale_invariant() {
        let mut a = policy();
        let mut b = policy();
        let mut sa = snapshot(0.0001);
        let mut sb = sa.clone();
        b.marks.values_mut().for_each(|p| *p *= 1000.);
        b.histories
            .values_mut()
            .for_each(|h| h.iter_mut().for_each(|(_, p)| *p *= 1000.));
        sb.assets
            .values_mut()
            .for_each(|v| v.anchor_price = v.anchor_price.map(|p| p * 1000.));
        a.update_alpha_snapshot(sa.clone()).unwrap();
        b.update_alpha_snapshot(sb).unwrap();
        let flat = BTreeMap::new();
        let da = a.alpha_diagnostics(&"A".into(), 0.001, &flat);
        let db = b.alpha_diagnostics(&"A".into(), 1., &flat);
        assert_eq!(da.applied_bps, db.applied_bps);
        assert_eq!(da.cap_bps, db.cap_bps);
        sa.assets.get_mut(&"A".into()).unwrap().total_log_return = None;
        let mut missing = policy();
        missing.update_alpha_snapshot(sa).unwrap();
        assert_eq!(
            missing
                .alpha_diagnostics(&"A".into(), 0.001, &flat)
                .applied_bps,
            0.
        );
    }
    #[test]
    fn dead_source_lease_is_zero_before_target_expiry() {
        let mut p = policy();
        p.update_alpha_snapshot(snapshot(0.001)).unwrap();
        p.now += 16_000_000_000;
        assert_eq!(
            p.alpha_diagnostics(&"A".into(), 0.001, &BTreeMap::new())
                .applied_bps,
            0.
        );
        p.update_alpha_source_health(p.now, true).unwrap();
        assert!(
            p.alpha_diagnostics(&"A".into(), 0.001, &BTreeMap::new())
                .applied_bps
                > 0.
        );
    }
    #[test]
    fn expiry_missing_bad_anchor_and_nonfinite_asset_are_zero() {
        for mutate in 0..5 {
            let mut p = policy();
            let mut s = snapshot(0.001);
            let a = s.assets.get_mut(&"A".into()).unwrap();
            match mutate {
                0 => a.anchor_price = None,
                1 => a.anchor_open_ns = Some(T),
                2 => a.anchor_observed_ns = p.now + 1,
                3 => a.total_log_return = Some(f64::NAN),
                _ => {
                    p.now = s.expires_ns;
                    p.update_alpha_source_health(p.now, true).unwrap();
                }
            }
            p.update_alpha_snapshot(s).unwrap();
            assert_eq!(
                p.alpha_diagnostics(&"A".into(), 0.001, &BTreeMap::new())
                    .applied_bps,
                0.
            );
        }
    }
    #[test]
    fn duplicate_future_and_invalid_config_reject_atomically_hot_disable_preserves_marks() {
        let mut p = policy();
        let s = snapshot(0.001);
        p.update_alpha_snapshot(s.clone()).unwrap();
        assert!(p.update_alpha_snapshot(s.clone()).is_err());
        assert_eq!(p.alpha_revision, 2);
        let mut future = s;
        future.nonce += 36;
        future.publication_height += 36;
        future.received_ns = p.now + 3_000_000_000;
        assert!(p.update_alpha_snapshot(future).is_err());
        let mut config = p.config.alpha.clone().unwrap();
        config.version += 1;
        config.gain = f64::NAN;
        assert!(p.update_alpha_config(config).is_err());
        assert_eq!(p.config.alpha.as_ref().unwrap().version, 1);
        let marks = p.marks.clone();
        let mut config = p.config.alpha.clone().unwrap();
        config.version += 1;
        config.enabled = false;
        p.update_alpha_config(config).unwrap();
        assert_eq!(p.marks, marks);
        assert_eq!(
            p.alpha_diagnostics(&"A".into(), 0.001, &BTreeMap::new())
                .applied_bps,
            0.
        );
    }
    #[test]
    fn alpha_adjusted_targets_and_bands_keep_midpoint_fee_floor() {
        let mut p = policy();
        p.update_alpha_snapshot(snapshot(0.001)).unwrap();
        let positions = BTreeMap::new();
        let fair = p.alpha_fair_value(&"A".into(), 0.001, &positions, 100.2);
        let (tick, q) = p.quote_with_fair_values(
            &"A".into(),
            0.001,
            monte_actors::OrderSizeRules::default(),
            &positions,
            Some(fair),
            Some(fair),
        );
        assert!(q.valid);
        let edge = 0.016;
        assert!(fair - q.bid_target_ticks * tick <= 100. - edge + 1e-10);
        assert!(fair - q.bid_inner_ticks * tick <= 100. - edge + 1e-10);
        assert!(fair + q.ask_target_ticks * tick >= 100. + edge - 1e-10);
    }
}
