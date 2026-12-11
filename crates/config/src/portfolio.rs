#[path = "alpha.rs"]
mod alpha;
pub use alpha::{AlphaAsset, AlphaConfig, AlphaSnapshot};
// Optional experimental dollar portfolio policy. No defaults silently enable it.
use serde::{Deserialize, Serialize};

/// Optional experimental bps policy; absence preserves the original tick policy.
#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ContinuousQuoteConfig {
    pub version: u64,
    pub base_bps: f64,
    pub net_gain: f64,
    pub gross_gain: f64,
    pub pressure_limit: f64,
    pub band_fraction: f64,
}

impl ContinuousQuoteConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.version == 0
            || [
                self.base_bps,
                self.net_gain,
                self.gross_gain,
                self.pressure_limit,
                self.band_fraction,
            ]
            .iter()
            .any(|v| !v.is_finite() || *v <= 0.0)
            || self.net_gain <= self.gross_gain
            || self.net_gain > 100.0
            || self.base_bps > 100.0
            || self.pressure_limit > 4.0
            || self.band_fraction >= 1.0
        {
            return Err("continuous quote policy requires version>0, finite positive values, 100>=net_gain>gross_gain, base_bps<=100, pressure_limit<=4, band_fraction<1".into());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortfolioPolicyConfig {
    #[serde(default)]
    pub alpha: Option<crate::AlphaConfig>,
    #[serde(default)]
    pub continuous: Option<ContinuousQuoteConfig>,
    #[serde(default)]
    pub reference_diagnostics: std::collections::BTreeMap<
        monte_core::InstrumentId,
        std::collections::BTreeMap<String, monte_core::SignalId>,
    >,
    pub gross_budget_usd: f64,
    pub net_limit_usd: f64,
    pub asset_limit_usd: f64,
    pub lookback_seconds: f64,
    pub horizon_seconds: f64,
    pub range_multiplier: f64,
    pub target_ticks: f64,
    pub min_ticks: f64,
    pub band_half_ticks: f64,
    pub net_pressure_ticks: f64,
    pub asset_pressure_ticks: f64,
    pub maker_fee_bps: f64,
    pub max_feed_age_seconds: f64,
}

impl PortfolioPolicyConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.alpha.is_some() && self.continuous.is_none() { return Err("alpha requires continuous quote policy".into()); }
        if let Some(alpha) = &self.alpha { alpha.validate()?; }
        if let Some(policy) = &self.continuous {
            policy.validate()?;
        }
        let positive = [
            self.gross_budget_usd,
            self.net_limit_usd,
            self.asset_limit_usd,
            self.lookback_seconds,
            self.horizon_seconds,
            self.target_ticks,
            self.min_ticks,
            self.band_half_ticks,
            self.max_feed_age_seconds,
        ];
        let nonnegative = [
            self.range_multiplier,
            self.net_pressure_ticks,
            self.asset_pressure_ticks,
            self.maker_fee_bps,
        ];
        if positive.iter().any(|v| !v.is_finite() || *v <= 0.0)
            || nonnegative.iter().any(|v| !v.is_finite() || *v < 0.0)
        {
            return Err(
                "portfolio policy values must be finite and positive (weights/fees may be zero)"
                    .into(),
            );
        }
        if self.min_ticks < 2.0
            || self.target_ticks < self.min_ticks
            || self.lookback_seconds > 3600.0
            || self.horizon_seconds > self.lookback_seconds
            || self.net_limit_usd > self.gross_budget_usd
            || self.asset_limit_usd > self.gross_budget_usd
        {
            return Err("portfolio policy requires >=2 ticks, target>=minimum, horizon<=lookback<=3600s and limits<=gross budget".into());
        }
        Ok(())
    }
}
