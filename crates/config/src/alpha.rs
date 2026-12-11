//! Optional bounded, signed log-return valuation overlay. Disabled by default.
use monte_core::{InstrumentId, Timestamp};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AlphaConfig {
    pub version: u64,
    pub enabled: bool,
    pub gain: f64,
    pub max_bps: f64,
    pub base_fraction: f64,
}
impl AlphaConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.version == 0
            || !self.gain.is_finite()
            || !(0.0..=1.0).contains(&self.gain)
            || !self.max_bps.is_finite()
            || !(0.0..=1.0).contains(&self.max_bps)
            || !self.base_fraction.is_finite()
            || !(0.0..=0.25).contains(&self.base_fraction)
        {
            return Err("alpha requires version>0, finite gain in[0,1], max_bps in[0,1], base_fraction in[0,0.25]".into());
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AlphaAsset {
    pub total_log_return: Option<f64>,
    pub anchor_price: Option<f64>,
    pub anchor_open_ns: Option<Timestamp>,
    pub anchor_observed_ns: Timestamp,
    pub off_reason: Option<String>,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AlphaSnapshot {
    pub network: String,
    pub topic_id: u64,
    pub nonce: u64,
    pub publication_height: u64,
    pub publication_hash: String,
    pub nonce_time_ns: Timestamp,
    pub publication_time_ns: Timestamp,
    pub received_ns: Timestamp,
    pub target_start_ns: Timestamp,
    pub expires_ns: Timestamp,
    pub anchor_source: String,
    pub assets: BTreeMap<InstrumentId, AlphaAsset>,
}
impl AlphaSnapshot {
    pub fn validate(&self) -> Result<(), String> {
        const MINUTE: u64 = 60_000_000_000;
        if self.network != "allora-testnet-1"
            || self.topic_id != 90
            || self.nonce == 0
            || self.publication_height <= self.nonce
            || self.publication_hash.len() != 64
            || !self.publication_hash.bytes().all(|c| c.is_ascii_hexdigit())
            || self.nonce_time_ns == 0
            || self.target_start_ns != self.nonce_time_ns / MINUTE * MINUTE
            || self.expires_ns != self.target_start_ns.saturating_add(3 * MINUTE)
            || self.publication_time_ns < self.nonce_time_ns
            || self.received_ns < self.publication_time_ns
            || self.assets.len() > 128
            || self.anchor_source != "atlas_hl_1min_completed_close"
        {
            return Err("invalid Topic90 publication/target/anchor envelope".into());
        }
        Ok(())
    }
}
