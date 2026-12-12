//! REST depth snapshots that seed a Based diff-depth book: perpetual
//! `/fapi/v1/depth` (and spot `/api/v3/depth`).

use super::{VENUE, levels_from_ws};
use crate::level_events::Level;
use anyhow::{Context, Result, bail};
use monte_venues::based::Category;
use serde::Deserialize;
use tokio::time::Duration;

/// Atlas's order book snapshot holds at most 500 levels per side (`docs.based.trade/differences`).
pub(super) const DEFAULT_SNAPSHOT_LIMIT: u16 = 500;
/// First retry after a failed or unbridged snapshot; doubles up to [`MAX_RETRY_DELAY`].
pub(super) const FIRST_RETRY_DELAY: Duration = Duration::from_millis(500);
pub(super) const MAX_RETRY_DELAY: Duration = Duration::from_secs(30);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

pub(super) struct DepthSnapshot {
    pub last_update_id: i64,
    pub event_time_ms: Option<i64>,
    pub transaction_time_ms: Option<i64>,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
}

#[derive(Deserialize)]
struct RestDepth {
    #[serde(rename = "lastUpdateId")]
    last_update_id: i64,
    #[serde(rename = "E", default)]
    event_time_ms: Option<i64>,
    #[serde(rename = "T", default)]
    transaction_time_ms: Option<i64>,
    bids: Vec<[String; 2]>,
    asks: Vec<[String; 2]>,
}

pub(super) fn http_client() -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .timeout(REQUEST_TIMEOUT)
        .build()
        .context("failed to build Based REST client")
}

pub(super) async fn fetch(
    client: &reqwest::Client,
    base_url: &str,
    category: Category,
    symbol: &str,
    limit: u16,
) -> Result<DepthSnapshot> {
    let path = match category {
        Category::Spot => "api/v3/depth",
        Category::Perp => "fapi/v1/depth",
    };
    let url = format!("{}/{path}", base_url.trim_end_matches('/'));
    let response = client
        .get(&url)
        .query(&[("symbol", symbol), ("limit", &limit.to_string())])
        .send()
        .await
        .with_context(|| format!("failed to request {url} for {symbol}"))?;
    let status = response.status();
    let body = response
        .text()
        .await
        .with_context(|| format!("failed to read {url} for {symbol}"))?;
    if !status.is_success() {
        bail!("{VENUE} depth snapshot for {symbol} failed with {status}: {body}");
    }
    parse(&body).with_context(|| format!("bad {VENUE} depth snapshot for {symbol}"))
}

fn parse(body: &str) -> Result<DepthSnapshot> {
    let depth: RestDepth = serde_json::from_str(body)?;
    Ok(DepthSnapshot {
        last_update_id: depth.last_update_id,
        event_time_ms: depth.event_time_ms,
        transaction_time_ms: depth.transaction_time_ms,
        bids: levels_from_ws(depth.bids, "snapshot bid")?,
        asks: levels_from_ws(depth.asks, "snapshot ask")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_based_depth_snapshot() {
        let snap = parse(
            r#"{"lastUpdateId":1150091219,"E":1796888476564,"T":1796888476389,"bids":[["48524.0000000000","0.31221000"]],"asks":[["48528.0000000000","3.63952000"]]}"#,
        )
        .unwrap();
        assert_eq!(snap.last_update_id, 1_150_091_219);
        assert_eq!(snap.event_time_ms, Some(1_796_888_476_564));
        assert_eq!(snap.transaction_time_ms, Some(1_796_888_476_389));
        assert_eq!(
            snap.bids,
            vec![Level {
                price: 48524.0,
                size: 0.31221
            }]
        );
        assert_eq!(
            snap.asks,
            vec![Level {
                price: 48528.0,
                size: 3.63952
            }]
        );
    }
}
