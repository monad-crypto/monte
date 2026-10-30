use crate::config::ViewerConfig;
use crate::state::{SharedState, ViewerStrategy};
use algo_mm_market_data::live_consume::NatsClient;
use anyhow::{Context, Result, anyhow, bail};
use serde_json::Value as JsonValue;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const CONTROL_TIMEOUT: Duration = Duration::from_secs(3);

pub(crate) fn send_strategy_control(
    config: &ViewerConfig,
    shared: &SharedState,
    body: &[u8],
) -> Result<Vec<u8>> {
    let mut value: JsonValue =
        serde_json::from_slice(body).context("strategy control request is not valid JSON")?;
    let object = value
        .as_object_mut()
        .ok_or_else(|| anyhow!("strategy control request must be an object"))?;
    let strategy_id = object
        .remove("strategy_id")
        .and_then(|value| value.as_str().map(ToOwned::to_owned))
        .ok_or_else(|| anyhow!("strategy control request is missing strategy_id"))?;
    if !object.contains_key("command") {
        bail!("strategy control request is missing command");
    }
    let control_subject = shared
        .strategy_control_subject(&strategy_id)
        .unwrap_or_else(|| default_control_subject(&strategy_id));
    let payload = serde_json::to_vec(&value)?;
    let response = request_control(&config.nats_addr, &control_subject, &payload)?;
    apply_control_response_status(shared, &response);
    Ok(response)
}

pub(crate) fn apply_control_response_status(shared: &SharedState, response: &[u8]) {
    let Ok(value) = serde_json::from_slice::<JsonValue>(response) else {
        return;
    };
    let Some(status) = value.get("status").cloned() else {
        return;
    };
    let Ok(strategy) = serde_json::from_value::<ViewerStrategy>(status) else {
        return;
    };
    shared.apply_strategy(strategy);
}

fn request_control(nats_addr: &str, control_subject: &str, payload: &[u8]) -> Result<Vec<u8>> {
    let inbox = format!(
        "_INBOX.live_viewer.{}.{}",
        std::process::id(),
        now_unix_nanos()
    );
    let mut client = NatsClient::connect(
        nats_addr,
        "algo-mm-live-viewer-control",
        std::slice::from_ref(&inbox),
    )?;
    client.publish_with_reply(control_subject, Some(&inbox), payload)?;
    let Some(response) = client
        .next_message_timeout(CONTROL_TIMEOUT)
        .context("strategy control request failed")?
    else {
        bail!("strategy control request timed out");
    };
    Ok(response.payload)
}

fn default_control_subject(strategy_id: &str) -> String {
    format!("strategy.{}.control", subject_token(strategy_id))
}

fn subject_token(value: &str) -> String {
    let mut token = String::new();
    let mut last_was_separator = false;
    for ch in value.chars().flat_map(char::to_lowercase) {
        if ch.is_ascii_alphanumeric() {
            token.push(ch);
            last_was_separator = false;
        } else if !last_was_separator {
            token.push('_');
            last_was_separator = true;
        }
    }
    let token = token.trim_matches('_');
    if token.is_empty() {
        "default".to_owned()
    } else {
        token.to_owned()
    }
}

fn now_unix_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
}
