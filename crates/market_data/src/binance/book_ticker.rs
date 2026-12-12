//! Opt-in Binance `<symbol>@bookTicker` decoding for the `.bbo` live channel.
//!
//! When `BINANCE_RECORD_BOOK_TICKER` is enabled, the Binance recorder
//! subscribes to `<symbol>@bookTicker` alongside its depth and trade streams
//! and publishes each valid top-of-book tick as a 1-level `BookSnapshot` on
//! `md.binance.<instrument_symbol>.bbo`. Nothing here writes to the `default`
//! channel or the Avro archive.

use super::VENUE;
use crate::live_publish::{LiveBookLevel, LiveMarketDataUpdate};
use crate::recorder_common::{WsStr, normalize_symbol, parse_decimal_f64, timestamp_ms_to_ns};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;

/// Live stream channel name for opt-in Binance `@bookTicker` BBO updates.
pub(super) use crate::live_consume::BBO_CHANNEL;

/// Every field Binance Spot and USD-M Futures `@bookTicker` payloads carry.
pub(super) const BOOK_TICKER_FIELDS: &[&str] = &[
    "e", "u", "s", "ps", "b", "B", "a", "A", "T", "E", "st",
];

#[derive(Clone, Debug, PartialEq)]
pub(super) struct BookTickerEvent {
    pub(super) symbol: String,
    pub(super) update_id: i64,
    pub(super) event_timestamp_ns: i64,
    pub(super) bid_price: f64,
    pub(super) bid_qty: f64,
    pub(super) ask_price: f64,
    pub(super) ask_qty: f64,
}

impl BookTickerEvent {
    pub(super) fn to_live_update(&self) -> LiveMarketDataUpdate {
        LiveMarketDataUpdate::BookSnapshot {
            bids: vec![LiveBookLevel::new(self.bid_price, self.bid_qty)],
            asks: vec![LiveBookLevel::new(self.ask_price, self.ask_qty)],
        }
    }
}

#[derive(Deserialize)]
struct WsBookTicker<'a> {
    #[serde(rename = "s", borrow)]
    symbol: WsStr<'a>,
    #[serde(rename = "u")]
    update_id: i64,
    #[serde(rename = "b", borrow)]
    bid_price: WsStr<'a>,
    #[serde(rename = "B", borrow)]
    bid_qty: WsStr<'a>,
    #[serde(rename = "a", borrow)]
    ask_price: WsStr<'a>,
    #[serde(rename = "A", borrow)]
    ask_qty: WsStr<'a>,
    #[serde(rename = "T", default)]
    transaction_time_ms: Option<i64>,
    #[serde(rename = "E", default)]
    event_time_ms: Option<i64>,
}

/// Decode a Binance Spot or USD-M Futures `@bookTicker` payload and validate
/// that both sides have positive finite prices/quantities and do not cross
/// (`bid <= ask`).
pub(super) fn decode_book_ticker(
    data: &str,
    received_timestamp_ns: i64,
) -> Result<BookTickerEvent> {
    let ticker: WsBookTicker<'_> =
        serde_json::from_str(data).context("failed to decode Binance bookTicker message")?;
    let bid_price = parse_decimal_f64(VENUE, &ticker.bid_price, "bookTicker bid price")?;
    let bid_qty = parse_decimal_f64(VENUE, &ticker.bid_qty, "bookTicker bid quantity")?;
    let ask_price = parse_decimal_f64(VENUE, &ticker.ask_price, "bookTicker ask price")?;
    let ask_qty = parse_decimal_f64(VENUE, &ticker.ask_qty, "bookTicker ask quantity")?;
    ensure!(
        bid_price > 0.0,
        "non-positive Binance bookTicker bid price: {bid_price}"
    );
    ensure!(
        bid_qty > 0.0,
        "non-positive Binance bookTicker bid quantity: {bid_qty}"
    );
    ensure!(
        ask_price > 0.0,
        "non-positive Binance bookTicker ask price: {ask_price}"
    );
    ensure!(
        ask_qty > 0.0,
        "non-positive Binance bookTicker ask quantity: {ask_qty}"
    );
    ensure!(
        bid_price <= ask_price,
        "crossed Binance bookTicker quote: bid {bid_price} > ask {ask_price}"
    );
    let event_timestamp_ns = ticker
        .transaction_time_ms
        .or(ticker.event_time_ms)
        .map(|value| timestamp_ms_to_ns(VENUE, value))
        .transpose()?
        .unwrap_or(received_timestamp_ns);
    Ok(BookTickerEvent {
        symbol: normalize_symbol(&ticker.symbol),
        update_id: ticker.update_id,
        event_timestamp_ns,
        bid_price,
        bid_qty,
        ask_price,
        ask_qty,
    })
}

/// Whether `text` is a Binance WebSocket `SUBSCRIBE`/`UNSUBSCRIBE`
/// acknowledgement (`{"result":null,"id":<n>}`).
pub(super) fn is_subscription_ack(text: &str) -> bool {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct WsSubscriptionAck {
        #[allow(dead_code)]
        result: (),
        #[allow(dead_code)]
        id: u64,
    }

    serde_json::from_str::<WsSubscriptionAck>(text).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::binance::unknown_fields;
    use crate::live_consume::parse_market_data_envelope;
    use crate::live_publish::{LiveEnvelopeMeta, encode_envelope_payload};
    use monte_core::InstrumentId;
    use serde_json::value::RawValue;

    #[test]
    fn decodes_spot_and_usdm_book_ticker_payloads() {
        let spot = r#"{"u":400900217,"s":"BTCUSDT","b":"65000.10","B":"1.25","a":"65000.20","A":"2.50"}"#;
        let spot_event = decode_book_ticker(spot, 999_000_000).unwrap();
        assert_eq!(
            spot_event,
            BookTickerEvent {
                symbol: "BTCUSDT".to_owned(),
                update_id: 400_900_217,
                event_timestamp_ns: 999_000_000,
                bid_price: 65_000.10,
                bid_qty: 1.25,
                ask_price: 65_000.20,
                ask_qty: 2.50,
            }
        );

        let usdm = r#"{"e":"bookTicker","u":400900218,"s":"BTCUSDT","ps":"BTCUSDT","b":"65000.10","B":"3.0","a":"65000.10","A":"4.0","T":1700000000123,"E":1700000000125,"st":1}"#;
        let usdm_event = decode_book_ticker(usdm, 999_000_000).unwrap();
        assert_eq!(
            usdm_event,
            BookTickerEvent {
                symbol: "BTCUSDT".to_owned(),
                update_id: 400_900_218,
                event_timestamp_ns: 1_700_000_000_123_000_000,
                bid_price: 65_000.10,
                bid_qty: 3.0,
                ask_price: 65_000.10, // locked bid == ask is valid
                ask_qty: 4.0,
            }
        );

        // Neither Spot nor USD-M payloads report unknown fields.
        for json in [spot, usdm] {
            let raw: &RawValue = serde_json::from_str(json).unwrap();
            assert!(unknown_fields(raw, BOOK_TICKER_FIELDS).is_empty(), "{json}");
        }
    }

    #[test]
    fn rejects_crossed_non_positive_and_non_finite_book_tickers() {
        for bad in [
            // Crossed (bid > ask)
            r#"{"u":1,"s":"BTCUSDT","b":"100.5","B":"1.0","a":"100.4","A":"1.0"}"#,
            // Zero bid price
            r#"{"u":1,"s":"BTCUSDT","b":"0","B":"1.0","a":"100.4","A":"1.0"}"#,
            // Negative ask price
            r#"{"u":1,"s":"BTCUSDT","b":"100.0","B":"1.0","a":"-1.0","A":"1.0"}"#,
            // Zero bid qty
            r#"{"u":1,"s":"BTCUSDT","b":"100.0","B":"0","a":"100.4","A":"1.0"}"#,
            // Negative ask qty
            r#"{"u":1,"s":"BTCUSDT","b":"100.0","B":"1.0","a":"100.4","A":"-0.5"}"#,
            // Non-finite price
            r#"{"u":1,"s":"BTCUSDT","b":"NaN","B":"1.0","a":"100.4","A":"1.0"}"#,
            r#"{"u":1,"s":"BTCUSDT","b":"100.0","B":"1.0","a":"inf","A":"1.0"}"#,
        ] {
            assert!(decode_book_ticker(bad, 1000).is_err(), "{bad}");
        }
    }

    #[test]
    fn book_ticker_envelope_round_trips_through_live_consumer() {
        let tick = decode_book_ticker(
            r#"{"u":42,"s":"BTCUSDT","b":"100.0","B":"2.0","a":"100.5","A":"3.0"}"#,
            5_000,
        )
        .unwrap();
        let mut meta = LiveEnvelopeMeta::new("BINANCE", "BTCUSDTP", 0, "binance-bbo-1", 5_000, 5_000)
            .with_market_type("usdm")
            .with_source_sequence(Some(tick.update_id));
        meta.channel = BBO_CHANNEL.to_owned();

        let payload = encode_envelope_payload(&meta, &[tick.to_live_update()], 5_100).unwrap();
        let parsed = parse_market_data_envelope(&payload).unwrap().unwrap();
        assert_eq!(parsed.meta.instrument, InstrumentId::from("BINANCE.BTCUSDTP"));
        assert_eq!(parsed.meta.channel, "bbo");
        let packet = parsed.packet.unwrap();
        assert_eq!(packet.updates().len(), 1);
        let snapshot = packet.updates()[0].as_book_snapshot().unwrap();
        assert_eq!(snapshot.bids.len(), 1);
        assert_eq!(snapshot.asks.len(), 1);
        assert_eq!(snapshot.bids[0].price, 100.0);
        assert_eq!(snapshot.bids[0].quantity(), 2.0);
        assert_eq!(snapshot.asks[0].price, 100.5);
        assert_eq!(snapshot.asks[0].quantity(), 3.0);
    }

    #[test]
    fn subscription_ack_matches_only_null_result_with_id() {
        assert!(is_subscription_ack(r#"{"result":null,"id":1}"#));
        assert!(is_subscription_ack(r#"{"id":42,"result":null}"#));
        assert!(!is_subscription_ack(r#"{"id":1}"#));
        assert!(!is_subscription_ack(r#"{"result":true,"id":1}"#));
        assert!(!is_subscription_ack(r#"{"result":null,"id":1,"extra":2}"#));
        assert!(!is_subscription_ack(r#"{"stream":"btcusdt@trade"}"#));
    }
}
