use super::*;
use crate::test_env::{
    replay_recent, segment_definition, segment_files, segment_rows, with_recorder_env,
};
use algo_mm_venues::databento::MarketDefinition;
use databento::dbn::{
    ErrorCode, ErrorMsg, Metadata, RecordRef, SymbolMappingMsg,
    encode::{EncodeRecord, dbn::Encoder},
};
use serde_json::{Value as JsonValue, json};
use std::path::Path;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn mapping(raw_symbol: &str, instrument_id: u32) -> SymbolMappingMsg {
    SymbolMappingMsg::new(
        instrument_id,
        0,
        SType::RawSymbol,
        raw_symbol,
        SType::RawSymbol,
        raw_symbol,
        0,
        u64::MAX,
    )
    .unwrap()
}

/// The live session maps every symbol it resolved; one it could not resolve
/// ends the recorder, as does one still unmapped once the gateway has had
/// time to map it.
#[test]
fn every_symbol_must_be_mapped_by_the_live_session() {
    let mut check = SymbolCheck::new(["SPY", "QQQ"], "EQUS.MINI");
    check
        .on_record(&RecordRef::from(&mapping("SPY", 1)))
        .unwrap();
    assert!(!check.is_done());
    let error = check.ensure_mapped().unwrap_err();
    assert!(
        format!("{error:#}").contains("did not map raw symbols QQQ"),
        "{error:#}"
    );
    check
        .on_record(&RecordRef::from(&mapping("QQQ", 2)))
        .unwrap();
    assert!(check.is_done());
    check.ensure_mapped().unwrap();

    let mut check = SymbolCheck::new(["SPY", "NOPE"], "EQUS.MINI");
    let other_error = ErrorMsg::new(0, Some(ErrorCode::InternalError), "transient", false);
    check.on_record(&RecordRef::from(&other_error)).unwrap();
    let unresolved = ErrorMsg::new(
        0,
        Some(ErrorCode::SymbolResolutionFailed),
        "Failed to resolve symbol: NOPE",
        false,
    );
    let error = check.on_record(&RecordRef::from(&unresolved)).unwrap_err();
    assert!(
        format!("{error:#}").contains("Failed to resolve symbol: NOPE"),
        "{error:#}"
    );
}

fn with_symbols(
    name: &str,
    entries: &[JsonValue],
    vars: &[(&str, Option<&str>)],
    body: impl FnOnce(&Path),
) {
    let mut all_vars = vec![("DATABENTO_DATASET", None), ("MARKET_DATA_DATASET", None)];
    all_vars.extend_from_slice(vars);
    with_recorder_env(name, entries, &all_vars, body);
}

#[test]
fn the_recorded_instruments_file_lists_raw_symbols_once() {
    let refused =
        |name: &str, entries: &[JsonValue], vars: &[(&str, Option<&str>)], expected: &str| {
            with_symbols(name, entries, vars, |_| {
                let error = Config::from_env().err().expect("refused");
                assert!(format!("{error:#}").contains(expected), "{error:#}");
            });
        };
    let spy = json!({"raw_symbol": "SPY"});
    refused(
        "databento_twice",
        &[spy.clone(), spy.clone()],
        &[],
        "listed twice",
    );
    refused(
        "databento_case",
        &[json!({"raw_symbol": "spy"})],
        &[],
        "invalid",
    );
    refused("databento_ids", &[json!("DATABENTO.SPY")], &[], "invalid");
    refused(
        "databento_dataset",
        &[spy.clone()],
        &[("DATABENTO_DATASET", Some("GLBX.MDP3"))],
        "not a US equity dataset",
    );
    with_symbols(
        "databento_ok",
        &[spy, json!({"raw_symbol": "BRK.B"})],
        &[],
        |_| {
            let config = Config::from_env().unwrap();
            assert_eq!(config.dataset, "EQUS.MINI");
            let symbols: Vec<&str> = config.markets.iter().map(|m| m.symbol.as_str()).collect();
            assert_eq!(symbols, ["SPY", "BRKB"]);
        },
    );
}

/// A DBN body of `records` for `schema`, as the historical API answers.
fn dbn_body(schema: DbnSchema, records: &[Mbp1Msg]) -> Vec<u8> {
    let metadata = Metadata::builder()
        .dataset("EQUS.MINI")
        .schema(Some(schema))
        .start(0)
        .stype_in(Some(SType::RawSymbol))
        .stype_out(SType::InstrumentId)
        .build();
    let mut body = Vec::new();
    let mut encoder = Encoder::new(&mut body, &metadata).unwrap();
    for record in records {
        encoder.encode_record(record).unwrap();
    }
    drop(encoder);
    body
}

/// A historical API answering every MBP-1 request with `book` and every
/// trades request with nothing. Returns its URL.
async fn fake_historical(book: Mbp1Msg) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let book = book.clone();
            tokio::spawn(async move {
                let mut buffer = Vec::new();
                loop {
                    let Some(body) = next_form(&mut stream, &mut buffer).await else {
                        return;
                    };
                    let response = if body.contains("schema=mbp-1") {
                        dbn_body(DbnSchema::Mbp1, std::slice::from_ref(&book))
                    } else {
                        dbn_body(DbnSchema::Trades, &[])
                    };
                    let head = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/octet-stream\r\n\
                         content-length: {}\r\n\r\n",
                        response.len()
                    );
                    if stream.write_all(head.as_bytes()).await.is_err()
                        || stream.write_all(&response).await.is_err()
                    {
                        return;
                    }
                }
            });
        }
    });
    url
}

/// The body of the next request on a keep-alive connection.
async fn next_form(stream: &mut tokio::net::TcpStream, buffer: &mut Vec<u8>) -> Option<String> {
    loop {
        if let Some(end) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buffer[..end]).to_ascii_lowercase();
            let length: usize = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length:"))
                .map_or(0, |value| value.trim().parse().unwrap());
            if buffer.len() >= end + 4 + length {
                let body: Vec<u8> = buffer.drain(..end + 4 + length).skip(end + 4).collect();
                return Some(String::from_utf8_lossy(&body).into_owned());
            }
        }
        let mut chunk = [0u8; 4096];
        let read = stream.read(&mut chunk).await.ok()?;
        if read == 0 {
            return None;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
}

/// A backfill of a symbol no sidecar names writes its definition
/// into the segment, and the symbol replays by the name the rule gives it.
#[test]
fn a_backfill_carries_the_definition_and_replays_by_it() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now = now_timestamp_ns().unwrap();
    let ts = u64::try_from(now - 90_000_000_000).unwrap();
    let mut book = Mbp1Msg::default();
    book.hd.ts_event = ts;
    book.ts_recv = ts;
    book.hd.instrument_id = 7;
    book.levels[0].bid_px = 101_500_000_000;
    book.levels[0].bid_sz = 300;
    book.levels[0].ask_px = 101_750_000_000;
    book.levels[0].ask_sz = 200;
    let historical_url = runtime.block_on(fake_historical(book));
    let start = (now - 120_000_000_000).to_string();
    let end = (now - 60_000_000_000).to_string();
    with_symbols(
        "databento_backfill",
        &[json!({"raw_symbol": "AAPL"})],
        &[
            ("DATABENTO_API_KEY", Some("db-test")),
            ("DATABENTO_HISTORICAL_URL", Some(historical_url.as_str())),
            ("WRITE_START_NS", Some(start.as_str())),
            ("WRITE_END_NS", Some(end.as_str())),
            ("DATABENTO_BACKFILL_CHUNK_SECONDS", None),
            ("BACKFILL_CHUNK_SECONDS", None),
            ("DATABENTO_BACKFILL_REQUEST_PAD_SECONDS", None),
            ("BACKFILL_REQUEST_PAD_SECONDS", None),
        ],
        |root| {
            runtime.block_on(run_backfill_from_env()).unwrap();
            let market_data = root.join("market_data");
            let files = segment_files(&market_data.join("databento/events/AAPL"));
            assert_eq!(files.len(), 1, "{files:?}");
            let definition: MarketDefinition = segment_definition(&files[0]);
            let rows = segment_rows(&files[0]);
            assert_eq!(definition.instrument, "DATABENTO.AAPL");
            assert_eq!(definition.dataset, "EQUS.MINI");
            assert_eq!(rows, 1, "the one book");

            let packets = replay_recent(&market_data, "DATABENTO.AAPL").unwrap();
            assert_eq!(packets.len(), 1, "the one book");
            let error = replay_recent(&market_data, "DATABENTO.NOPE").unwrap_err();
            assert!(
                format!("{error:#}").contains("no Databento market recorded under"),
                "{error:#}"
            );
        },
    );
}

/// EQUS.MINI sessions started from Sunday 09:30 UTC until Monday 06:00 UTC
/// wait for Monday 06:00; any other start connects at once.
#[test]
fn equs_mini_sessions_wait_out_the_sunday_window() {
    let at = |text: &str| text.parse::<chrono::DateTime<chrono::Utc>>().unwrap();
    let monday_open = Some(at("2026-11-23T06:00:00Z"));
    for (now, expected) in [
        ("2026-11-22T09:29:59Z", None),
        ("2026-11-22T09:30:00Z", monday_open),
        ("2026-11-22T14:16:09Z", monday_open),
        ("2026-11-22T23:59:59Z", monday_open),
        ("2026-11-23T00:00:00Z", monday_open),
        ("2026-11-23T05:59:59Z", monday_open),
        ("2026-11-23T06:00:00Z", None),
        ("2026-11-21T12:00:00Z", None),
        ("2026-11-24T08:00:00Z", None),
    ] {
        assert_eq!(closed_until(at(now)), expected, "{now}");
    }
}
