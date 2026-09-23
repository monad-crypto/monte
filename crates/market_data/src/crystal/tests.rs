use super::*;
use algo_mm_core::{InstrumentId, Side};
use apache_avro::Schema;
use serde_json::json;

fn market() -> CrystalMarket {
    CrystalMarket {
        symbol: "MONUSDC".into(),
        address: format!("0x{}", "11".repeat(20)),
        base_decimals: 18,
        quote_decimals: 6,
        scale_factor: "1000000000000000000000".into(),
        distance: 100,
        max_levels: 100,
    }
}

#[test]
fn decodes_mainnet_empty_book_at_block_106363482() {
    let record: BlockRecord = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/crystal_monusdc_live_block.json"
    ))
    .unwrap();
    assert_eq!(record.block_number, 106363482);
    assert_eq!(
        record.router_address,
        "0x508254c838B2e936B0631440c5C6E3AB3a4a98BD"
    );
    let snapshot = decode_snapshot(
        &record.market,
        record.timestamp_ns.try_into().unwrap(),
        &record.snapshot,
    )
    .unwrap();
    assert!(snapshot.bids.is_empty());
    assert!(snapshot.asks.is_empty());
    assert!(record.trades.is_empty());
}

fn word(value: u128) -> String {
    format!("{value:064x}")
}

fn snapshot() -> String {
    // Price .02 USDC/MON = 20,000,000 raw. Bid has 2 USDC = 100 MON.
    // Ask .021 USDC/MON has 50 MON.
    format!(
        "0x{}{}{}{}{}{:032x}{:032x}{}{:032x}{:032x}",
        word(20_000_000),
        word(21_000_000),
        word(128),
        word(192),
        word(32),
        20_000_000_u128,
        2_000_000_u128,
        word(32),
        21_000_000_u128,
        50 * 10_u128.pow(18)
    )
}

fn trade(is_buy: u128, amount_in: u128, amount_out: u128) -> String {
    format!(
        "0x{}{}{}{}{}",
        word(is_buy),
        word(amount_in),
        word(amount_out),
        word(20_000_000),
        word(21_000_000)
    )
}

#[test]
fn snapshot_normalizes_bid_quote_and_ask_base() {
    let book = decode_snapshot(&market(), 123, &snapshot()).unwrap();
    assert_eq!(book.timestamp, 123);
    assert_eq!(book.instrument.as_str(), "CRYSTAL.MONUSDC");
    assert!((book.bids[0].price - 0.02).abs() < 1e-12);
    assert!((book.bids[0].quantity() - 100.0).abs() < 1e-10);
    assert!((book.asks[0].price - 0.021).abs() < 1e-12);
    assert_eq!(book.asks[0].quantity(), 50.0);
}

#[test]
fn empty_snapshot_and_different_token_decimals() {
    let raw = format!(
        "0x{}{}{}{}{}{}",
        word(0),
        word(0),
        word(128),
        word(160),
        word(0),
        word(0)
    );
    let book = decode_snapshot(&market(), 0, &raw).unwrap();
    assert!(book.bids.is_empty() && book.asks.is_empty());
    let mut btc = market();
    btc.base_decimals = 8;
    btc.scale_factor = "1000".into();
    assert!((btc.price(1_000_000) - 100_000.0).abs() < 1e-8);
}

#[test]
fn aggregate_trade_side_quantity_and_effective_price() {
    let buy = decode_trade(&market(), 7, &trade(1, 2_001_000, 100 * 10_u128.pow(18))).unwrap();
    assert_eq!(
        buy,
        algo_mm_feed::TradeUpdate::new(7, Side::Buy, 2.001 / 100.0, 100.0)
    );
    let sell = decode_trade(&market(), 8, &trade(0, 100 * 10_u128.pow(18), 1_999_000)).unwrap();
    assert_eq!(
        sell,
        algo_mm_feed::TradeUpdate::new(8, Side::Sell, 1.999 / 100.0, 100.0)
    );
}

#[test]
fn malformed_abi_and_bad_configuration_fail() {
    assert!(decode_snapshot(&market(), 0, "0x00").is_err());
    let bad_offset = snapshot().replacen(&word(128), &word(129), 1);
    assert!(decode_snapshot(&market(), 0, &bad_offset).is_err());
    assert!(decode_trade(&market(), 0, &trade(2, 1, 1)).is_err());
    assert!(decode_trade(&market(), 0, &trade(1, 0, 1)).is_err());
    assert!(decode_trade(&market(), 0, &format!("{}00", trade(1, 1, 1))).is_err());
    let mut invalid = market();
    invalid.scale_factor = "0".into();
    assert!(snapshot_call(&invalid).is_err());
    invalid = market();
    invalid.symbol = "../MON".into();
    assert!(invalid.validate().is_err());
    invalid = market();
    invalid.address = format!("0x{}", "00".repeat(20));
    assert!(invalid.validate().is_err());
}

#[test]
fn calldata_uses_router_signature_and_exact_price_buckets() {
    let call = snapshot_call(&market()).unwrap();
    assert_eq!(call.len(), 2 + 8 + 4 * 64);
    assert_eq!(&call[10 + 2 * 64..10 + 3 * 64], word(1));
    // Verify hashing against constants in the upstream Solidity source.
    assert_eq!(
        decode::topic("Fill(address,address,uint256,uint256)"),
        "0xa195980963150be5fcca4acd6a80bf5a9de7f9c862258501b7c705e7d2c2d2f4"
    );
}

#[test]
fn archive_round_trip_replays_210_blocks_and_rejects_gaps() {
    let dir = std::env::temp_dir().join(format!(
        "crystal-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let market = market();
    let config = CrystalConfig {
        router_address: format!("0x{}", "22".repeat(20)),
        markets: vec![market.clone()],
    };
    let path = dir.join("config.json");
    std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
    let base = 1_800_000_000_000_000_000_i64;
    let records: Vec<_> = (0..210).map(|i| {
        let block_number = 1000 + i;
        let hash = format!("0x{block_number:064x}");
        BlockRecord { timestamp_ns: base + i as i64 * 1_000_000_000, block_number,
            block_hash: hash.clone(), router_address: config.router_address.clone(),
            market: market.clone(), snapshot: snapshot(), trades: vec![json!({
                "address": config.router_address, "blockHash": hash,
                "blockNumber": format!("0x{block_number:x}"), "logIndex": "0x1",
                "topics": [decode::trade_topic(), format!("0x{:0>64}", &market.address[2..]), word(0)],
                "data": trade(1, 2_001_000, 100 * 10_u128.pow(18))
            })] }
    }).collect();
    let schema = Schema::parse_str(archive::SCHEMA).unwrap();
    archive::write_records(&dir, &schema, &records).unwrap();
    assert!(archive::write_records(&dir, &schema, &records).is_err());
    let source = replay::CrystalHistoricalSource::new(Some(path)).unwrap();
    let instrument = InstrumentId::from("CRYSTAL.MONUSDC");
    let packets = source
        .load_packets(
            &dir,
            &instrument,
            base as u64,
            records.last().unwrap().timestamp_ns as u64,
            true,
            None,
            #[cfg(feature = "profiling")]
            None,
        )
        .unwrap();
    assert_eq!(packets.len(), 210);
    assert!(packets.iter().all(|packet| packet.len() == 2));
    // Continuous windows retain block validation and reassemble the same stream.
    let mut continuation = crate::replay::continuation::ReplayContinuation::default();
    let end = records.last().unwrap().timestamp_ns as u64;
    let mut chunked = Vec::new();
    let mut start = base as u64;
    while start < end {
        let stop = (start + 500_000_000).min(end);
        chunked.extend(
            source
                .load_packets(
                    &dir,
                    &instrument,
                    start,
                    stop,
                    stop == end,
                    Some(&mut continuation),
                    #[cfg(feature = "profiling")]
                    None,
                )
                .unwrap()
                .into_iter()
                // The chunked packet stream bounds each window the same way.
                .filter(|packet| packet.timestamp() >= start && packet.timestamp() < stop),
        );
        start = stop;
    }
    let expected: Vec<_> = packets.iter().filter(|p| p.timestamp() < end).collect();
    assert_eq!(format!("{chunked:?}"), format!("{expected:?}"));
    // Windows past the archive have no overlapping file; a continuous replay
    // treats that as a coverage gap, while a standalone load still rejects it.
    let past_end = end + 1_000_000_000;
    assert!(
        source
            .load_packets(
                &dir,
                &instrument,
                past_end,
                past_end + 500_000_000,
                false,
                Some(&mut continuation),
                #[cfg(feature = "profiling")]
                None,
            )
            .unwrap()
            .is_empty()
    );
    assert!(
        source
            .load_packets(
                &dir,
                &instrument,
                past_end,
                past_end + 500_000_000,
                false,
                None,
                #[cfg(feature = "profiling")]
                None,
            )
            .is_err()
    );
    let gap_root = dir.join("gap");
    let mut gap = records[..3].to_vec();
    gap.remove(1);
    archive::write_records(&gap_root, &schema, &gap).unwrap();
    assert!(
        source
            .load_packets(
                &gap_root,
                &instrument,
                base as u64,
                gap.last().unwrap().timestamp_ns as u64,
                false,
                None,
                #[cfg(feature = "profiling")]
                None
            )
            .is_err()
    );
    std::fs::remove_dir_all(&dir).unwrap();
}
