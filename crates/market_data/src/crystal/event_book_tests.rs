use super::*;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/crystal_event_book.json"
    ))
    .unwrap()
}

fn book() -> EventBook {
    let f = fixture();
    let levels = |side: usize| {
        f["seed"][side]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| {
                (
                    r[0].as_str().unwrap().parse().unwrap(),
                    r[1].as_str().unwrap().parse().unwrap(),
                )
            })
            .collect()
    };
    EventBook {
        rules: Rules {
            market_type: 0,
            tick_size: 10_000,
            max_price: 1_000_000_000,
        },
        bids: levels(0),
        asks: levels(1),
    }
}

#[test]
fn order_events_match_prechange_recording_oracle() {
    let f = fixture();
    let market: CrystalMarket = serde_json::from_value(f["config"]["markets"][0].clone()).unwrap();
    let mut book = book();
    for block in f["blocks"].as_array().unwrap() {
        book.apply_block(block["logs"].as_array().unwrap()).unwrap();
        assert_eq!(
            book.snapshot(&market).unwrap(),
            block["snapshot"].as_str().unwrap(),
            "offset {}",
            block["offset"]
        );
    }
}

#[test]
fn decimal_tick_grid_boundaries_match_contract() {
    let r = Rules {
        market_type: 1,
        tick_size: 1,
        max_price: 1_000_000_000_000_000,
    };
    for (price, tick) in [
        (100_000, 100_000),
        (100_010, 100_001),
        (999_990, 189_999),
        (1_000_000, 190_000),
        (10_000_000, 280_000),
        (20_000_000, 290_000),
        (1_000_000_000_000_000, 1_000_000),
    ] {
        assert_eq!(r.tick(price).unwrap(), tick);
    }
    assert!(r.tick(100_001).is_err());
}
