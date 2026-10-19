use super::abi::{address, read_uint, signature, uint};
use super::events::{FILL, ORDERS, TRADE};
use super::*;
use algo_mm_core::{
    ActorId, ClientOrderId, InstrumentId, OrderType, Side, TimeInForce, VenueOrderId,
};
use algo_mm_execution::{
    CancelOrderRequest, ExecutionVenue, ModifyOrderRequest, OrderEvent, SubmitOrderRequest,
};
use std::collections::VecDeque;

pub(super) const OWNER: &str = "0x1111111111111111111111111111111111111111";
pub(super) const PRICE: u128 = 20_000_000;
const BASE: u128 = 300_000_000_000_000_000_000;
pub(super) const QUOTE: u128 = 6_000_000;

#[derive(Default)]
pub(super) struct Mock {
    pub(super) sent: Vec<Vec<u8>>,
    pub(super) receipts: VecDeque<CrystalReceipt>,
    pub(super) fail_send: bool,
    pub(super) fail_poll: bool,
}
impl CrystalTransport for Mock {
    fn send(&mut self, data: Vec<u8>) -> Result<String> {
        if self.fail_send {
            return Err(error("preflight failed"));
        }
        self.sent.push(data);
        Ok(format!("0x{:064x}", self.sent.len()))
    }
    fn poll(&mut self) -> Result<Vec<CrystalReceipt>> {
        if self.fail_poll {
            return Err(error("RPC down"));
        }
        Ok(self.receipts.drain(..).collect())
    }
}
pub(super) fn params() -> CrystalMarketParams {
    CrystalMarketParams {
        instrument: InstrumentId::from("CRYSTAL.MONUSDC"),
        market_address: MON_USDC_MARKET.into(),
        base_decimals: 18,
        quote_decimals: 6,
        scale_factor: 10u128.pow(21),
        tick_size: 1,
        max_price: 10u128.pow(15),
        min_size: 5_000_000,
        market_type: 1,
    }
}
fn venue() -> CrystalExecutionVenue<Mock> {
    CrystalExecutionVenue::new(
        Mock::default(),
        params(),
        DEFAULT_ROUTER.into(),
        OWNER.into(),
        false,
    )
    .unwrap()
}
pub(super) fn submit(side: Side) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: 1,
        client_order_id: ClientOrderId::from("test-order"),
        actor_id: ActorId::from("test"),
        instrument: params().instrument,
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price: 0.02,
        quantity: 300.0,
        post_only: true,
    }
}
fn packed(kind: u8, price: u128, size: u128) -> [u8; 32] {
    let mut word = [0; 32];
    word[0] = kind << 4;
    word[1..11].copy_from_slice(&price.to_be_bytes()[6..]);
    word[11..18].copy_from_slice(&((1u64 << 41) | 42).to_be_bytes()[1..]);
    word[18..].copy_from_slice(&size.to_be_bytes()[2..]);
    word
}
fn log(name: &str, data: Vec<u8>, index: u64) -> CrystalLog {
    CrystalLog {
        address: DEFAULT_ROUTER.into(),
        topics: vec![
            format!("0x{}", hex::encode(signature(name))),
            format!("0x{}", hex::encode(address(MON_USDC_MARKET).unwrap())),
            format!("0x{}", hex::encode(address(OWNER).unwrap())),
        ],
        data: format!("0x{}", hex::encode(data)),
        log_index: format!("0x{index:x}"),
        removed: false,
    }
}
pub(super) fn order_log(kind: u8, price: u128, size: u128, index: u64) -> CrystalLog {
    log(
        ORDERS,
        [
            uint(32).to_vec(),
            uint(32).to_vec(),
            packed(kind, price, size).to_vec(),
        ]
        .concat(),
        index,
    )
}
pub(super) fn receipt(hash: u64, logs: Vec<CrystalLog>) -> CrystalReceipt {
    CrystalReceipt {
        transaction_hash: format!("0x{hash:064x}"),
        timestamp: hash + 10,
        success: true,
        logs,
    }
}
fn accept(venue: &mut CrystalExecutionVenue<Mock>, side: Side) {
    venue.submit(submit(side)).unwrap();
    venue.transport_mut().receipts.push_back(receipt(
        1,
        vec![order_log(
            if side == Side::Buy { 2 } else { 3 },
            PRICE,
            if side == Side::Buy { QUOTE } else { BASE },
            0,
        )],
    ));
    assert!(matches!(
        venue.poll().as_slice(),
        [OrderEvent::Accepted { .. }]
    ));
}

#[test]
fn price_and_quantity_scaling_rejects_loss_and_overflow() {
    let p = params();
    assert_eq!(p.raw_price(0.02).unwrap(), PRICE);
    // 20,854 ticks of 0.000001, as `(price / tick).floor() * tick` computes it.
    assert_eq!(p.raw_price(0.020853999999999998).unwrap(), 20_854_000);
    assert_eq!(p.raw_base(300.0).unwrap(), BASE);
    assert_eq!(p.resting_size(Side::Buy, PRICE, BASE).unwrap(), QUOTE);
    assert_eq!(p.resting_size(Side::Sell, PRICE, BASE).unwrap(), BASE);
    for price in [0.0, -1.0, f64::NAN, f64::INFINITY, 0.0200001, 1_000_000.0] {
        assert!(p.raw_price(price).is_err(), "{price}");
    }
    assert!(p.raw_base(1e-19).is_err());
    assert!(p.raw_base(1e30).is_err());
    assert!(p.resting_size(Side::Buy, PRICE, 1).is_err());
    let mut btc = p;
    btc.base_decimals = 8;
    btc.scale_factor = 1000;
    btc.market_type = 0;
    assert_eq!(btc.raw_price(100_000.0).unwrap(), 1_000_000);
}

#[test]
fn limit_and_ioc_encode_side_specific_units_and_flags() {
    assert_eq!(
        hex::encode(&signature("limitOrder(address,bool,uint256,uint256,uint256,address)")[..4]),
        "464f873e"
    );
    assert_eq!(
        hex::encode(
            &signature(
                "marketOrder(address,bool,bool,uint256,uint256,uint256,uint256,address,address)"
            )[..4]
        ),
        "7ddfc620"
    );
    assert_eq!(
        hex::encode(&signature("cancelOrder(address,uint256,uint256,uint256,address)")[..4]),
        "04630032"
    );
    assert_eq!(
        hex::encode(
            &signature(
                "replaceOrder(address,uint256,uint256,uint256,uint256,uint256,address,address)"
            )[..4]
        ),
        "163318b4"
    );
    for side in [Side::Buy, Side::Sell] {
        let mut v = venue();
        v.submit(submit(side)).unwrap();
        let data = &v.transport().sent[0];
        assert_eq!(
            &data[..4],
            &signature("limitOrder(address,bool,uint256,uint256,uint256,address)")[..4]
        );
        assert_eq!(
            read_uint(&data[4 + 4 * 32..4 + 5 * 32]).unwrap(),
            if side == Side::Buy { QUOTE } else { BASE }
        );
        assert_eq!(read_uint(&data[4 + 2 * 32..4 + 3 * 32]).unwrap(), 1 << 44);
        let mut v = venue();
        let mut request = submit(side);
        request.order_type = OrderType::Ioc;
        request.time_in_force = TimeInForce::Ioc;
        request.post_only = false;
        v.submit(request).unwrap();
        let data = &v.transport().sent[0];
        assert_eq!(
            read_uint(&data[4 + 2 * 32..4 + 3 * 32]).unwrap(),
            u128::from(side == Side::Sell)
        );
        assert_eq!(read_uint(&data[4 + 5 * 32..4 + 6 * 32]).unwrap(), BASE);
        assert_eq!(read_uint(&data[4 + 3 * 32..4 + 4 * 32]).unwrap(), 2 << 56);
    }
    let data = CrystalCall::Cancel { cloid: 7 }
        .encode(MON_USDC_MARKET, true)
        .unwrap();
    assert_eq!(read_uint(&data[4 + 32..4 + 64]).unwrap(), 1 << 48);
    assert_eq!(read_uint(&data[4 + 96..4 + 128]).unwrap(), 7);
    assert!(
        CrystalCall::Cancel { cloid: 1024 }
            .encode(MON_USDC_MARKET, false)
            .is_err()
    );
}

#[test]
fn failed_preflight_does_not_reserve_id_and_no_accept_before_receipt() {
    let mut v = venue();
    v.transport_mut().fail_send = true;
    assert!(v.submit(submit(Side::Buy)).is_err());
    v.transport_mut().fail_send = false;
    v.submit(submit(Side::Buy)).unwrap();
    assert!(v.poll().is_empty());
    assert!(v.submit(submit(Side::Buy)).is_err());
    let mut reverted = receipt(1, vec![]);
    reverted.success = false;
    v.transport_mut().receipts.push_back(reverted);
    assert!(matches!(v.poll().as_slice(), [OrderEvent::Rejected { .. }]));
}

#[test]
fn cancel_and_atomic_replace_require_matching_events() {
    let mut v = venue();
    accept(&mut v, Side::Buy);
    let request = submit(Side::Buy);
    v.modify(ModifyOrderRequest {
        timestamp: 2,
        client_order_id: request.client_order_id.clone(),
        venue_order_id: Some(VenueOrderId::from("1")),
        actor_id: request.actor_id.clone(),
        instrument: request.instrument.clone(),
        side: Side::Buy,
        price: 0.021,
        quantity: 300.0,
    })
    .unwrap();
    v.transport_mut().receipts.push_back(receipt(
        2,
        vec![
            order_log(0, PRICE, QUOTE, 0),
            order_log(2, 21_000_000, 6_300_000, 1),
        ],
    ));
    assert!(matches!(
        v.poll().as_slice(),
        [OrderEvent::ModifyAccepted {
            quantity: 300.0,
            ..
        }]
    ));
    v.cancel(CancelOrderRequest {
        timestamp: 3,
        client_order_id: request.client_order_id,
        venue_order_id: Some(VenueOrderId::from("1")),
        actor_id: request.actor_id,
        instrument: request.instrument,
        side: Side::Buy,
    })
    .unwrap();
    v.transport_mut().receipts.push_back(receipt(3, vec![]));
    assert!(matches!(
        v.poll().as_slice(),
        [OrderEvent::CancelRejected { .. }]
    ));
}

#[test]
fn maker_fill_from_another_transaction_preserves_rebate_and_remaining_size() {
    let mut v = venue();
    accept(&mut v, Side::Buy);
    let data = [
        packed(1, PRICE, 3_000_000).to_vec(),
        (150_010_000_000_000_000_000u128).to_be_bytes().to_vec(),
        3_000_000u128.to_be_bytes().to_vec(),
    ]
    .concat();
    v.transport_mut()
        .receipts
        .push_back(receipt(900, vec![log(FILL, data, 0)]));
    let events = v.poll();
    assert!(v.check_health().is_ok());
    let [
        OrderEvent::Filled {
            quantity,
            fee_quote,
            ..
        },
    ] = events.as_slice()
    else {
        panic!("{events:?}")
    };
    assert_eq!(*quantity, 150.0);
    assert!((*fee_quote + 0.0002).abs() < 1e-10);
    let data = [
        packed(1, PRICE, 0).to_vec(),
        150_010_000_000_000_000_000u128.to_be_bytes().to_vec(),
        3_000_000u128.to_be_bytes().to_vec(),
    ]
    .concat();
    v.transport_mut()
        .receipts
        .push_back(receipt(901, vec![log(FILL, data, 0)]));
    assert!(matches!(
        v.poll().as_slice(),
        [OrderEvent::Filled {
            quantity: 150.0,
            ..
        }]
    ));
}

#[test]
fn ioc_partial_fill_expires_unfilled_remainder() {
    let mut v = venue();
    let mut r = submit(Side::Buy);
    r.order_type = OrderType::Ioc;
    r.time_in_force = TimeInForce::Ioc;
    r.post_only = false;
    v.submit(r).unwrap();
    let data = [
        uint(1),
        uint(3_001_000),
        uint(150_000_000_000_000_000_000),
        uint(PRICE),
        uint(PRICE),
    ]
    .concat();
    v.transport_mut()
        .receipts
        .push_back(receipt(1, vec![log(TRADE, data, 0)]));
    assert!(matches!(
        v.poll().as_slice(),
        [
            OrderEvent::Accepted { .. },
            OrderEvent::Filled {
                quantity: 150.0,
                ..
            },
            OrderEvent::Expired { .. }
        ]
    ));
}

#[test]
fn malformed_receipt_and_poll_failure_stop_the_venue() {
    let mut v = venue();
    v.submit(submit(Side::Buy)).unwrap();
    let mut bad = order_log(2, PRICE, QUOTE, 0);
    bad.data = "0x00".into();
    v.transport_mut().receipts.push_back(receipt(1, vec![bad]));
    assert!(v.poll().is_empty());
    assert!(v.check_health().is_err());
    let mut v = venue();
    v.transport_mut().fail_poll = true;
    assert!(v.poll().is_empty());
    assert!(v.check_health().is_err());
}

/// A transport failure seen through try_poll leaves the venue healthy and the
/// next poll still delivers what the failed one would have.
#[test]
fn try_poll_reports_transport_failure_without_stopping() {
    let mut v = venue();
    v.submit(submit(Side::Buy)).unwrap();
    v.transport_mut().fail_poll = true;
    assert!(v.try_poll().is_err());
    assert!(v.check_health().is_ok());
    v.transport_mut().fail_poll = false;
    v.transport_mut()
        .receipts
        .push_back(receipt(1, vec![order_log(2, PRICE, QUOTE, 0)]));
    let events = v.try_poll().unwrap();
    assert!(matches!(events.as_slice(), [OrderEvent::Accepted { .. }]));
    assert!(v.check_health().is_ok());
}

#[test]
fn wrong_owner_cannot_accept_our_order() {
    let mut v = venue();
    v.submit(submit(Side::Buy)).unwrap();
    let mut foreign = order_log(2, PRICE, QUOTE, 0);
    foreign.topics[2] = format!("0x{}", hex::encode(uint(999)));
    v.transport_mut()
        .receipts
        .push_back(receipt(1, vec![foreign]));
    assert!(v.poll().is_empty());
    assert!(v.check_health().is_err());
}

#[test]
fn unrelated_router_events_do_not_break_receipt_decoding() {
    let mut v = venue();
    v.submit(submit(Side::Buy)).unwrap();
    let mut sync = log("Sync(address,uint112,uint112)", vec![], 0);
    sync.topics.truncate(2);
    v.transport_mut()
        .receipts
        .push_back(receipt(1, vec![sync, order_log(2, PRICE, QUOTE, 1)]));
    assert!(matches!(v.poll().as_slice(), [OrderEvent::Accepted { .. }]));
    assert!(v.check_health().is_ok());
}

#[test]
fn replacement_that_only_cancels_expires_the_order() {
    let mut v = venue();
    accept(&mut v, Side::Buy);
    let request = submit(Side::Buy);
    v.modify(ModifyOrderRequest {
        timestamp: 2,
        client_order_id: request.client_order_id,
        venue_order_id: Some(VenueOrderId::from("1")),
        actor_id: request.actor_id,
        instrument: request.instrument,
        side: Side::Buy,
        price: 0.021,
        quantity: 300.0,
    })
    .unwrap();
    v.transport_mut()
        .receipts
        .push_back(receipt(2, vec![order_log(0, PRICE, QUOTE, 0)]));
    assert!(matches!(v.poll().as_slice(), [OrderEvent::Expired { .. }]));
    assert!(v.check_health().is_ok());
}

#[test]
fn cancellation_success_and_in_place_decrease() {
    let mut v = venue();
    accept(&mut v, Side::Buy);
    let request = submit(Side::Buy);
    v.modify(ModifyOrderRequest {
        timestamp: 2,
        client_order_id: request.client_order_id.clone(),
        venue_order_id: None,
        actor_id: request.actor_id.clone(),
        instrument: request.instrument.clone(),
        side: Side::Buy,
        price: 0.02,
        quantity: 250.0,
    })
    .unwrap();
    v.transport_mut()
        .receipts
        .push_back(receipt(2, vec![order_log(4, PRICE, 1_000_000, 0)]));
    assert!(matches!(
        v.poll().as_slice(),
        [OrderEvent::ModifyAccepted {
            quantity: 250.0,
            ..
        }]
    ));
    v.cancel(CancelOrderRequest {
        timestamp: 3,
        client_order_id: request.client_order_id,
        venue_order_id: None,
        actor_id: request.actor_id,
        instrument: request.instrument,
        side: Side::Buy,
    })
    .unwrap();
    v.transport_mut()
        .receipts
        .push_back(receipt(3, vec![order_log(0, PRICE, 5_000_000, 0)]));
    assert!(matches!(
        v.poll().as_slice(),
        [OrderEvent::CancelAccepted { .. }]
    ));
}

#[test]
fn client_ids_wrap_only_after_terminal_confirmation() {
    let mut v = venue();
    for i in 1..=1023 {
        let mut request = submit(Side::Buy);
        request.client_order_id = ClientOrderId::from(format!("rejected-{i}"));
        v.submit(request).unwrap();
        let mut reverted = receipt(i, vec![]);
        reverted.success = false;
        v.transport_mut().receipts.push_back(reverted);
        assert!(matches!(v.poll().as_slice(), [OrderEvent::Rejected { .. }]));
    }
    v.submit(submit(Side::Buy)).unwrap();
    let data = v.transport().sent.last().unwrap();
    assert_eq!(read_uint(&data[4 + 2 * 32..4 + 3 * 32]).unwrap(), 1 << 44);
    v.transport_mut()
        .receipts
        .push_back(receipt(1024, vec![order_log(2, PRICE, QUOTE, 0)]));
    let events = v.poll();
    assert!(
        matches!(events.as_slice(),[OrderEvent::Accepted { client_order_id,.. }] if client_order_id.as_str()=="test-order")
    );
}
