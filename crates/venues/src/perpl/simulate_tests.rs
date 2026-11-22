//! The venue's own call data run against the mainnet exchange with
//! `eth_simulateV1`, and the logs that come back run through the venue. This
//! checks encoding, decoding, and reconciling against the real contract with
//! no key and no funds: the simulation sends from a funded account's address,
//! and nothing reaches the chain.
//!
//! `PERPL_SIMULATE_FROM` names that account (an externally owned address with
//! a Perpl account and collateral); `RPC_URL` defaults to Monad's public RPC.

use super::tests::{params, replace, submit};
use super::*;
use crate::evm::abi::{address_word, encode_call};
use crate::evm::hex::parse_contract_address;
use crate::evm::transport::{ChainLog, JsonRpc, mock::Mock};
use algo_mm_core::{InternalOrderId, OrderType, Side, TimeInForce};
use algo_mm_execution::{CancelOrderRequest, ExecutionVenue, OrderEvent, SubmitOrderRequest};
use serde_json::{Value, json};
use std::time::Duration;

/// Account 4734 on mainnet when this was written, which had collateral and
/// no resting orders.
const DEFAULT_FROM: &str = "0x2ac5ab63587d12f547ae04437a18cfe0eb8f8935";

struct Simulator {
    rpc: JsonRpc,
    from: String,
    /// Calls sent so far; each simulation replays them before the next.
    calls: Vec<Value>,
    hash: u64,
}

impl Simulator {
    fn new() -> Self {
        let url = std::env::var("RPC_URL").unwrap_or_else(|_| "https://rpc.monad.xyz".into());
        Self {
            rpc: JsonRpc::new(url, Some(Duration::from_secs(30))).unwrap(),
            from: std::env::var("PERPL_SIMULATE_FROM").unwrap_or_else(|_| DEFAULT_FROM.into()),
            calls: Vec::new(),
            hash: 0,
        }
    }

    fn account_id(&self) -> u64 {
        let owner = parse_contract_address(&self.from).unwrap();
        let data = self
            .rpc
            .eth_call(
                DEFAULT_EXCHANGE,
                &encode_call("getAccountByAddr(address)", &[address_word(&owner)]),
            )
            .unwrap();
        abi::read_u64(&data[..32]).unwrap()
    }

    /// The mark price in raw units, to place orders around.
    fn mark(&self, perp_id: u64) -> u128 {
        let data = self
            .rpc
            .eth_call(
                DEFAULT_EXCHANGE,
                &encode_call(
                    "getPerpetualInfo(uint256)",
                    &[crate::evm::abi::uint_word(u128::from(perp_id))],
                ),
            )
            .unwrap();
        // The tuple's offset, then field 11, `markPNS`.
        abi::read_u128(&data[32 + 11 * 32..32 + 12 * 32]).unwrap()
    }

    /// Simulate the venue's newest send after every earlier one, and return
    /// what it logged as the receipt polling would.
    fn run(&mut self, venue: &PerplExecutionVenue<Mock>) -> ChainReceipt {
        let transport = venue.transport();
        let data = transport.sent.last().unwrap();
        let gas = transport.gas_limits.last().unwrap();
        self.calls.push(json!({
            "from": self.from,
            "to": DEFAULT_EXCHANGE,
            "data": format!("0x{}", hex::encode(data)),
            "gas": format!("0x{gas:x}"),
        }));
        let result: Value = self
            .rpc
            .call(
                "eth_simulateV1",
                json!([{"blockStateCalls": [{"calls": self.calls}]}, "latest"]),
            )
            .unwrap();
        let call = result[0]["calls"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()
            .clone();
        assert_eq!(call["status"], "0x1", "{call}");
        let logs: Vec<ChainLog> = serde_json::from_value(call["logs"].clone()).unwrap();
        self.hash += 1;
        ChainReceipt {
            // The mock transport names its sends by count, as here.
            transaction_hash: format!("0x{:064x}", transport.sent.len()),
            timestamp: self.hash,
            success: true,
            logs,
        }
    }
}

fn venue(account_id: u64) -> PerplExecutionVenue<Mock> {
    PerplExecutionVenue::new(
        Mock::default(),
        params(),
        DEFAULT_EXCHANGE.into(),
        account_id,
        500,
    )
    .unwrap()
}

fn poll(venue: &mut PerplExecutionVenue<Mock>, receipt: ChainReceipt) -> Vec<OrderEvent> {
    venue.transport_mut().receipts.push_back(receipt);
    let events = venue.poll();
    venue.check_health().unwrap();
    events
}

/// A raw MON price as the strategy would quote it.
fn price(raw: u128) -> f64 {
    params().price(raw)
}

#[test]
#[ignore = "simulates calls against the Perpl mainnet exchange"]
fn the_mainnet_exchange_takes_our_orders_as_the_venue_expects() {
    let mut chain = Simulator::new();
    let account_id = chain.account_id();
    assert_ne!(account_id, 0, "{} has no Perpl account", chain.from);
    let mark = chain.mark(params().perp_id);
    let mut venue = venue(account_id);

    // A post-only buy well below the market rests.
    venue
        .submit(SubmitOrderRequest {
            price: price(mark * 7 / 10),
            ..submit(Side::Buy)
        })
        .unwrap();
    let receipt = chain.run(&venue);
    let events = poll(&mut venue, receipt);
    println!("place: {events:?}");
    assert!(
        matches!(&events[..], [OrderEvent::Accepted { .. }]),
        "{events:?}"
    );

    // A change moves it in place.
    let mut change = replace();
    change.submit.price = price(mark * 7 / 10 + 10);
    venue.replace(change).unwrap();
    let receipt = chain.run(&venue);
    let events = poll(&mut venue, receipt);
    println!("change: {events:?}");
    assert!(
        matches!(
            &events[..],
            [
                OrderEvent::CancelAccepted { .. },
                OrderEvent::Accepted { .. }
            ]
        ),
        "{events:?}"
    );

    // A change across the book fails and leaves it resting.
    let mut crossing = replace();
    crossing.cancel.internal_order_id = InternalOrderId::from("test-order-2");
    crossing.submit.internal_order_id = InternalOrderId::from("test-order-3");
    crossing.submit.price = price(mark * 13 / 10);
    venue.replace(crossing).unwrap();
    let receipt = chain.run(&venue);
    let events = poll(&mut venue, receipt);
    println!("crossing change: {events:?}");
    assert!(
        matches!(
            &events[..],
            [
                OrderEvent::CancelRejected { .. },
                OrderEvent::Rejected { .. }
            ]
        ),
        "{events:?}"
    );

    // And a cancel takes it off the book.
    venue
        .cancel(CancelOrderRequest {
            timestamp: 3,
            internal_order_id: InternalOrderId::from("test-order-2"),
            venue_order_id: None,
            actor_id: submit(Side::Buy).actor_id,
            instrument: params().instrument,
            side: Side::Buy,
        })
        .unwrap();
    let receipt = chain.run(&venue);
    let events = poll(&mut venue, receipt);
    println!("cancel: {events:?}");
    assert!(
        matches!(&events[..], [OrderEvent::CancelAccepted { .. }]),
        "{events:?}"
    );

    // A post-only buy above the market is refused with the exchange's reason.
    venue
        .submit(SubmitOrderRequest {
            internal_order_id: InternalOrderId::from("crossing"),
            price: price(mark * 13 / 10),
            ..submit(Side::Buy)
        })
        .unwrap();
    let receipt = chain.run(&venue);
    let events = poll(&mut venue, receipt);
    println!("crossing place: {events:?}");
    assert!(
        matches!(&events[..], [OrderEvent::Rejected { reason, .. }] if reason.message().contains("failed")),
        "{events:?}"
    );

    // An IOC buy through the market fills against the makers it reaches.
    venue
        .submit(SubmitOrderRequest {
            internal_order_id: InternalOrderId::from("ioc"),
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            price: price(mark * 13 / 10),
            quantity: 500.0,
            post_only: false,
            ..submit(Side::Buy)
        })
        .unwrap();
    let receipt = chain.run(&venue);
    let events = poll(&mut venue, receipt);
    println!("ioc: {events:?}");
    assert!(
        matches!(events.first(), Some(OrderEvent::Accepted { .. })),
        "{events:?}"
    );
    let filled: f64 = events
        .iter()
        .filter_map(|event| match event {
            OrderEvent::Filled { quantity, .. } => Some(*quantity),
            _ => None,
        })
        .sum();
    assert!(filled > 0.0, "{events:?}");
}
