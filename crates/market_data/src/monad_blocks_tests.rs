use super::*;

/// A recorded `monadNewHeads` notification, trimmed to a few header fields.
const RECORDED: &str = r#"{"jsonrpc": "2.0", "method": "eth_subscription", "params": {"subscription": "0xe5e7e3cfdd0a90e6f8333decbcfe925a", "result": {"number": "0x6b97311", "blockId": "0xd8c0ef2e4ac88ea7fac6a3af08a3bc3efc992e59d2c0398f24d1a20c230e93eb", "commitState": "Proposed", "hash": "0x99dc37aedd5e41c5c6d9b3cf11d994a036dd16de58acf838ff1b28108c60889a", "parentHash": "0x44ded25ec9769bd2d74e124548881b74c45f6e8bbb9053ba5fad9ceae7f05873", "timestamp": "0x6acd1bab", "gasUsed": "0x5a8339"}}}"#;

fn head(number: u64, block_id: &str, state: CommitState) -> MonadHead {
    MonadHead {
        number,
        block_id: block_id.into(),
        hash: format!("hash-{block_id}"),
        parent_hash: String::new(),
        timestamp_s: number,
        state,
    }
}

fn observe_all(lifecycle: &mut BlockLifecycle, heads: &[MonadHead]) -> Vec<BlockEvent> {
    heads
        .iter()
        .flat_map(|head| lifecycle.observe(head.clone()))
        .collect()
}

#[test]
fn parses_recorded_notifications_for_its_subscription_only() {
    let head = parse_monad_head(RECORDED, "0xe5e7e3cfdd0a90e6f8333decbcfe925a")
        .unwrap()
        .unwrap();
    assert_eq!(head.number, 112_816_913);
    assert_eq!(head.state, CommitState::Proposed);
    assert_eq!(head.timestamp_s, 0x6acd1bab);
    assert!(head.block_id.starts_with("0xd8c0ef2e"));
    assert!(head.parent_hash.starts_with("0x44ded25e"));

    assert_eq!(parse_monad_head(RECORDED, "0xother").unwrap(), None);
    let response = r#"{"jsonrpc":"2.0","result":"0xe5e7e3cfdd0a90e6f8333decbcfe925a","id":1}"#;
    assert_eq!(
        parse_monad_head(response, "0xe5e7e3cfdd0a90e6f8333decbcfe925a").unwrap(),
        None
    );
}

#[test]
fn each_block_is_proposed_and_finalized_once() {
    let mut lifecycle = BlockLifecycle::default();
    let mut heads = Vec::new();
    for number in [10, 11] {
        let id = format!("b{number}");
        for state in [
            CommitState::Proposed,
            CommitState::Voted,
            CommitState::Proposed,
            CommitState::Finalized,
            CommitState::Verified,
            CommitState::Finalized,
        ] {
            heads.push(head(number, &id, state));
        }
    }
    assert_eq!(
        observe_all(&mut lifecycle, &heads),
        vec![
            BlockEvent::Proposed(head(10, "b10", CommitState::Proposed)),
            BlockEvent::Finalized(head(10, "b10", CommitState::Finalized)),
            BlockEvent::Proposed(head(11, "b11", CommitState::Proposed)),
            BlockEvent::Finalized(head(11, "b11", CommitState::Finalized)),
        ]
    );
    assert_eq!(lifecycle.finalized().unwrap().number, 11);
}

#[test]
fn a_competing_block_finalizing_abandons_the_other_proposal() {
    let mut lifecycle = BlockLifecycle::default();
    let events = observe_all(
        &mut lifecycle,
        &[
            head(12, "a", CommitState::Proposed),
            head(12, "b", CommitState::Proposed),
            head(13, "c", CommitState::Proposed),
            head(12, "b", CommitState::Finalized),
        ],
    );
    assert_eq!(
        events[3..],
        [
            BlockEvent::Abandoned {
                number: 12,
                block_id: "a".into()
            },
            BlockEvent::Finalized(head(12, "b", CommitState::Finalized)),
        ]
    );
    // The proposal above the finalized height is still pending.
    assert_eq!(
        lifecycle.observe(head(13, "c", CommitState::Finalized)),
        vec![BlockEvent::Finalized(head(13, "c", CommitState::Finalized))]
    );
}

#[test]
fn stale_and_skipped_notifications_produce_no_events() {
    let mut lifecycle = BlockLifecycle::default();
    observe_all(
        &mut lifecycle,
        &[
            head(15, "x", CommitState::Proposed),
            head(20, "z", CommitState::Finalized),
        ],
    );
    // Height 15's finalization was missed, not contradicted: no abandonment,
    // and nothing at or below the finalized height is reported again.
    assert!(
        observe_all(
            &mut lifecycle,
            &[
                head(15, "x", CommitState::Finalized),
                head(19, "y", CommitState::Proposed),
                head(20, "z", CommitState::Proposed),
            ]
        )
        .is_empty()
    );
    assert_eq!(
        lifecycle.observe_finalized_rpc(18, "h".into()),
        None,
        "an older RPC finalized head does not move backwards"
    );
    assert!(matches!(
        lifecycle.observe_finalized_rpc(25, "h".into()),
        Some(BlockEvent::Finalized(MonadHead { number: 25, .. }))
    ));
}

/// Live check against `RPC_URL` and `RPC_WEBSOCKET_URL`:
/// `cargo test -p algo-mm-market-data live_tracker -- --ignored`.
#[tokio::test]
#[ignore]
async fn live_tracker_follows_finalized_blocks() {
    let http = std::env::var("RPC_URL").unwrap();
    let ws = std::env::var("RPC_WEBSOCKET_URL").unwrap();
    let mut tracker =
        MonadBlockTracker::new(EvmRpcClient::new(http, Some(ws), 30).unwrap(), "live");
    let first = tracker.finalized_after(0).await.unwrap();
    let mut last = first;
    let mut proposed = 0;
    let started = std::time::Instant::now();
    while last < first + 10 {
        match tracker.next_event().await.unwrap() {
            BlockEvent::Proposed(_) => proposed += 1,
            BlockEvent::Finalized(head) => {
                assert!(head.number > last);
                last = head.number;
            }
            BlockEvent::Abandoned { .. } => {}
        }
    }
    assert!(proposed >= 9, "saw {proposed} proposals");
    assert!(started.elapsed() < Duration::from_secs(30));
}
