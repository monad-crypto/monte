//! Why a Kuru transaction reverted. A receipt only says that it did, so a
//! reverted send is traced with `debug_traceTransaction` and its revert data is
//! decoded against the OrderBook and MarginAccount errors, KURU2's OrderBook,
//! AccountCore, and trading-wallet errors, `Error(string)`, and `Panic(uint256)`. Without revert data the tracer's own error is used (for
//! example `out of gas`). Tracing is best effort: when it fails the reason stays
//! the bare `transaction reverted`.

use super::*;
#[cfg(test)]
use algo_mm_execution::CANCEL_BATCH_ROLLBACK_REASON;

pub(super) const REVERTED_REASON: &str = "transaction reverted";
/// Bounds how long a reject waits on the trace before it is reported undecoded.
const TRACE_TIMEOUT: Duration = Duration::from_secs(2);

/// Custom errors from the Kuru OrderBook and MarginAccount ABIs (kuru-sdk `abi/`).
const KURU_ERRORS: &[&str] = &[
    "AlreadyInitialized()",
    "FeeCollectorNotChanged()",
    "InsufficientBalance()",
    "InsufficientLiquidity()",
    "InvalidInitialization()",
    "InvalidSpread()",
    "LengthMismatch()",
    "MarketFeeError()",
    "MarketStateError()",
    "NativeAssetInsufficient()",
    "NativeAssetMismatch()",
    "NativeAssetNotRequired()",
    "NativeAssetTransferFail()",
    "NewOwnerIsZeroAddress()",
    "NoHandoverRequest()",
    "NotInitializing()",
    "OnlyOwnerAllowedError()",
    "OnlyRouterAllowed()",
    "OnlyVaultAllowed()",
    "OnlyVerifiedMarketsAllowed()",
    "OrderAlreadyFilledOrCancelled()",
    "PostOnlyError()",
    "PriceError()",
    "ProtocolPaused()",
    "ProtocolStateNotChanged()",
    "ProvisionError()",
    "SizeError()",
    "SlippageExceeded()",
    "TickSizeError()",
    "TooMuchSizeFilled()",
    "Unauthorized()",
    "UnauthorizedCallContext()",
    "UpgradeFailed()",
    "WrongOrderTypeCancel()",
    "ZeroAddressNotAllowed()",
];

/// Custom errors KURU2's OrderBook and AccountCore add (SDK 0.2.0 ABI).
const KURU2_ERRORS: &[&str] = &[
    "AccountNotFound()",
    "AssetNotEnabled()",
    "BuilderApprovalExpired()",
    "BuilderApprovalNotFound()",
    "BuilderFeeTooHigh()",
    "BuilderReferralNotFound()",
    "BuilderReferralNotImproved()",
    "BuilderReferralTierMismatch()",
    "CannotAuthorizeOwner()",
    "DuplicatePackedReplaceSlot()",
    "InexactAssetTransfer()",
    "InvalidAuthority()",
    "InvalidBuilder()",
    "InvalidCollateral()",
    "InvalidExpireTime()",
    "InvalidMarketConfig()",
    "InvalidOwner()",
    "InvalidPackedReplaceOp()",
    "InvalidPostFillAction()",
    "InvalidPostFillQuote()",
    "InvalidPostFillReplacementSlot()",
    "InvalidPostFillReplacementWord()",
    "InvalidPostFillReplenishWord()",
    "InvalidReserveBatch()",
    "InvalidSignature()",
    "InvalidWithdrawalConfig()",
    "InvalidWithdrawalNonce()",
    "InvalidWithdrawalRecipient()",
    "MarketSizeError()",
    "OnlySpotRouter()",
    "OnlyVerifiedSpotOrderBook()",
    "OrderSideMismatch()",
    "OrderSlotOccupied()",
    "OwnershipTransferNotPending()",
    "PassiveLiquidityCrossesBook()",
    "PassiveShareRounding()",
    "PassiveZeroConversion()",
    "PositionNotFound()",
    "PostFillHookAccessDenied()",
    "Reentrancy()",
    "RootAccountRequired()",
    "SameAccount()",
    "SameRootRequired()",
    "SelfTrade()",
    "SpotFeesExceedProceeds()",
    "SpotMatchLifecycleError()",
    "SpotTokenNotEnabled()",
    "SubaccountLimitReached()",
    "TransientStorageCollision()",
    "Uint128Overflow()",
    "Uint96Overflow()",
    "WithdrawalLimiterAlreadyBound()",
    "WithdrawalNotConfigured()",
    "WithdrawalsFrozen()",
    "ZeroAddress()",
    "ZeroAmount()",
];

/// Custom errors of `KuruTradingWallet`, which a KURU2 call sent through Kuru
/// Relay runs inside, that the lists above lack (docs.kuru.io Relay errors).
const KURU2_WALLET_ERRORS: &[&str] = &[
    "DeadlineExpired()",
    "NonceTooFarInFuture()",
    "NonceTooLow()",
    "OrderIdBindingLengthMismatch()",
    "StaleAuthorizationEpoch()",
    "UnexpectedSlotOrderId()",
    "UnverifiedSpotMarket()",
];

/// Replace the bare revert reason on each event with the traced one. Batch
/// rollbacks keep their own reason, which cancel recovery matches on.
pub(super) fn annotate_reverted_events(
    events: Vec<KuruOrderEvent>,
    receipt: &KuruTransactionReceipt,
    rpc: &JsonRpc,
) -> Vec<KuruOrderEvent> {
    if receipt.success {
        return events;
    }
    match trace_revert_reason(rpc, &receipt.tx_hash) {
        Ok(reason) => with_revert_reason(events, &reason),
        Err(error) => {
            eprintln!(
                "failed to trace Kuru revert for {}: {error}",
                receipt.tx_hash
            );
            events
        }
    }
}

/// A fatal for a KURU2 intent that reverted with `StaleAuthorizationEpoch`: a
/// signer grant or revocation on the account changed the epoch every intent
/// signs, so each later send would revert too until the strategy restarts and
/// reads the new one.
pub(super) fn stale_authorization(
    events: &[KuruOrderEvent],
    tx_hash: &str,
) -> Option<KuruClientError> {
    events
        .iter()
        .any(|event| match event {
            KuruOrderEvent::Rejected { reason, .. }
            | KuruOrderEvent::CancelRejected { reason, .. } => {
                reason.ends_with("StaleAuthorizationEpoch()")
            }
            _ => false,
        })
        .then(|| {
            KuruClientError::new(format!(
                "KURU2 transaction {tx_hash} reverted with StaleAuthorizationEpoch: a signer was \
                 granted or revoked on this account. Restart the strategy so it signs the new \
                 authorization epoch."
            ))
        })
}

fn with_revert_reason(events: Vec<KuruOrderEvent>, decoded: &str) -> Vec<KuruOrderEvent> {
    let annotated = format!("{REVERTED_REASON}: {decoded}");
    events
        .into_iter()
        .map(|mut event| {
            if let KuruOrderEvent::Rejected { reason, .. }
            | KuruOrderEvent::CancelRejected { reason, .. } = &mut event
                && reason == REVERTED_REASON
            {
                reason.clone_from(&annotated);
            }
            event
        })
        .collect()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CallFrame {
    error: Option<String>,
    output: Option<String>,
    revert_reason: Option<String>,
}

fn trace_revert_reason(rpc: &JsonRpc, tx_hash: &str) -> Result<String, KuruClientError> {
    let frame: CallFrame = crate::evm::rpc::post_json_rpc_with_timeout(
        rpc.http(),
        rpc.url(),
        "debug_traceTransaction",
        json!([tx_hash, {"tracer": "callTracer", "tracerConfig": {"onlyTopCall": true}}]),
        Some(TRACE_TIMEOUT),
    )?
    .ok_or_else(|| KuruClientError::new("debug_traceTransaction returned no result"))?;
    Ok(describe_frame(&frame))
}

fn describe_frame(frame: &CallFrame) -> String {
    if let Some(reason) = frame.revert_reason.as_deref().filter(|r| !r.is_empty()) {
        return reason.to_owned();
    }
    let output = frame
        .output
        .as_deref()
        .and_then(|output| decode_hex_data(output).ok())
        .filter(|data| !data.is_empty());
    match (output, frame.error.as_deref()) {
        (Some(data), _) => decode_revert_data(&data),
        (None, Some(error)) if !error.is_empty() => error.to_owned(),
        _ => "no revert data".to_owned(),
    }
}

pub(super) fn decode_revert_data(data: &[u8]) -> String {
    let Some(selector) = data.get(..4) else {
        return format!("0x{}", hex::encode(data));
    };
    let args = &data[4..];
    if selector == function_selector("Error(string)") {
        if let Some(message) = abi_string(args) {
            return message;
        }
    } else if selector == function_selector("Panic(uint256)") {
        if let Some(code) = args.get(..32) {
            return format!("Panic(0x{})", hex::encode(code).trim_start_matches('0'));
        }
    } else if let Some(name) = KURU_ERRORS
        .iter()
        .chain(KURU2_ERRORS)
        .chain(KURU2_WALLET_ERRORS)
        .find(|signature| selector == function_selector(signature))
    {
        return (*name).to_owned();
    }
    format!("unknown error 0x{}", hex::encode(data))
}

/// The single dynamic `string` argument of `Error(string)`.
fn abi_string(args: &[u8]) -> Option<String> {
    let word = |at: usize| -> Option<usize> {
        let bytes = args.get(at..at + 32)?;
        if bytes[..24].iter().any(|byte| *byte != 0) {
            return None;
        }
        Some(u64::from_be_bytes(bytes[24..].try_into().ok()?) as usize)
    };
    let offset = word(0)?;
    let len = word(offset)?;
    let start = offset.checked_add(32)?;
    let bytes = args.get(start..start.checked_add(len)?)?;
    Some(String::from_utf8_lossy(bytes).into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn error_string(message: &str) -> Vec<u8> {
        let mut data = function_selector("Error(string)").to_vec();
        push_word_u128(&mut data, 32);
        push_word_u128(&mut data, message.len() as u128);
        let mut bytes = message.as_bytes().to_vec();
        bytes.resize(message.len().div_ceil(32) * 32, 0);
        data.extend(bytes);
        data
    }

    #[test]
    fn decodes_kuru_custom_errors() {
        assert_eq!(
            decode_revert_data(&function_selector("PostOnlyError()")),
            "PostOnlyError()"
        );
        assert_eq!(
            decode_revert_data(&function_selector("InsufficientBalance()")),
            "InsufficientBalance()"
        );
    }

    #[test]
    fn a_stale_authorization_epoch_is_fatal() {
        let rejected = |reason: &str| KuruOrderEvent::Rejected {
            timestamp: 1,
            internal_order_id: InternalOrderId::from("a"),
            reason: reason.to_owned(),
            transaction_hash: None,
        };
        let stale = rejected(&format!("{REVERTED_REASON}: StaleAuthorizationEpoch()"));
        let error = stale_authorization(&[stale], "0xaa").unwrap();
        assert!(error.message().contains("Restart the strategy"), "{error}");
        let other = rejected(&format!("{REVERTED_REASON}: NonceTooLow()"));
        assert!(stale_authorization(&[other], "0xaa").is_none());
    }

    /// Selectors from Kuru's Relay error appendix.
    #[test]
    fn decodes_trading_wallet_errors_relayed_calls_revert_with() {
        assert_eq!(
            decode_revert_data(&[0x09, 0xc0, 0x4c, 0x5a]),
            "StaleAuthorizationEpoch()"
        );
        assert_eq!(
            decode_revert_data(&[0xd2, 0x4d, 0x82, 0xa4]),
            "NonceTooLow()"
        );
    }

    #[test]
    fn decodes_error_string_and_panic() {
        assert_eq!(decode_revert_data(&error_string("too late")), "too late");
        let mut panic = function_selector("Panic(uint256)").to_vec();
        push_word_u128(&mut panic, 0x11);
        assert_eq!(decode_revert_data(&panic), "Panic(0x11)");
    }

    #[test]
    fn unknown_selectors_keep_their_bytes() {
        assert_eq!(
            decode_revert_data(&[0xde, 0xad, 0xbe, 0xef]),
            "unknown error 0xdeadbeef"
        );
        assert_eq!(decode_revert_data(&[0x01]), "0x01");
    }

    #[test]
    fn frame_prefers_revert_data_over_tracer_error() {
        let frame = CallFrame {
            error: Some("execution reverted".to_owned()),
            output: Some(format!(
                "0x{}",
                hex::encode(function_selector("SizeError()"))
            )),
            revert_reason: None,
        };
        assert_eq!(describe_frame(&frame), "SizeError()");
        let out_of_gas = CallFrame {
            error: Some("out of gas".to_owned()),
            output: Some("0x".to_owned()),
            revert_reason: None,
        };
        assert_eq!(describe_frame(&out_of_gas), "out of gas");
    }

    #[test]
    fn annotation_keeps_batch_rollback_reason() {
        let events = vec![
            KuruOrderEvent::Rejected {
                timestamp: 1,
                internal_order_id: InternalOrderId::from("submit"),
                reason: REVERTED_REASON.to_owned(),
                transaction_hash: None,
            },
            KuruOrderEvent::CancelRejected {
                timestamp: 1,
                internal_order_id: InternalOrderId::from("cancel"),
                reason: CANCEL_BATCH_ROLLBACK_REASON.to_owned(),
                transaction_hash: None,
            },
        ];
        let reasons: Vec<String> = with_revert_reason(events, "PostOnlyError()")
            .into_iter()
            .map(|event| match event {
                KuruOrderEvent::Rejected { reason, .. }
                | KuruOrderEvent::CancelRejected { reason, .. } => reason,
                other => format!("{other:?}"),
            })
            .collect();
        assert_eq!(
            reasons,
            vec![
                "transaction reverted: PostOnlyError()".to_owned(),
                CANCEL_BATCH_ROLLBACK_REASON.to_owned(),
            ]
        );
    }
}
