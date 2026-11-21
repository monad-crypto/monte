//! What a KURU2 venue reads from chain before it trades.
use super::*;
use crate::evm::abi::{encode_call, uint_word};
use crate::evm::signer::EvmLocalSigner;
use crate::kuru2::views::{self, MarketParams};
use crate::resting_at_startup::{RestingAtStartup, cancel_resting};

/// Read what a KURU2 market and account need before trading: the market's
/// scales and minimum, which account to trade, and that the signer may trade
/// it. Read-only; once every check has passed, the caller cancels what the
/// account rests with [`cancel_kuru2_resting_at_startup`].
pub fn fetch_kuru2_params(
    client: &KuruRpcTransactionClient,
    market_address: &str,
    account_id: Option<u64>,
    gas: Kuru2Gas,
) -> Result<KuruOrderBookParams, KuruClientError> {
    let call = |signature: &str, args: &[u128]| -> Result<Vec<u8>, KuruClientError> {
        let words: Vec<_> = args.iter().map(|arg| uint_word(*arg)).collect();
        Ok(client
            .rpc
            .eth_call(market_address, &encode_call(signature, &words))?)
    };
    let word = |data: &[u8], index: usize, field: &str| -> Result<u128, KuruClientError> {
        data.get(index * 32..index * 32 + 32)
            .and_then(word_to_u128)
            .ok_or_else(|| KuruClientError::new(format!("KURU2 {field} is missing or too large")))
    };
    let data = call(views::GET_MARKET_PARAMS, &[])?;
    let market = MarketParams::decode(|index| word(&data, index, "getMarketParams"))?;
    let price_precision = u64::try_from(market.price_precision)
        .map_err(|_| KuruClientError::new("KURU2 pricePrecision exceeds u64"))?;
    let size_precision = market.size_precision;
    let tick_size = u64::try_from(market.tick_size)
        .map_err(|_| KuruClientError::new("KURU2 tickSize exceeds u64"))?;
    let min_quote_notional = market.min_quote_notional;
    let quote_decimals = word(
        &call(views::QUOTE_TOKEN_DECIMALS, &[])?,
        0,
        "quoteTokenDecimals",
    )?;
    let base_size_multiplier = word(
        &call(views::BASE_SIZE_MULTIPLIER, &[])?,
        0,
        "baseSizeMultiplier",
    )?;
    let market_state = word(&call(views::MARKET_STATE, &[])?, 0, "marketState")?;
    if market_state != 0 {
        return Err(KuruClientError::new(format!(
            "KURU2 market {market_address} is not active (marketState {market_state})"
        )));
    }
    let base_decimals = (base_size_multiplier * size_precision).ilog10();

    let account_core =
        format!(
            "0x{}",
            hex::encode(call(views::ACCOUNT_CORE, &[])?.get(12..32).ok_or_else(|| {
                KuruClientError::new("KURU2 accountCore() returned no address")
            })?)
        );
    // AccountCore views take an address argument, so encode by hand.
    let core_call = |signature: &str, words: &[[u8; 32]]| -> Result<Vec<u8>, KuruClientError> {
        Ok(client
            .rpc
            .eth_call(&account_core, &encode_call(signature, words))?)
    };
    let mut signer = [0u8; 32];
    signer[12..].copy_from_slice(&parse_evm_address("signer", &client.address_hex())?);

    let root_of_signer = word(
        &core_call("rootAccountIdOf(address)", &[signer])?,
        0,
        "rootAccountIdOf",
    )?;
    let account_id = match account_id {
        Some(account_id) => account_id,
        None if root_of_signer != 0 => root_of_signer as u64,
        None => {
            return Err(KuruClientError::new(format!(
                "signer {} has no KURU2 account; deposit into AccountCore {account_core} \
                 first or configure venue.account_id",
                client.address_hex()
            )));
        }
    };
    ensure_u40("account_id", account_id)?;
    let trade_permission = word(&core_call("ACCOUNT_PERMISSION_TRADE()", &[])?, 0, "TRADE")?;
    let authorized = word(
        &core_call(
            "isAuthorizedAccountSignerById(uint40,address,uint32)",
            &[
                uint_word(u128::from(account_id)),
                signer,
                uint_word(trade_permission),
            ],
        )?,
        0,
        "isAuthorizedAccountSignerById",
    )? != 0;
    if !authorized {
        return Err(KuruClientError::new(format!(
            "signer {} may not trade KURU2 account {account_id}; grant it TRADE with \
             kuru2_onboard",
            client.address_hex()
        )));
    }

    let mut params = KuruOrderBookParams::new(
        price_precision,
        size_precision,
        base_decimals,
        u32::try_from(quote_decimals)
            .map_err(|_| KuruClientError::new("KURU2 quoteTokenDecimals exceeds u32"))?,
    );
    params.protocol = KuruProtocol::V2(Arc::new(Kuru2Context::new(
        account_id,
        market_address,
        tick_size,
        min_quote_notional,
        gas,
        SlotBook::with_occupants(&[]),
    )));
    Ok(params)
}

/// How KURU2 calls reach the chain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kuru2OrderEntry {
    /// Signed as trading-wallet intents and sent by Kuru Relay, which pays the
    /// gas. The signer must be an EIP-7702 delegated `KuruTradingWallet` with
    /// `TRADE` on the account.
    Relay,
    /// Sent as the signer's own transactions, paying its own gas.
    Direct,
}

impl Kuru2OrderEntry {
    /// The venue config's `order_entry`: `relay` (the default when unset)
    /// or `direct`.
    pub fn from_config(value: Option<&str>) -> Result<Self, KuruClientError> {
        // The setting moved from the environment to the venue config; one
        // left in a secrets file must not quietly disagree with it.
        if env::var_os("KURU2_ORDER_ENTRY").is_some() {
            return Err(KuruClientError::new(
                "KURU2_ORDER_ENTRY is no longer read; remove it and set venue.order_entry \
                 (relay or direct) in the runtime config",
            ));
        }
        match value {
            None | Some("relay") => Ok(Self::Relay),
            Some("direct") => Ok(Self::Direct),
            Some(other) => Err(KuruClientError::new(format!(
                "venue.order_entry must be relay or direct; got {other}"
            ))),
        }
    }
}

/// Extra trading keys, comma-separated, each granted `TRADE` on the same
/// account. Each one adds an intent in flight; see
/// `docs/architecture/kuru-relay.md`.
pub const ADDITIONAL_TRADING_KEYS: &str = "KURU2_ADDITIONAL_TRADING_KEYS";

/// Set up `entry` for the market in `params`. For Relay: check the signer
/// and every key in [`ADDITIONAL_TRADING_KEYS`] is a delegated trading wallet
/// that may trade the account, read each one's intent state, and log each
/// in. Read-only on chain, so it belongs with the checks before startup
/// cancels. Returns the additional keys' addresses, for the caller to lock.
pub fn connect_kuru2_order_entry(
    client: &mut KuruRpcTransactionClient,
    params: &KuruOrderBookParams,
    entry: Kuru2OrderEntry,
) -> Result<Vec<String>, KuruClientError> {
    let KuruProtocol::V2(context) = &params.protocol else {
        return Err(KuruClientError::new("not a KURU2 market"));
    };
    if entry == Kuru2OrderEntry::Direct {
        client.kuru2_relays = Vec::new();
        return Ok(Vec::new());
    }
    let mut signers = vec![client.signer.clone()];
    for key in env::var(ADDITIONAL_TRADING_KEYS)
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|key| !key.is_empty())
    {
        let signer = EvmLocalSigner::from_private_key_hex(key)
            .map_err(|error| KuruClientError::new(format!("{ADDITIONAL_TRADING_KEYS}: {error}")))?;
        if signers
            .iter()
            .any(|known| known.address() == signer.address())
        {
            return Err(KuruClientError::new(format!(
                "{ADDITIONAL_TRADING_KEYS} repeats trading key {}",
                signer.address_hex()
            )));
        }
        signers.push(signer);
    }
    let relays = signers
        .into_iter()
        .map(|signer| Kuru2Relay::connect(client, context, signer))
        .collect::<Result<Vec<_>, _>>()?;
    let additional = relays.iter().skip(1).map(Kuru2Relay::wallet).collect();
    client.kuru2_relays = relays;
    Ok(additional)
}

/// Cancel the orders the account already rests in the market, so every slot
/// starts free (see [`crate::resting_at_startup`]).
///
/// Sending directly, this refuses an account with transactions pending: one a
/// previous run left could still place an order after the cancels have
/// looked. Through Relay there is no account nonce to check, and less need:
/// the cancel's intent nonce is a later millisecond than any an earlier run
/// signed, so once it lands an intent still in flight from before reverts with
/// `NonceTooLow`. One that lands first is caught by the read-back after the
/// cancels, and every intent expires after `KURU_RELAY_DEADLINE_SECS` anyway.
pub fn cancel_kuru2_resting_at_startup(
    client: &mut KuruRpcTransactionClient,
    params: &KuruOrderBookParams,
) -> Result<(), KuruClientError> {
    let KuruProtocol::V2(context) = &params.protocol else {
        return Err(KuruClientError::new("not a KURU2 market"));
    };
    if client.kuru2_relays.is_empty() {
        // Kept, so the startup cancels and the live sender continue from it
        // rather than check again.
        client.startup_next_nonce = Some(next_nonce_none_pending(
            &client.rpc,
            &client.address_hex(),
            "KURU2",
        )?);
    }
    cancel_kuru2_resting_slots(client, context, "startup")?;
    Ok(())
}

/// Cancel every order the account rests in the market and confirm none is
/// left; `moment` (`startup`, `shutdown`) names the pass in logs and errors.
/// Returns how many cancels were sent.
pub(super) fn cancel_kuru2_resting_slots(
    client: &mut KuruRpcTransactionClient,
    context: &Kuru2Context,
    moment: &'static str,
) -> Result<usize, KuruClientError> {
    cancel_resting(
        &mut RestingSlots {
            client,
            market_address: &context.market_address,
            account_id: context.account_id,
            gas: context.gas,
            moment,
        },
        "KURU2",
        moment,
    )
    .map_err(|error| KuruClientError::new(error.message()))
}

/// An order the account rests in the market, by the slot that holds it.
#[derive(Debug)]
#[allow(dead_code)]
struct OccupiedSlot {
    slot: u8,
    order_id: u64,
}

/// The account's slots in the market at startup, cancelled with one
/// `replaceBySlotPacked` of empty ops. Slots are per account and market, and
/// only this market's are read: unlike the other venues, an order the account
/// rests in another KURU2 market does not stop startup.
struct RestingSlots<'a> {
    client: &'a mut KuruRpcTransactionClient,
    market_address: &'a str,
    account_id: u64,
    gas: Kuru2Gas,
    /// `startup` or `shutdown`: names the cancel call.
    moment: &'static str,
}

impl RestingAtStartup for RestingSlots<'_> {
    type Order = OccupiedSlot;

    fn resting_orders(&mut self) -> Result<Vec<OccupiedSlot>, ExecutionError> {
        let mut occupied = Vec::new();
        for slot in 0..slots::MAX_SLOTS {
            let data = self.client.rpc.eth_call(
                self.market_address,
                &encode_call(
                    views::GET_ORDER_ID,
                    &[
                        uint_word(u128::from(self.account_id)),
                        uint_word(u128::from(slot)),
                    ],
                ),
            )?;
            let order_id = data
                .get(..32)
                .and_then(word_to_u128)
                .and_then(|id| u64::try_from(id).ok())
                .ok_or_else(|| ExecutionError::new("KURU2 getOrderId is missing or too large"))?;
            if order_id != 0 {
                occupied.push(OccupiedSlot { slot, order_id });
            }
        }
        Ok(occupied)
    }

    fn cancel(&mut self, orders: &[OccupiedSlot]) -> Result<(), ExecutionError> {
        let ops: Vec<_> = orders
            .iter()
            .map(|order| packed_op(order.slot, 0, 0, 0))
            .collect();
        let id = InternalOrderId::new(format!("{}-cancel", self.moment));
        let client_order_id = client_order_id_word(&[&id]);
        let label = format!("{} cancel", self.moment);
        if !self.client.kuru2_relays.is_empty() {
            return self
                .client
                .relay_startup_call(&WalletIntent::Replace { ops }, client_order_id, &label)
                .map_err(|error| ExecutionError::new(error.to_string()));
        }
        let data = encode_replace(self.account_id, &ops, &client_order_id);
        self.client
            .send_startup_call(
                self.market_address,
                data,
                self.gas.packed(ops.len()),
                &label,
            )
            .map_err(|error| ExecutionError::new(error.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock_rpc::mock_rpc;
    use crate::resting_at_startup::cancel_resting_at_startup;
    use serde_json::{Value, json};

    const MARKET: &str = "0x2222222222222222222222222222222222222222";

    /// `getOrderId` for every slot: the given orders, and zero elsewhere.
    fn slot_reads(occupied: &[(u8, u64)]) -> Vec<(&'static str, Value)> {
        (0..slots::MAX_SLOTS)
            .map(|slot| {
                let order_id = occupied
                    .iter()
                    .find(|(occupied, _)| *occupied == slot)
                    .map_or(0, |(_, order_id)| *order_id);
                ("eth_call", json!({"result": format!("0x{order_id:064x}")}))
            })
            .collect()
    }

    /// Orders an earlier run left resting: cancelled in one packed call, then
    /// read back gone.
    #[test]
    fn cancels_the_slots_the_account_rests() {
        let mut script = slot_reads(&[(4, 700_001), (11, 700_002)]);
        script.extend([
            ("eth_getTransactionCount", json!({"result": "0x5"})),
            ("eth_getTransactionCount", json!({"result": "0x5"})),
            (
                "eth_sendRawTransactionSync",
                json!({"result": {"status": "0x1"}}),
            ),
        ]);
        script.extend(slot_reads(&[]));
        let (url, server) = mock_rpc(script);
        // Public test key, used only against the in-process mock RPC server.
        let mut client = KuruRpcTransactionClient::try_new(
            KuruRpcTransactionClientConfig::new(url, format!("{:064x}", 1))
                .with_chain_id(143)
                .with_fees(10, 1),
        )
        .unwrap();
        let gas = Kuru2Gas::default();
        let cancelled = cancel_resting_at_startup(
            &mut RestingSlots {
                client: &mut client,
                market_address: MARKET,
                account_id: 7,
                gas,
                moment: "startup",
            },
            "KURU2",
        )
        .unwrap();
        assert_eq!(cancelled, 2);
        let params = server.join().unwrap();
        // The send is the call after the slot reads and the nonce checks, and
        // carries an empty op for exactly the two occupied slots.
        let raw = params[usize::from(slots::MAX_SLOTS) + 2][0]
            .as_str()
            .unwrap()
            .to_owned();
        let id = InternalOrderId::new("startup-cancel");
        let data = encode_replace(
            7,
            &[packed_op(4, 0, 0, 0), packed_op(11, 0, 0, 0)],
            &client_order_id_word(&[&id]),
        );
        assert!(raw.contains(&hex::encode(data)), "{raw}");
        // The live sender continues after the cancel's nonce rather than ask a
        // node that may not have seen it yet.
        let next = client
            .live_nonces()
            .allocate(|| -> Result<u64, ()> { panic!("the nonce is known") });
        assert_eq!(next, Ok(6));
    }
}

#[cfg(test)]
mod order_entry_tests {
    use super::*;

    #[test]
    fn order_entry_defaults_to_relay_and_refuses_anything_else() {
        assert_eq!(
            Kuru2OrderEntry::from_config(None).unwrap(),
            Kuru2OrderEntry::Relay
        );
        assert_eq!(
            Kuru2OrderEntry::from_config(Some("direct")).unwrap(),
            Kuru2OrderEntry::Direct
        );
        assert!(Kuru2OrderEntry::from_config(Some("both")).is_err());
    }
}
