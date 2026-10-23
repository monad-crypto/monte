//! EIP-1559 fees and the RPC endpoint, as the on-chain venues read them from a
//! strategy's `--secrets-env` file.
//!
//! The names are the same on every venue because the file is already scoped
//! to one strategy on one venue. The venue-prefixed names they replace
//! (`KURU_RPC_URL`, `CRYSTAL_MAX_FEE_PER_GAS_WEI`, ...) are still read, with a
//! warning, so existing files keep working.
//!
//! Monad charges `gas_limit * min(max_fee, base_fee + priority_fee)`. Either
//! cap may be fixed; an unset one follows `eth_gasPrice`, which a background
//! thread refreshes so sends never wait on it.

use super::EvmError;
use super::rpc::JsonRpc;
use serde_json::json;
use std::env;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::thread;
use std::time::Duration;

pub const RPC_URL: &str = "RPC_URL";
pub const MAX_FEE_PER_GAS_WEI: &str = "MAX_FEE_PER_GAS_WEI";
pub const MAX_PRIORITY_FEE_PER_GAS_WEI: &str = "MAX_PRIORITY_FEE_PER_GAS_WEI";

const GAS_PRICE_REFRESH: Duration = Duration::from_secs(1);

/// The RPC endpoint from `RPC_URL`, or the venue's old `<venue>_RPC_URL`.
pub fn rpc_url_from_env(venue: &str) -> Result<String, EvmError> {
    rpc_url(venue, &process_env)
}

fn rpc_url(venue: &str, lookup: &Lookup) -> Result<String, EvmError> {
    var(RPC_URL, venue, lookup)?.ok_or_else(|| {
        EvmError::new(format!(
            "{RPC_URL} is not set; add it to the --secrets-env file"
        ))
    })
}

/// Fee caps a strategy fixes; an unset cap follows the network gas price.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FeeCaps {
    pub max_fee_per_gas_wei: Option<u128>,
    pub max_priority_fee_per_gas_wei: Option<u128>,
}

impl FeeCaps {
    pub fn fixed(max_fee_per_gas_wei: u128, max_priority_fee_per_gas_wei: u128) -> Self {
        Self {
            max_fee_per_gas_wei: Some(max_fee_per_gas_wei),
            max_priority_fee_per_gas_wei: Some(max_priority_fee_per_gas_wei),
        }
    }

    /// `MAX_FEE_PER_GAS_WEI` and `MAX_PRIORITY_FEE_PER_GAS_WEI`, or the
    /// venue's old prefixed names.
    pub fn from_env(venue: &str) -> Result<Self, EvmError> {
        Self::from_lookup(venue, &process_env)
    }

    fn from_lookup(venue: &str, lookup: &Lookup) -> Result<Self, EvmError> {
        let caps = Self {
            max_fee_per_gas_wei: wei(MAX_FEE_PER_GAS_WEI, venue, lookup)?,
            max_priority_fee_per_gas_wei: wei(MAX_PRIORITY_FEE_PER_GAS_WEI, venue, lookup)?,
        };
        caps.validate()?;
        Ok(caps)
    }

    pub fn validate(&self) -> Result<(), EvmError> {
        if self.max_fee_per_gas_wei == Some(0) {
            return Err(EvmError::new(format!(
                "{MAX_FEE_PER_GAS_WEI} must be above 0"
            )));
        }
        if let (Some(max_fee), Some(priority_fee)) =
            (self.max_fee_per_gas_wei, self.max_priority_fee_per_gas_wei)
            && priority_fee > max_fee
        {
            return Err(EvmError::new(format!(
                "{MAX_PRIORITY_FEE_PER_GAS_WEI} {priority_fee} is above \
                 {MAX_FEE_PER_GAS_WEI} {max_fee}"
            )));
        }
        Ok(())
    }

    fn is_fixed(&self) -> bool {
        self.max_fee_per_gas_wei.is_some() && self.max_priority_fee_per_gas_wei.is_some()
    }
}

/// The fees each transaction is signed with: the fixed caps, filled in from a
/// cached gas price where a cap is unset.
pub(crate) struct GasFees {
    caps: FeeCaps,
    /// Latest `eth_gasPrice`; `None` when both caps are fixed.
    gas_price_wei: Option<Arc<AtomicU64>>,
}

impl GasFees {
    /// Fetches the gas price once, then refreshes it in the background until
    /// this is dropped. No RPC when both caps are fixed.
    pub(crate) fn start(caps: FeeCaps, rpc: &JsonRpc) -> Result<Self, EvmError> {
        caps.validate()?;
        let gas_price_wei = if caps.is_fixed() {
            None
        } else {
            Some(gas_price_cache(rpc)?)
        };
        Ok(Self {
            caps,
            gas_price_wei,
        })
    }

    /// `(max_fee_per_gas, max_priority_fee_per_gas)` in wei.
    pub(crate) fn current(&self) -> (u128, u128) {
        let gas_price = || {
            self.gas_price_wei
                .as_ref()
                .map_or(0, |wei| u128::from(wei.load(Ordering::Relaxed)))
        };
        match (
            self.caps.max_fee_per_gas_wei,
            self.caps.max_priority_fee_per_gas_wei,
        ) {
            (Some(max_fee), Some(priority_fee)) => (max_fee, priority_fee),
            // A tip equal to the cap would pay the cap on every transaction;
            // pay the network price, never above the cap.
            (Some(max_fee), None) => {
                let price = gas_price().min(max_fee);
                (price, price)
            }
            (None, Some(priority_fee)) => (gas_price().max(priority_fee), priority_fee),
            (None, None) => (gas_price(), gas_price()),
        }
    }
}

fn gas_price_cache(rpc: &JsonRpc) -> Result<Arc<AtomicU64>, EvmError> {
    let wei = Arc::new(AtomicU64::new(fetch_gas_price(rpc)?));
    let (rpc, cache) = (rpc.clone(), Arc::downgrade(&wei));
    thread::spawn(move || refresh_gas_price(&rpc, cache));
    Ok(wei)
}

fn refresh_gas_price(rpc: &JsonRpc, cache: Weak<AtomicU64>) {
    loop {
        thread::sleep(GAS_PRICE_REFRESH);
        let Some(cache) = cache.upgrade() else {
            return;
        };
        match fetch_gas_price(rpc) {
            Ok(wei) => cache.store(wei, Ordering::Relaxed),
            Err(error) => eprintln!("gas price refresh failed; keeping last value: {error}"),
        }
    }
}

fn fetch_gas_price(rpc: &JsonRpc) -> Result<u64, EvmError> {
    let wei = rpc.hex_u128("eth_gasPrice", json!([]))?;
    u64::try_from(wei).map_err(|_| EvmError::new(format!("gas price {wei} exceeds u64")))
}

/// Reads one variable: `Ok(None)` when unset or blank.
type Lookup = dyn Fn(&str) -> Result<Option<String>, EvmError>;

fn wei(name: &str, venue: &str, lookup: &Lookup) -> Result<Option<u128>, EvmError> {
    var(name, venue, lookup)?
        .map(|value| {
            value.trim().parse::<u128>().map_err(|_| {
                EvmError::new(format!(
                    "{name} must be an integer number of wei, got {value}"
                ))
            })
        })
        .transpose()
}

/// `name`, else the old `<VENUE>_<name>`. Both set to different values is an
/// error rather than a silent pick, since either could be the stale one.
fn var(name: &str, venue: &str, lookup: &Lookup) -> Result<Option<String>, EvmError> {
    let old = format!("{}_{name}", venue.to_ascii_uppercase());
    match (lookup(name)?, lookup(&old)?) {
        (Some(value), Some(old_value)) if value != old_value => Err(EvmError::new(format!(
            "{name} and {old} are both set and differ; keep only {name}"
        ))),
        (Some(value), _) => Ok(Some(value)),
        (None, Some(old_value)) => {
            eprintln!("{old} is deprecated; rename it to {name} in the --secrets-env file");
            Ok(Some(old_value))
        }
        (None, None) => Ok(None),
    }
}

fn process_env(name: &str) -> Result<Option<String>, EvmError> {
    match env::var(name) {
        Ok(value) if value.trim().is_empty() => Ok(None),
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(EvmError::new(format!("{name} is not valid UTF-8: {error}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock_rpc::mock_rpc;

    fn fees(caps: FeeCaps, gas_price: u64) -> GasFees {
        GasFees {
            caps,
            gas_price_wei: Some(Arc::new(AtomicU64::new(gas_price))),
        }
    }

    fn caps(max_fee: Option<u128>, priority_fee: Option<u128>) -> FeeCaps {
        FeeCaps {
            max_fee_per_gas_wei: max_fee,
            max_priority_fee_per_gas_wei: priority_fee,
        }
    }

    #[test]
    fn unset_caps_follow_the_gas_price() {
        assert_eq!(fees(caps(Some(100), Some(2)), 50).current(), (100, 2));
        assert_eq!(fees(caps(None, None), 50).current(), (50, 50));
        assert_eq!(fees(caps(None, Some(2)), 50).current(), (50, 2));
        assert_eq!(fees(caps(None, Some(80)), 50).current(), (80, 80));
    }

    #[test]
    fn a_max_fee_alone_caps_the_gas_price_rather_than_paying_it() {
        assert_eq!(fees(caps(Some(100), None), 50).current(), (50, 50));
        assert_eq!(fees(caps(Some(100), None), 300).current(), (100, 100));
    }

    #[test]
    fn caps_are_validated() {
        assert!(caps(Some(0), None).validate().is_err());
        assert!(caps(Some(1), Some(2)).validate().is_err());
        assert!(caps(Some(2), Some(2)).validate().is_ok());
        assert!(caps(None, Some(2)).validate().is_ok());
    }

    #[test]
    fn fixed_caps_never_query_the_gas_price() {
        let rpc = JsonRpc::new("http://127.0.0.1:0", None).unwrap();
        let fees = GasFees::start(FeeCaps::fixed(100, 2), &rpc).unwrap();
        assert_eq!(fees.current(), (100, 2));
    }

    #[test]
    fn start_caches_the_gas_price() {
        let (url, server) = mock_rpc(vec![("eth_gasPrice", json!({"result": "0x64"}))]);
        let fees = GasFees::start(FeeCaps::default(), &JsonRpc::new(url, None).unwrap()).unwrap();
        server.join().unwrap();

        // The server is gone, so any further RPC would fail.
        assert_eq!(fees.current(), (100, 100));
        assert_eq!(fees.current(), (100, 100));
    }

    #[test]
    fn names_are_shared_with_the_old_prefixed_names_as_fallback() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |name: &str| {
                Ok(pairs
                    .iter()
                    .find(|(key, _)| *key == name)
                    .map(|(_, value)| (*value).to_owned()))
            }
        };

        assert!(rpc_url("Kuru", &env(&[])).is_err());
        assert_eq!(
            FeeCaps::from_lookup("Kuru", &env(&[])).unwrap(),
            FeeCaps::default()
        );
        let old = env(&[("KURU_RPC_URL", "http://old")]);
        assert_eq!(rpc_url("Kuru", &old).unwrap(), "http://old");
        let both = env(&[("RPC_URL", "http://a"), ("KURU_RPC_URL", "http://a")]);
        assert_eq!(rpc_url("Kuru", &both).unwrap(), "http://a");
        let differ = env(&[("RPC_URL", "http://new"), ("KURU_RPC_URL", "http://old")]);
        let error = rpc_url("Kuru", &differ).unwrap_err().to_string();
        assert!(error.contains("both set and differ"), "{error}");

        let mixed = env(&[
            ("MAX_FEE_PER_GAS_WEI", "100"),
            ("CRYSTAL_MAX_PRIORITY_FEE_PER_GAS_WEI", "2"),
        ]);
        assert_eq!(
            FeeCaps::from_lookup("Crystal", &mixed).unwrap(),
            FeeCaps::fixed(100, 2)
        );
        let inverted = env(&[
            ("MAX_FEE_PER_GAS_WEI", "1"),
            ("MAX_PRIORITY_FEE_PER_GAS_WEI", "2"),
        ]);
        assert!(FeeCaps::from_lookup("Crystal", &inverted).is_err());
        let garbled = env(&[("MAX_FEE_PER_GAS_WEI", "lots")]);
        assert!(FeeCaps::from_lookup("Crystal", &garbled).is_err());
    }
}
