//! Periodic read-only wallet telemetry, independent of order processing.
use algo_mm_config::{HelloTradeNetworkConfig, RuntimeConfig, VenueConfig};
use algo_mm_venues::{
    evm::fees,
    hellotrade::HelloTradeNetwork,
    strategy_key,
    wallet_balances::{BalanceReader, BalanceSource, WalletBalance},
};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WalletSnapshot {
    pub address: String,
    pub balances: Vec<WalletBalance>,
    pub updated_unix_ms: Option<u64>,
    pub error: Option<String>,
}

/// The worker owns only a Weak reference; dropping the strategy ends polling.
#[derive(Clone, Debug)]
pub struct WalletMonitor(Arc<Mutex<WalletSnapshot>>);

impl WalletMonitor {
    pub fn start(config: &RuntimeConfig) -> Option<Self> {
        // Shadow runs without a signing key have no associated wallet.
        let address = strategy_key::from_env()
            .and_then(|key| strategy_key::address(&key))
            .ok()?;
        let state = Arc::new(Mutex::new(WalletSnapshot {
            address: address.clone(),
            balances: Vec::new(),
            updated_unix_ms: None,
            error: None,
        }));
        let weak = Arc::downgrade(&state);
        let config = config.clone();
        std::thread::Builder::new()
            .name("wallet-balances".into())
            .spawn(move || {
                // Build and use the blocking client only on this worker thread.
                let reader = balance_reader(&config, address);
                loop {
                    if weak.strong_count() == 0 {
                        break;
                    }
                    let result = reader
                        .as_ref()
                        .map_err(Clone::clone)
                        .and_then(|reader| reader.read().map_err(|e| e.to_string()));
                    let Some(state) = weak.upgrade() else {
                        break;
                    };
                    if let Ok(mut snapshot) = state.lock() {
                        match result {
                            Ok(balances) => {
                                snapshot.balances = balances;
                                snapshot.updated_unix_ms = Some(
                                    SystemTime::now()
                                        .duration_since(UNIX_EPOCH)
                                        .unwrap_or_default()
                                        .as_millis() as u64,
                                );
                                snapshot.error = None;
                            }
                            Err(_) => {
                                // Keep the last sample and timestamp, but mark it unavailable.
                                // Provider errors can contain sensitive request data.
                                snapshot.error = Some("Balance refresh failed".into());
                            }
                        }
                    }
                    drop(state);
                    std::thread::sleep(Duration::from_secs(30));
                }
            })
            .ok()?;
        Some(Self(state))
    }

    pub fn snapshot(&self) -> WalletSnapshot {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

fn balance_reader(config: &RuntimeConfig, address: String) -> Result<BalanceReader, String> {
    let required = |value: &Option<String>| {
        value
            .clone()
            .ok_or_else(|| "Missing market address".to_owned())
    };
    let source = match &config.venue {
        VenueConfig::Kuru(v) => BalanceSource::Kuru {
            market: required(&v.market_address)?,
        },
        VenueConfig::Kuru2(v) => BalanceSource::Kuru2 {
            market: required(&v.market_address)?,
            account_id: v.params.get("account_id").and_then(|v| v.as_u64()),
        },
        VenueConfig::Crystal(v) => BalanceSource::Crystal {
            market: required(&v.market_address)?,
            router: v
                .router_address
                .clone()
                .unwrap_or_else(|| algo_mm_venues::crystal::DEFAULT_ROUTER.into()),
            deposited: v.deposited_balances.ok_or("Missing balance source")?,
        },
        VenueConfig::Perpl(v) => {
            let instrument = v
                .instrument
                .as_ref()
                .ok_or("Missing instrument")?
                .to_string();
            BalanceSource::Perpl {
                exchange: v
                    .exchange_address
                    .clone()
                    .unwrap_or_else(|| algo_mm_venues::perpl::DEFAULT_EXCHANGE.into()),
                market_id: algo_mm_market_data::perpl::market_id(&instrument)
                    .ok_or("Unknown Perpl instrument")?,
                instrument,
            }
        }
        VenueConfig::HelloTrade(v) => BalanceSource::HelloTrade {
            api_url: match v.network.unwrap_or_default() {
                HelloTradeNetworkConfig::Mainnet => HelloTradeNetwork::Mainnet,
                HelloTradeNetworkConfig::Testnet => HelloTradeNetwork::Testnet,
            }
            .api_url()
            .into(),
            native_id: v.native_id.clone().ok_or("Missing HelloTrade instrument")?,
        },
    };
    let rpc_url = if matches!(source, BalanceSource::HelloTrade { .. }) {
        None
    } else {
        Some(
            fees::rpc_url_from_env(match &config.venue {
                VenueConfig::Kuru(_) | VenueConfig::Kuru2(_) => "Kuru",
                VenueConfig::Crystal(_) => "Crystal",
                _ => "Perpl",
            })
            .map_err(|_| "Missing balance RPC")?,
        )
    };
    BalanceReader::new(source, address, rpc_url).map_err(|e| e.to_string())
}
