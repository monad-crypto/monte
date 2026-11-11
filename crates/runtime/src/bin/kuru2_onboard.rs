//! Onboard a strategy's trading key for KURU2 through Kuru Relay: the owner
//! grants it `TRADE` on the owner's root account, and the key installs its
//! `KuruTradingWallet` delegation, in one Relay request that Relay pays for.
//!
//! ```text
//! kuru2_onboard --secrets-env onboard.env            # check and print the plan
//! kuru2_onboard --secrets-env onboard.env --submit   # carry it out
//! ```
//!
//! The env file holds `RPC_URL`, `KURU2_OWNER_PRIVATE_KEY`, and the
//! strategy's `STRATEGY_PRIVATE_KEY`. It holds the owner key, so keep it off
//! the trading host and pass it as a file, never as arguments. Optional:
//! `KURU_RELAY_URL`, `KURU_ACCOUNT_CORE`, `KURU_TRADING_WALLET_DELEGATE`.

use algo_mm_venues::evm::fees;
use algo_mm_venues::kuru::v2::onboard::{OnboardPlan, Onboarding};
use algo_mm_venues::strategy_key;
use std::env;
use std::process::ExitCode;

const OWNER_KEY: &str = "KURU2_OWNER_PRIVATE_KEY";
const USAGE: &str = "usage: kuru2_onboard --secrets-env PATH [--submit]";

fn main() -> ExitCode {
    match run(env::args().skip(1).collect()) {
        Ok(message) => {
            println!("{message}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: Vec<String>) -> Result<String, String> {
    let mut submit = false;
    let mut secrets = None;
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--submit" => submit = true,
            "--secrets-env" => secrets = Some(args.next().ok_or(USAGE)?),
            "--help" | "-h" => return Err(USAGE.to_owned()),
            other => return Err(format!("unknown argument {other}\n{USAGE}")),
        }
    }
    let secrets = secrets.ok_or(USAGE)?;
    dotenvy::from_path_override(&secrets).map_err(|error| format!("{secrets}: {error}"))?;
    let rpc_url = fees::rpc_url_from_env("Kuru").map_err(|error| error.to_string())?;
    let owner_key = env::var(OWNER_KEY)
        .ok()
        .filter(|key| !key.trim().is_empty())
        .ok_or_else(|| format!("{OWNER_KEY} is not set in {secrets}"))?;
    let trading_key = strategy_key::from_env()?;

    let onboarding = Onboarding::new(&rpc_url, None, None, &owner_key, &trading_key)
        .map_err(|error| error.to_string())?;
    let plan = onboarding.plan().map_err(|error| error.to_string())?;
    let summary = describe(&plan);
    if plan.is_done() {
        return Ok(format!("{summary}\nalready onboarded; nothing to do"));
    }
    if !submit {
        return Ok(format!(
            "{summary}\nnothing sent; rerun with --submit to onboard"
        ));
    }
    let outcome = onboarding
        .execute(&plan)
        .map_err(|error| format!("{summary}\n{error}"))?;
    Ok(format!(
        "{summary}\nonboarded in {}; account {} authorization epoch is now {}.\n\
         Set \"account_id\": {} in the strategy's venue config and restart any strategy \
         already trading this account: its signed orders now revert.",
        outcome.tx_hash, plan.account_id, outcome.authorization_epoch, plan.account_id
    ))
}

fn describe(plan: &OnboardPlan) -> String {
    let todo = match (plan.needs_delegation, plan.needs_grant) {
        (true, _) => "delegate to KuruTradingWallet and grant TRADE",
        (false, true) => "grant TRADE (already delegated)",
        (false, false) => "nothing",
    };
    format!(
        "chain {}\nowner {} (account {})\ntrading wallet {}\nto do: {todo}",
        plan.chain_id, plan.owner, plan.account_id, plan.trading_wallet
    )
}
