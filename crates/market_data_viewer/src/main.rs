mod apply;
mod config;
mod control;
mod http;
mod nats;
mod state;
mod strategy_log;
mod ui;

use anyhow::Result;
use config::{ViewerConfig, usage};
use http::serve_http;
use nats::{nats_worker, strategy_nats_worker};
use state::SharedState;
use std::{env, thread};

fn main() -> Result<()> {
    let config = ViewerConfig::from_env_and_args(env::args().skip(1))?;
    if config.show_help {
        println!("{}", usage());
        return Ok(());
    }
    println!(
        "market data viewer git_commit={}",
        env!("ALGO_MM_GIT_COMMIT")
    );

    let shared = SharedState::new(config.clone());
    let worker_state = shared.clone();
    let worker_config = config.clone();
    thread::spawn(move || nats_worker(worker_config, worker_state));
    let strategy_worker_state = shared.clone();
    let strategy_worker_config = config.clone();
    thread::spawn(move || strategy_nats_worker(strategy_worker_config, strategy_worker_state));

    serve_http(config, shared)
}

#[cfg(test)]
mod tests;
