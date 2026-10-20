#[tokio::main]
async fn main() -> anyhow::Result<()> {
    algo_mm_market_data::binance::run_from_env().await
}
