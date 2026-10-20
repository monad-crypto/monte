use anyhow::Result;

#[tokio::main]
async fn main() -> Result<()> {
    algo_mm_market_data::coinbase::run_from_env().await
}
