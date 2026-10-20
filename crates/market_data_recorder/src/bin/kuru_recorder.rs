use anyhow::Result;

#[tokio::main]
async fn main() -> Result<()> {
    algo_mm_market_data::kuru::run_from_env().await
}
