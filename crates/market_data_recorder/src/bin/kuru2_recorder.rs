#[tokio::main]
async fn main() -> anyhow::Result<()> {
    algo_mm_market_data::kuru2::run_from_env().await
}
