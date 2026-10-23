use anyhow::Result;

#[tokio::main]
async fn main() -> Result<()> {
    eprintln!("{}", algo_mm_core::startup_line!());
    algo_mm_market_data::kuru::run_from_env().await
}
