use anyhow::Result;

#[tokio::main]
async fn main() -> Result<()> {
    eprintln!(
        "{} git_commit={}",
        env!("CARGO_BIN_NAME"),
        env!("ALGO_MM_GIT_COMMIT")
    );
    algo_mm_market_data::coinbase::run_from_env().await
}
