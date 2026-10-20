#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // A read-only report of what a live resume would recover, for when recording
    // says it is starting from an empty book and does not say why.
    if std::env::args().any(|arg| arg == "--explain-seed") {
        return algo_mm_market_data::perpl::explain_seed_from_env();
    }
    algo_mm_market_data::perpl::run_from_env().await
}
