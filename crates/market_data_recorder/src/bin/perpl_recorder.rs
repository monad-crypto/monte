#[tokio::main]
async fn main() -> anyhow::Result<()> {
    eprintln!(
        "{} git_commit={}",
        env!("CARGO_BIN_NAME"),
        env!("ALGO_MM_GIT_COMMIT")
    );

    // A read-only report of what a live resume would recover, for when recording
    // says it is starting from an empty book and does not say why.
    if std::env::args().any(|arg| arg == "--explain-seed") {
        return algo_mm_market_data::perpl::explain_seed_from_env();
    }
    // Read the archived books back and compare them to the contract. A
    // backfill that seeded wrong produces ordinary-looking segments, so this
    // is what tells a good chunk from a bad one.
    if std::env::args().any(|arg| arg == "--verify-snapshots") {
        return algo_mm_market_data::perpl::verify_snapshots_from_env().await;
    }
    algo_mm_market_data::perpl::run_from_env().await
}
