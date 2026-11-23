fn main() -> anyhow::Result<()> {
    eprintln!("{}", algo_mm_core::startup_line!());
    algo_mm_market_data::segment_compaction::run_from_env()
}
