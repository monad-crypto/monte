// One thread, which polls epoll itself, so a message wakes it directly; on
// the multi-thread runtime a worker polled epoll and then woke it. The
// thread busy polls with MARKET_DATA_BUSY_POLL and pins with
// MARKET_DATA_PIN_CPU: see `algo_mm_market_data::feed_thread`.
fn main() -> anyhow::Result<()> {
    eprintln!("{}", algo_mm_core::startup_line!());
    algo_mm_market_data::feed_thread::run(algo_mm_market_data::upbit::run_from_env())
}
