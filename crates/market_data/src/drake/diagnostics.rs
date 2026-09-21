use super::*;

impl App {
    pub(super) fn record_unconfigured_market(&mut self, market_id: u64, event: &DecodedEvent) {
        let result = self.unconfigured_market_diagnostics.record(
            market_id,
            event.block_number,
            event.log_index,
        );
        if let Some(summary) = result.summary {
            Self::report_unconfigured_market_summary(&summary);
        }
        if result.first_seen_key {
            eprintln!(
                "Drake skipping unconfigured market {market_id} first seen at {}:{}; subsequent events summarized",
                event.block_number, event.log_index
            );
        }
    }

    pub(super) fn record_unknown_order(&mut self, order_id: u64, event: &DecodedEvent) {
        let result =
            self.unknown_order_diagnostics
                .record(order_id, event.block_number, event.log_index);
        if let Some(summary) = result.summary {
            Self::report_unknown_order_summary(&summary);
        }
        if result.first_seen_key {
            eprintln!(
                "Drake skipping event for unknown order {order_id} first seen at {}:{}; subsequent events summarized",
                event.block_number, event.log_index
            );
        }
    }

    pub(super) fn flush_diagnostics_due(&mut self) {
        if let Some(summary) = self.unconfigured_market_diagnostics.flush_due() {
            Self::report_unconfigured_market_summary(&summary);
        }
        if let Some(summary) = self.unknown_order_diagnostics.flush_due() {
            Self::report_unknown_order_summary(&summary);
        }
    }

    pub(super) fn flush_diagnostics(&mut self) {
        if let Some(summary) = self.unconfigured_market_diagnostics.flush() {
            Self::report_unconfigured_market_summary(&summary);
        }
        if let Some(summary) = self.unknown_order_diagnostics.flush() {
            Self::report_unknown_order_summary(&summary);
        }
    }

    /// Summaries reach here from three places: the interval flush inside
    /// `record`, the checkpoint-time `flush_due`, and the final `flush`. All of
    /// them must spool, so there is one reporting function per kind and no
    /// caller logs directly.
    fn report_unconfigured_market_summary(summary: &DiagnosticSummary<u64>) {
        log_diagnostic_summary("unconfigured markets", "market", summary);
        spool_diagnostic_summary("DRAKE", "unconfigured_market", summary);
    }

    fn report_unknown_order_summary(summary: &DiagnosticSummary<u64>) {
        log_diagnostic_summary("unknown orders", "order", summary);
        spool_diagnostic_summary("DRAKE", "unknown_order", summary);
    }
}

fn log_diagnostic_summary(label: &str, key_label: &str, summary: &DiagnosticSummary<u64>) {
    let keys = summary
        .keys
        .iter()
        .map(|key| format!("{key_label} {}={}", key.key, key.count))
        .collect::<Vec<_>>()
        .join(", ");
    eprintln!(
        "Drake skipped {} events for {label} over {}s: {}; blocks {}:{}..{}:{}",
        summary.total_count,
        summary.elapsed.as_secs(),
        keys,
        summary.first_block,
        summary.first_log_index,
        summary.last_block,
        summary.last_log_index
    );
}
