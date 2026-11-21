//! How long the live loop spends on each envelope, from the moment it is read
//! off NATS until the loop is ready to read the next one: the parse, the
//! strategy cycles it sets off, and the venue work that follows them. Every
//! envelope is timed, not only those that produce actions, so the status line
//! shows the time a backlog builds from, not only `decision_ts` on action
//! records.
//!
//! Durations go into a log-scale histogram of eight buckets per doubling, so a
//! reported quantile is the upper edge of its bucket, at most 12.5% above the
//! true value, and never above the window's exact maximum. Each status line
//! reports the window since the previous one and starts a new window.

use std::fmt::Write as _;
use std::time::Duration;

/// Buckets per doubling of the duration, as a power of two.
const SUB_BUCKET_BITS: u32 = 3;
const SUB_BUCKETS: usize = 1 << SUB_BUCKET_BITS;
/// Enough doublings for any `u64` nanosecond count.
const BUCKETS: usize = 64 * SUB_BUCKETS;
const SLOW_NS: u64 = 1_000_000;
const VERY_SLOW_NS: u64 = 10_000_000;

pub(super) struct EnvelopeTimings {
    counts: Box<[u32; BUCKETS]>,
    count: u64,
    max_ns: u64,
    max_instrument: Option<String>,
    over_1ms: u64,
    over_10ms: u64,
}

impl Default for EnvelopeTimings {
    fn default() -> Self {
        Self {
            counts: Box::new([0; BUCKETS]),
            count: 0,
            max_ns: 0,
            max_instrument: None,
            over_1ms: 0,
            over_10ms: 0,
        }
    }
}

impl EnvelopeTimings {
    /// Count one envelope for `instrument` that took `elapsed`.
    pub(super) fn record(&mut self, elapsed: Duration, instrument: &str) {
        let ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        let bucket = &mut self.counts[bucket_index(ns)];
        *bucket = bucket.saturating_add(1);
        self.count += 1;
        if ns >= SLOW_NS {
            self.over_1ms += 1;
        }
        if ns >= VERY_SLOW_NS {
            self.over_10ms += 1;
        }
        if ns > self.max_ns || self.max_instrument.is_none() {
            self.max_ns = ns;
            self.max_instrument = Some(instrument.to_owned());
        }
    }

    /// Count one envelope's delivery: from the recorder's publish at
    /// `published_ns` to the loop reading it at `received_ns`. That is the
    /// NATS hop plus however long the loop took to wake or to finish the
    /// envelope before. Wall clocks, so it holds only on the recorder's host.
    pub(super) fn record_delivery(&mut self, published_ns: Option<u64>, received_ns: u64) {
        if let Some(published_ns) = published_ns {
            let elapsed = Duration::from_nanos(received_ns.saturating_sub(published_ns));
            self.record(elapsed, "");
        }
    }

    /// The window's delivery fields for the status line, then start a new
    /// window.
    pub(super) fn take_delivery_fields(&mut self) -> String {
        let fields = if self.count == 0 {
            "delivery_timed=0".to_owned()
        } else {
            format!(
                "delivery_timed={} delivery_p50_us={} delivery_p90_us={} delivery_p99_us={} delivery_max_us={}",
                self.count,
                micros(self.quantile_ns(0.50)),
                micros(self.quantile_ns(0.90)),
                micros(self.quantile_ns(0.99)),
                micros(self.max_ns),
            )
        };
        *self = Self::default();
        fields
    }

    /// The window's fields for the status line, then start a new window.
    pub(super) fn take_status_fields(&mut self) -> String {
        let mut fields = format!("envelopes_timed={}", self.count);
        if self.count > 0 {
            let _ = write!(
                fields,
                " envelope_p50_us={} envelope_p90_us={} envelope_p99_us={} envelope_max_us={} envelope_max_instrument={} envelopes_over_1ms={} envelopes_over_10ms={}",
                micros(self.quantile_ns(0.50)),
                micros(self.quantile_ns(0.90)),
                micros(self.quantile_ns(0.99)),
                micros(self.max_ns),
                self.max_instrument.as_deref().unwrap_or(""),
                self.over_1ms,
                self.over_10ms,
            );
        }
        *self = Self::default();
        fields
    }

    /// The upper edge of the bucket holding quantile `q`, capped at the
    /// window's maximum.
    fn quantile_ns(&self, q: f64) -> u64 {
        // The rank of the quantile, 1-based: the smallest count that covers
        // at least `q` of the window.
        let rank = ((q * self.count as f64).ceil() as u64).clamp(1, self.count);
        let mut seen = 0u64;
        for (index, &count) in self.counts.iter().enumerate() {
            seen += u64::from(count);
            if seen >= rank {
                return bucket_upper_ns(index).min(self.max_ns);
            }
        }
        self.max_ns
    }
}

/// Durations below `SUB_BUCKETS` ns each get their own bucket; above, each
/// doubling splits into `SUB_BUCKETS` equal buckets.
fn bucket_index(ns: u64) -> usize {
    if ns < SUB_BUCKETS as u64 {
        return ns as usize;
    }
    let octave = 63 - ns.leading_zeros();
    let shift = octave - SUB_BUCKET_BITS;
    let sub = (ns >> shift) as usize & (SUB_BUCKETS - 1);
    (octave - SUB_BUCKET_BITS + 1) as usize * SUB_BUCKETS + sub
}

/// The largest duration `bucket_index` puts in bucket `index`.
fn bucket_upper_ns(index: usize) -> u64 {
    if index < SUB_BUCKETS {
        return index as u64;
    }
    let shift = (index / SUB_BUCKETS - 1) as u32;
    let sub = (index % SUB_BUCKETS) as u64;
    let lower = (SUB_BUCKETS as u64 + sub) << shift;
    lower.saturating_add((1u64 << shift) - 1)
}

fn micros(ns: u64) -> u64 {
    ns.div_ceil(1_000)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_duration_falls_in_a_bucket_whose_edges_hold_it() {
        for ns in (0..10_000u64).chain([12_345, 999_999, 1_000_000, 47_000_000, u64::MAX]) {
            let index = bucket_index(ns);
            assert!(ns <= bucket_upper_ns(index), "{ns} above its bucket");
            if index > 0 {
                assert!(ns > bucket_upper_ns(index - 1), "{ns} below its bucket");
            }
        }
    }

    #[test]
    fn quantiles_are_within_an_eighth_of_the_true_value() {
        let mut timings = EnvelopeTimings::default();
        // 1..=1000 µs, one envelope each.
        for us in 1..=1_000u64 {
            timings.record(Duration::from_micros(us), "COINBASE.BTCUSD");
        }
        for (q, exact_us) in [(0.50, 500.0), (0.90, 900.0), (0.99, 990.0)] {
            let reported_us = timings.quantile_ns(q) as f64 / 1_000.0;
            assert!(
                reported_us >= exact_us && reported_us <= exact_us * 1.125,
                "q={q}: {reported_us} for {exact_us}"
            );
        }
    }

    #[test]
    fn status_fields_name_the_slowest_envelope_and_start_a_new_window() {
        let mut timings = EnvelopeTimings::default();
        timings.record(Duration::from_micros(40), "OKX.BTCUSDTP");
        timings.record(Duration::from_millis(21), "BINANCE.BTCUSDTP");
        timings.record(Duration::from_micros(1_500), "OKX.BTCUSDT");

        let fields = timings.take_status_fields();
        assert!(fields.starts_with("envelopes_timed=3 "), "{fields}");
        // The middle envelope's bucket edge, a little above its 1.5 ms.
        let p50_us = micros(bucket_upper_ns(bucket_index(1_500_000)));
        assert!(
            fields.contains(&format!("envelope_p50_us={p50_us} ")),
            "{fields}"
        );
        assert!(fields.contains("envelope_max_us=21000 "), "{fields}");
        assert!(
            fields.contains("envelope_max_instrument=BINANCE.BTCUSDTP "),
            "{fields}"
        );
        assert!(fields.contains("envelopes_over_1ms=2 "), "{fields}");
        assert!(fields.ends_with("envelopes_over_10ms=1"), "{fields}");

        assert_eq!(timings.take_status_fields(), "envelopes_timed=0");
    }

    #[test]
    fn delivery_fields_skip_envelopes_without_a_publish_time() {
        let mut deliveries = EnvelopeTimings::default();
        deliveries.record_delivery(Some(1_000_000), 1_130_000);
        deliveries.record_delivery(None, 1_130_000);
        // A publish stamped after the read, from clock skew, counts as zero.
        deliveries.record_delivery(Some(2_000_000), 1_000_000);

        let fields = deliveries.take_delivery_fields();
        assert!(fields.starts_with("delivery_timed=2 "), "{fields}");
        assert!(fields.ends_with(" delivery_max_us=130"), "{fields}");
        assert_eq!(deliveries.take_delivery_fields(), "delivery_timed=0");
    }
}
