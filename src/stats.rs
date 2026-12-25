//! Counters and the report printed after a finished run.
//!
//! Latency is a per-worker HdrHistogram, merged once at the end. That replaces
//! the old `Vec<u64>` that was fully sorted after the run. Interval series
//! use a coarser histogram so a long `--interval` run does not keep a
//! nanosecond histogram per bucket.

use crate::cli::Transport;
use crate::wire::Outcome;
use hdrhistogram::Histogram;
use serde::Serialize;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Tally {
    pub successful: u64,
    pub failed: u64,
    pub missing_reply: u64,
    pub missing_reply_2xx: u64,
    pub rdma_receipts: u64,
    /// GETs whose bytes did not match the key-specific image. Also counted
    /// in `failed`. Zero when `--verify` is off.
    pub verify_failures: u64,
}

impl Tally {
    pub fn merge(&mut self, other: Self) {
        self.successful += other.successful;
        self.failed += other.failed;
        self.missing_reply += other.missing_reply;
        self.missing_reply_2xx += other.missing_reply_2xx;
        self.rdma_receipts += other.rdma_receipts;
        self.verify_failures += other.verify_failures;
    }

    pub fn account_outcome(&mut self, outcome: &Outcome) {
        if outcome.is_success() {
            self.successful += 1;
            // Only an RDMA `Success` carries a receipt. An HTTP transfer does not.
            if outcome.had_receipt() {
                self.rdma_receipts += 1;
            }
            return;
        }
        self.failed += 1;
        if outcome.is_missing_reply() {
            self.missing_reply += 1;
        }
        if outcome.is_2xx_missing_reply() {
            self.missing_reply_2xx += 1;
        }
        if outcome.is_verify_mismatch() {
            self.verify_failures += 1;
        }
        if outcome.had_receipt() {
            self.rdma_receipts += 1;
        }
    }

    pub fn account_transport_error(&mut self) {
        self.failed += 1;
    }
}

/// Exit status of a run that finished (init already succeeded).
///
/// RDMA exits 2 when no operation succeeded, nothing carried an RDMA receipt,
/// or any 2xx omitted `x-amz-rdma-reply`. HTTP does not use the receipt rule:
/// it exits 2 only when no transfer succeeded. Any `--verify` mismatch exits
/// 2 on both transports, including when other operations succeeded.
pub fn finish_code(transport: Transport, tally: &Tally) -> i32 {
    if tally.verify_failures > 0 {
        return 2;
    }
    match transport {
        Transport::Rdma => {
            if tally.successful == 0 || tally.rdma_receipts == 0 || tally.missing_reply_2xx > 0 {
                2
            } else {
                0
            }
        }
        Transport::Http => {
            if tally.successful == 0 {
                2
            } else {
                0
            }
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct LatencyReport {
    pub min_ms: f64,
    pub mean_ms: f64,
    pub p50_ms: f64,
    pub p90_ms: f64,
    pub p99_ms: f64,
    #[serde(rename = "p99.9_ms")]
    pub p99_9_ms: f64,
    pub max_ms: f64,
}

impl LatencyReport {
    fn zero() -> Self {
        Self {
            min_ms: 0.0,
            mean_ms: 0.0,
            p50_ms: 0.0,
            p90_ms: 0.0,
            p99_ms: 0.0,
            p99_9_ms: 0.0,
            max_ms: 0.0,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Report {
    pub operation: String,
    pub transport: String,
    /// `nixl` or `cuobject` on RDMA runs. Absent for HTTP.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rdma_backend: Option<String>,
    pub size_bytes: u64,
    pub size: String,
    pub concurrency: usize,
    pub active_workers_end: usize,
    pub quarantined_windows: usize,
    pub replacement_windows: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response_headers: Option<LatencyReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response_drain: Option<LatencyReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_acquire: Option<LatencyReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_release: Option<LatencyReport>,
    pub duration_secs: f64,
    pub successful_ops: u64,
    pub failed_ops: u64,
    pub missing_reply: u64,
    pub missing_reply_2xx: u64,
    pub rdma_receipts: u64,
    pub verify_failures: u64,
    pub client_id: String,
    pub throughput_mib_s: f64,
    pub throughput: String,
    pub objects_per_sec: f64,
    pub latency: LatencyReport,
    /// HTTP GET time-to-first-byte. Absent for PUT and for RDMA, whose body
    /// stays empty because the object moves out of band.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ttfb: Option<LatencyReport>,
    /// Present when `--interval` was set, even if no operation completed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub intervals: Option<Vec<IntervalReport>>,
    /// Present when `--interval-trim` kept at least one interval.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub steady_state: Option<SteadyState>,
    pub exit_code: i32,
}

/// One closed interval. Rates use that interval's own duration, so a short
/// tail bucket is not treated as a full step.
#[derive(Debug, Clone, Serialize)]
pub struct IntervalReport {
    pub index: u64,
    pub start_secs: f64,
    pub end_secs: f64,
    pub ops: u64,
    pub errors: u64,
    pub verify_failures: u64,
    pub ops_per_sec: f64,
    pub mib_per_s: f64,
    pub p50_ms: f64,
    pub p99_ms: f64,
}

/// Throughput and latency after dropping `trimmed_each_end` intervals from
/// both sides of the series. Percentiles are merged from those buckets, not
/// an average of the per-interval percentiles.
#[derive(Debug, Clone, Serialize)]
pub struct SteadyState {
    pub trimmed_each_end: u32,
    pub intervals: u64,
    pub duration_secs: f64,
    pub successful_ops: u64,
    pub errors: u64,
    pub verify_failures: u64,
    pub ops_per_sec: f64,
    pub throughput_mib_s: f64,
    pub throughput: String,
    pub p50_ms: f64,
    pub p99_ms: f64,
}

pub fn report(
    operation: &str,
    transport: Transport,
    rdma_backend: Option<&str>,
    size_bytes: u64,
    concurrency: usize,
    elapsed: Duration,
    tally: &Tally,
    latency: &Histogram<u64>,
    ttfb: Option<&Histogram<u64>>,
    intervals: Option<Vec<IntervalReport>>,
    steady_state: Option<SteadyState>,
    client_id: &str,
) -> Report {
    let secs = elapsed.as_secs_f64();
    let good_bytes = tally.successful.saturating_mul(size_bytes);
    let mib_s = mib_per_sec(good_bytes, secs);
    let ops_s = if secs > 0.0 {
        tally.successful as f64 / secs
    } else {
        0.0
    };
    Report {
        operation: operation.to_string(),
        transport: transport.as_str().to_string(),
        rdma_backend: rdma_backend.map(str::to_string),
        size_bytes,
        size: crate::size::format_bytes(size_bytes),
        concurrency,
        active_workers_end: concurrency,
        quarantined_windows: 0,
        replacement_windows: 0,
        response_headers: None,
        response_drain: None,
        token_acquire: None,
        token_release: None,
        duration_secs: secs,
        successful_ops: tally.successful,
        failed_ops: tally.failed,
        missing_reply: tally.missing_reply,
        missing_reply_2xx: tally.missing_reply_2xx,
        rdma_receipts: tally.rdma_receipts,
        verify_failures: tally.verify_failures,
        client_id: client_id.to_string(),
        throughput_mib_s: mib_s,
        throughput: format_throughput(mib_s),
        objects_per_sec: ops_s,
        latency: latency_view(latency),
        ttfb: ttfb.filter(|hist| !hist.is_empty()).map(latency_view),
        intervals,
        steady_state,
        exit_code: finish_code(transport, tally),
    }
}

/// Overall latency histogram: 1 ns to 1 hour, 3 significant figures.
/// One per worker, merged at the end. A sample outside the range is clamped.
pub fn latency_histogram() -> Histogram<u64> {
    Histogram::new_with_bounds(1, 3_600_000_000_000, 3).expect("latency histogram bounds")
}

/// Interval histogram. 2 significant figures from 1 ns to 60 s, which is
/// enough for a p50/p99 trace and about an order of magnitude smaller than
/// the run histogram. A one-hour series at 1 s is tens of megabytes, not
/// hundreds.
pub fn interval_histogram() -> Histogram<u64> {
    Histogram::new_with_bounds(1, 60_000_000_000, 2).expect("interval histogram bounds")
}

pub fn record_ns(hist: &mut Histogram<u64>, ns: u64) {
    hist.saturating_record(ns);
}

/// Index of the interval that contains `completed`, relative to `start`.
pub fn interval_index(completed: Instant, start: Instant, step: Duration) -> u64 {
    let delta = completed.saturating_duration_since(start).as_nanos();
    let step = step.as_nanos().max(1);
    (delta / step) as u64
}

/// Counters for one interval while workers are still running.
pub struct IntervalBucket {
    pub ops: u64,
    pub errors: u64,
    pub verify_failures: u64,
    pub bytes: u64,
    pub latency: Histogram<u64>,
}

impl IntervalBucket {
    pub fn new() -> Self {
        Self {
            ops: 0,
            errors: 0,
            verify_failures: 0,
            bytes: 0,
            latency: interval_histogram(),
        }
    }

    pub fn merge(&mut self, other: Self) {
        self.ops += other.ops;
        self.errors += other.errors;
        self.verify_failures += other.verify_failures;
        self.bytes += other.bytes;
        // Same bounds by construction. A mismatch is a programming error.
        self.latency
            .add(&other.latency)
            .expect("interval histograms share bounds");
    }
}

/// Turn per-worker interval buckets into the series and, when `trim` leaves
/// a middle, the steady-state summary.
///
/// Idle intervals are omitted. A bucket that starts at or after `elapsed`
/// (a sample that landed exactly on the deadline) is folded into the previous
/// bucket so the tail does not become a zero-width row.
pub fn finalize_intervals(
    mut buckets: BTreeMap<u64, IntervalBucket>,
    step: Duration,
    elapsed: Duration,
    trim: u32,
) -> (Vec<IntervalReport>, Option<SteadyState>) {
    if let Some((&index, _)) = buckets.iter().next_back() {
        let start_ns = step.as_nanos().saturating_mul(u128::from(index));
        if start_ns >= elapsed.as_nanos() && buckets.len() >= 2 {
            if let Some((_, tail)) = buckets.pop_last() {
                if let Some((_, prev)) = buckets.iter_mut().next_back() {
                    prev.merge(tail);
                }
            }
        }
    }
    let ordered: Vec<(u64, IntervalBucket)> = buckets.into_iter().collect();
    let steady = steady_state(&ordered, step, elapsed, trim);
    let reports = ordered
        .iter()
        .map(|(index, bucket)| interval_report(*index, bucket, step, elapsed))
        .collect();
    (reports, steady)
}

fn interval_report(
    index: u64,
    bucket: &IntervalBucket,
    step: Duration,
    elapsed: Duration,
) -> IntervalReport {
    let (start_secs, end_secs, dur_secs) = interval_span(index, step, elapsed);
    IntervalReport {
        index,
        start_secs,
        end_secs,
        ops: bucket.ops,
        errors: bucket.errors,
        verify_failures: bucket.verify_failures,
        ops_per_sec: if dur_secs > 0.0 {
            bucket.ops as f64 / dur_secs
        } else {
            0.0
        },
        mib_per_s: mib_per_sec(bucket.bytes, dur_secs),
        p50_ms: ns_to_ms(quantile_or_zero(&bucket.latency, 0.50)),
        p99_ms: ns_to_ms(quantile_or_zero(&bucket.latency, 0.99)),
    }
}

fn steady_state(
    ordered: &[(u64, IntervalBucket)],
    step: Duration,
    elapsed: Duration,
    trim: u32,
) -> Option<SteadyState> {
    if trim == 0 {
        return None;
    }
    let trim_n = trim as usize;
    if ordered.len() <= trim_n.saturating_mul(2) {
        return None;
    }
    let kept = &ordered[trim_n..ordered.len() - trim_n];
    let mut latency = interval_histogram();
    let mut ops = 0u64;
    let mut errors = 0u64;
    let mut verify_failures = 0u64;
    let mut bytes = 0u64;
    let mut duration = Duration::ZERO;
    for (index, bucket) in kept {
        ops += bucket.ops;
        errors += bucket.errors;
        verify_failures += bucket.verify_failures;
        bytes += bucket.bytes;
        let (_, _, dur_secs) = interval_span(*index, step, elapsed);
        duration += Duration::from_secs_f64(dur_secs);
        latency
            .add(&bucket.latency)
            .expect("interval histograms share bounds");
    }
    let secs = duration.as_secs_f64();
    let mib_s = mib_per_sec(bytes, secs);
    Some(SteadyState {
        trimmed_each_end: trim,
        intervals: kept.len() as u64,
        duration_secs: secs,
        successful_ops: ops,
        errors,
        verify_failures,
        ops_per_sec: if secs > 0.0 { ops as f64 / secs } else { 0.0 },
        throughput_mib_s: mib_s,
        throughput: format_throughput(mib_s),
        p50_ms: ns_to_ms(quantile_or_zero(&latency, 0.50)),
        p99_ms: ns_to_ms(quantile_or_zero(&latency, 0.99)),
    })
}

fn interval_span(index: u64, step: Duration, elapsed: Duration) -> (f64, f64, f64) {
    let start_ns = step.as_nanos().saturating_mul(u128::from(index));
    let mut end_ns = start_ns.saturating_add(step.as_nanos());
    let elapsed_ns = elapsed.as_nanos();
    if end_ns > elapsed_ns {
        end_ns = elapsed_ns;
    }
    if end_ns < start_ns {
        end_ns = start_ns;
    }
    // A bucket that survived folding but still has no width (the whole run
    // finished inside one instant) still needs a non-zero divisor.
    let dur_ns = (end_ns - start_ns).max(1);
    (ns_to_secs(start_ns), ns_to_secs(end_ns), ns_to_secs(dur_ns))
}

pub fn write_intervals(
    out: &mut impl std::io::Write,
    format: crate::cli::IntervalFormat,
    intervals: &[IntervalReport],
) -> std::io::Result<()> {
    match format {
        crate::cli::IntervalFormat::Csv => {
            writeln!(
                out,
                "index,start_s,end_s,ops,errors,verify_failures,ops_per_s,mib_per_s,p50_ms,p99_ms"
            )?;
            for row in intervals {
                writeln!(
                    out,
                    "{index},{start:.6},{end:.6},{ops},{errors},{verify},{ops_s:.3},{mib:.3},{p50:.3},{p99:.3}",
                    index = row.index,
                    start = row.start_secs,
                    end = row.end_secs,
                    ops = row.ops,
                    errors = row.errors,
                    verify = row.verify_failures,
                    ops_s = row.ops_per_sec,
                    mib = row.mib_per_s,
                    p50 = row.p50_ms,
                    p99 = row.p99_ms,
                )?;
            }
        }
        crate::cli::IntervalFormat::Jsonl => {
            for row in intervals {
                serde_json::to_writer(&mut *out, row).map_err(std::io::Error::other)?;
                writeln!(out)?;
            }
        }
    }
    Ok(())
}

pub(crate) fn latency_view(hist: &Histogram<u64>) -> LatencyReport {
    if hist.is_empty() {
        return LatencyReport::zero();
    }
    LatencyReport {
        min_ms: ns_to_ms(hist.min()),
        mean_ms: hist.mean() / 1_000_000.0,
        p50_ms: ns_to_ms(hist.value_at_quantile(0.50)),
        p90_ms: ns_to_ms(hist.value_at_quantile(0.90)),
        p99_ms: ns_to_ms(hist.value_at_quantile(0.99)),
        p99_9_ms: ns_to_ms(hist.value_at_quantile(0.999)),
        max_ms: ns_to_ms(hist.max()),
    }
}

fn quantile_or_zero(hist: &Histogram<u64>, quantile: f64) -> u64 {
    if hist.is_empty() {
        0
    } else {
        hist.value_at_quantile(quantile)
    }
}

fn mib_per_sec(bytes: u64, secs: f64) -> f64 {
    if secs > 0.0 {
        (bytes as f64 / secs) / (1024.0 * 1024.0)
    } else {
        0.0
    }
}

pub fn format_text(report: &Report) -> String {
    let mut text = format!(
        "\
operation: {operation}
transport: {transport}
rdma-backend: {rdma_backend}
client-id: {client_id}
size: {size} ({size_bytes} bytes)
concurrency: {concurrency}
duration: {duration:.3} s
successful ops: {ok}
failed ops: {failed}
verify failures: {verify}
missing x-amz-rdma-reply: {missing} (2xx without receipt: {missing_2xx})
rdma receipts: {receipts}
throughput: {throughput}
objects/s: {ops:.2}
latency: min {min:.3} ms  mean {mean:.3} ms  p50 {p50:.3} ms  p90 {p90:.3} ms  p99 {p99:.3} ms  p99.9 {p999:.3} ms  max {max:.3} ms
",
        operation = report.operation,
        transport = report.transport,
        rdma_backend = report.rdma_backend.as_deref().unwrap_or("-"),
        client_id = report.client_id,
        size = report.size,
        size_bytes = report.size_bytes,
        concurrency = report.concurrency,
        duration = report.duration_secs,
        ok = report.successful_ops,
        failed = report.failed_ops,
        verify = report.verify_failures,
        missing = report.missing_reply,
        missing_2xx = report.missing_reply_2xx,
        receipts = report.rdma_receipts,
        throughput = report.throughput,
        ops = report.objects_per_sec,
        min = report.latency.min_ms,
        mean = report.latency.mean_ms,
        p50 = report.latency.p50_ms,
        p90 = report.latency.p90_ms,
        p99 = report.latency.p99_ms,
        p999 = report.latency.p99_9_ms,
        max = report.latency.max_ms,
    );
    text.push_str(&format!(
        "active_workers_end: {}  quarantined_windows: {}  replacement_windows: {}\n",
        report.active_workers_end, report.quarantined_windows, report.replacement_windows
    ));
    if report.response_headers.is_some() {
        text.push_str(&format!(
            "stages: successful measured requests only ({})\n",
            report.successful_ops
        ));
    }
    for (name, stage) in [
        ("response_headers", &report.response_headers),
        ("response_drain", &report.response_drain),
        ("token_acquire", &report.token_acquire),
        ("token_release", &report.token_release),
    ] {
        if let Some(stage) = stage {
            text.push_str(&format!(
                "{name}: mean {:.6} ms  p50 {:.6} ms  p99 {:.6} ms\n",
                stage.mean_ms, stage.p50_ms, stage.p99_ms
            ));
        }
    }
    if let Some(ttfb) = &report.ttfb {
        text.push_str(&format!(
            "ttfb: min {min:.3} ms  mean {mean:.3} ms  p50 {p50:.3} ms  p90 {p90:.3} ms  p99 {p99:.3} ms  p99.9 {p999:.3} ms  max {max:.3} ms\n",
            min = ttfb.min_ms,
            mean = ttfb.mean_ms,
            p50 = ttfb.p50_ms,
            p90 = ttfb.p90_ms,
            p99 = ttfb.p99_ms,
            p999 = ttfb.p99_9_ms,
            max = ttfb.max_ms,
        ));
    }
    if let Some(intervals) = &report.intervals {
        text.push_str(&format!("intervals: {}\n", intervals.len()));
    }
    if let Some(steady) = &report.steady_state {
        text.push_str(&format!(
            "steady-state: {throughput}  {ops:.2} objects/s  p50 {p50:.3} ms  p99 {p99:.3} ms  ({n} intervals, trimmed {trim} from each end)\n",
            throughput = steady.throughput,
            ops = steady.ops_per_sec,
            p50 = steady.p50_ms,
            p99 = steady.p99_ms,
            n = steady.intervals,
            trim = steady.trimmed_each_end,
        ));
    }
    text
}

pub fn format_json(report: &Report) -> String {
    serde_json::to_string_pretty(report).unwrap_or_else(|_| "{}".into())
}

pub fn format_throughput(mib_s: f64) -> String {
    if mib_s >= 1024.0 {
        format!("{:.2} GiB/s", mib_s / 1024.0)
    } else {
        format!("{:.2} MiB/s", mib_s)
    }
}

/// Nearest rank on a sorted sample. `p` is in `0.0..=100.0`.
pub fn percentile(sorted: &[u64], p: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let max_index = (sorted.len() - 1) as f64;
    let index = (p / 100.0 * max_index).round() as usize;
    sorted[index.min(sorted.len() - 1)]
}

fn ns_to_ms(ns: u64) -> f64 {
    ns as f64 / 1_000_000.0
}

fn ns_to_secs(ns: u128) -> f64 {
    ns as f64 / 1_000_000_000.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::{classify, Outcome};
    use http::HeaderMap;

    #[test]
    fn percentiles_of_a_known_sample() {
        let sample: Vec<u64> = (0..=10).map(|n| n * 10).collect();
        assert_eq!(percentile(&sample, 50.0), 50);
        assert_eq!(percentile(&sample, 90.0), 90);
        assert_eq!(percentile(&sample, 99.0), 100);
        assert_eq!(percentile(&sample, 100.0), 100);
        assert_eq!(percentile(&[], 50.0), 0);
        assert_eq!(percentile(&[7], 99.0), 7);
    }

    #[test]
    fn throughput_uses_mib_then_gib() {
        assert_eq!(format_throughput(512.0), "512.00 MiB/s");
        assert_eq!(format_throughput(2048.0), "2.00 GiB/s");
    }

    #[test]
    fn missing_2xx_and_zero_receipts_exit_2() {
        let mut none = Tally::default();
        none.account_outcome(&Outcome::MissingReply {
            status: 200,
            body_len: 10,
        });
        assert_eq!(none.failed, 1);
        assert_eq!(none.successful, 0);
        assert_eq!(none.missing_reply_2xx, 1);
        assert_eq!(none.rdma_receipts, 0);
        assert_eq!(finish_code(Transport::Rdma, &none), 2);

        let mut mixed = Tally::default();
        mixed.account_outcome(&Outcome::Success { bytes: 4 });
        mixed.account_outcome(&Outcome::MissingReply {
            status: 200,
            body_len: 4,
        });
        assert_eq!(mixed.rdma_receipts, 1);
        assert_eq!(mixed.missing_reply_2xx, 1);
        assert_eq!(finish_code(Transport::Rdma, &mixed), 2);

        let mut ok = Tally::default();
        ok.account_outcome(&Outcome::Success { bytes: 4 });
        ok.account_transport_error();
        assert_eq!(ok.successful, 1);
        assert_eq!(ok.failed, 1);
        assert_eq!(finish_code(Transport::Rdma, &ok), 0);

        let mut receipt_but_rejected = Tally::default();
        receipt_but_rejected.account_outcome(&Outcome::Rejected {
            status: 500,
            had_receipt: true,
            reason: "transfer".into(),
        });
        assert_eq!(receipt_but_rejected.rdma_receipts, 1);
        assert_eq!(receipt_but_rejected.successful, 0);
        // Zero successful operations must not exit 0 even if error responses
        // carried an RDMA receipt header.
        assert_eq!(finish_code(Transport::Rdma, &receipt_but_rejected), 2);

        // Once at least one operation succeeded (with a receipt and no 2xx
        // missing-reply), partial failures still exit 0.
        receipt_but_rejected.account_outcome(&Outcome::Success { bytes: 4 });
        assert_eq!(finish_code(Transport::Rdma, &receipt_but_rejected), 0);
    }

    #[test]
    fn http_finish_does_not_require_a_receipt() {
        use crate::wire::classify_http;

        let mut ok = Tally::default();
        let outcome = classify_http(200, 128, false, 128);
        assert!(outcome.is_success());
        assert!(!outcome.had_receipt());
        ok.account_outcome(&outcome);
        assert_eq!(ok.successful, 1);
        assert_eq!(ok.rdma_receipts, 0);
        assert_eq!(ok.missing_reply, 0);
        assert_eq!(ok.missing_reply_2xx, 0);
        assert_eq!(finish_code(Transport::Http, &ok), 0);
        // The same tally is an RDMA failure: nothing carried a receipt.
        assert_eq!(finish_code(Transport::Rdma, &ok), 2);

        let mut short = Tally::default();
        let bad = classify_http(200, 4, false, 128);
        assert!(!bad.is_missing_reply());
        short.account_outcome(&bad);
        assert_eq!(short.successful, 0);
        assert_eq!(short.missing_reply_2xx, 0);
        assert_eq!(finish_code(Transport::Http, &short), 2);

        let mut put = Tally::default();
        put.account_outcome(&classify_http(200, 0, true, 128));
        assert_eq!(finish_code(Transport::Http, &put), 0);
    }

    #[test]
    fn report_names_the_operation_and_rates() {
        let mut tally = Tally::default();
        let headers = {
            let mut headers = HeaderMap::new();
            headers.insert("x-amz-rdma-reply", "200".parse().unwrap());
            headers.insert("x-amz-rdma-bytes-transferred", "1048576".parse().unwrap());
            headers.insert("content-length", "0".parse().unwrap());
            headers
        };
        let outcome = classify(200, &headers, 0, 200, 1_048_576);
        tally.account_outcome(&outcome);
        let mut latency = latency_histogram();
        record_ns(&mut latency, 2_000_000);
        let report = report(
            "put",
            Transport::Rdma,
            Some("nixl"),
            1_048_576,
            64,
            Duration::from_secs(1),
            &tally,
            &latency,
            None,
            None,
            None,
            "legacy",
        );
        assert_eq!(report.operation, "put");
        assert_eq!(report.transport, "rdma");
        assert_eq!(report.client_id, "legacy");
        assert_eq!(report.concurrency, 64);
        assert_eq!(report.verify_failures, 0);
        assert!((report.throughput_mib_s - 1.0).abs() < 1e-9);
        assert!((report.objects_per_sec - 1.0).abs() < 1e-9);
        // 3 significant figures: 2.000 ms stays within 0.1%.
        assert!(
            (report.latency.p50_ms - 2.0).abs() < 0.01,
            "{}",
            report.latency.p50_ms
        );
        assert!((report.latency.min_ms - report.latency.max_ms).abs() < 0.01);
        assert!(report.latency.p99_9_ms >= report.latency.p99_ms);
        assert!(report.ttfb.is_none());
        let text = format_text(&report);
        assert!(text.contains("operation: put"));
        assert!(text.contains("transport: rdma"));
        assert!(text.contains("rdma-backend: nixl"));
        assert!(text.contains("client-id: legacy"));
        assert!(text.contains("successful ops: 1"));
        assert!(text.contains("verify failures: 0"));
        assert!(text.contains("p50"));
        assert!(text.contains("p99.9"));
        assert!(text.contains("mean"));
        assert!(text.contains("MiB/s"));
        let json = format_json(&report);
        assert!(json.contains("\"transport\": \"rdma\""));
        assert!(json.contains("\"rdma_backend\": \"nixl\""));
        assert!(json.contains("\"missing_reply_2xx\""));
        assert!(json.contains("\"rdma_receipts\": 1"));
        assert!(json.contains("\"p99.9_ms\""));
        assert!(json.contains("\"verify_failures\": 0"));
        assert!(!json.contains("\"ttfb\""));
        assert!(!json.contains("\"intervals\""));

        let mut http_tally = Tally::default();
        http_tally.account_outcome(&crate::wire::classify_http(200, 32, true, 32));
        let mut http_latency = latency_histogram();
        record_ns(&mut http_latency, 1_000_000);
        let mut ttfb = latency_histogram();
        record_ns(&mut ttfb, 200_000);
        let http_report = super::report(
            "get",
            Transport::Http,
            None,
            32,
            2,
            Duration::from_secs(1),
            &http_tally,
            &http_latency,
            Some(&ttfb),
            None,
            None,
            "r1",
        );
        assert_eq!(http_report.transport, "http");
        assert_eq!(http_report.exit_code, 0);
        assert!(http_report.ttfb.is_some());
        let http_text = format_text(&http_report);
        assert!(http_text.contains("transport: http"));
        assert!(http_text.contains("ttfb:"));
        assert!(format_json(&http_report).contains("\"transport\": \"http\""));
        assert!(format_json(&http_report).contains("\"ttfb\""));
        assert!(!format_json(&http_report).contains("\"rdma_backend\""));
    }

    #[test]
    fn verify_mismatch_is_a_failed_op_and_exits_2() {
        let mut tally = Tally::default();
        tally.account_outcome(&Outcome::Success { bytes: 8 });
        tally.account_outcome(&Outcome::VerifyMismatch { had_receipt: true });
        assert_eq!(tally.successful, 1);
        assert_eq!(tally.failed, 1);
        assert_eq!(tally.verify_failures, 1);
        assert_eq!(tally.rdma_receipts, 2);
        assert_eq!(finish_code(Transport::Rdma, &tally), 2);
        assert_eq!(finish_code(Transport::Http, &tally), 2);

        let mut http = Tally::default();
        http.account_outcome(&Outcome::Http { bytes: 8 });
        assert_eq!(finish_code(Transport::Http, &http), 0);
        http.account_outcome(&Outcome::VerifyMismatch { had_receipt: false });
        assert_eq!(http.verify_failures, 1);
        assert_eq!(http.rdma_receipts, 0);
        assert_eq!(finish_code(Transport::Http, &http), 2);
    }

    #[test]
    fn merged_histograms_keep_min_mean_and_the_tail() {
        let mut left = latency_histogram();
        let mut right = latency_histogram();
        for ns in (1_000..50_000).step_by(100) {
            record_ns(&mut left, ns);
        }
        for ns in (50_000..100_000).step_by(100) {
            record_ns(&mut right, ns);
        }
        let mut merged = latency_histogram();
        merged.add(&left).unwrap();
        merged.add(&right).unwrap();
        let view = latency_view(&merged);
        assert!(view.min_ms < view.p50_ms);
        assert!(view.p50_ms <= view.p90_ms);
        assert!(view.p90_ms <= view.p99_ms);
        assert!(view.p99_ms <= view.p99_9_ms);
        assert!(view.p99_9_ms <= view.max_ms);
        assert!(view.mean_ms > view.min_ms && view.mean_ms < view.max_ms);
        // Empty stays zero rather than the histogram's sentinel.
        assert_eq!(latency_view(&latency_histogram()).max_ms, 0.0);
        // The run histogram is one per worker. The interval one is the series.
        let run_bytes = latency_histogram().distinct_values() * std::mem::size_of::<u64>();
        let interval_bytes = interval_histogram().distinct_values() * std::mem::size_of::<u64>();
        assert!(
            run_bytes < 1024 * 1024,
            "run histogram is {run_bytes} bytes"
        );
        assert!(
            interval_bytes < 64 * 1024,
            "interval histogram is {interval_bytes} bytes"
        );
    }

    #[test]
    fn intervals_trim_into_a_steady_state_and_round_trip_csv() {
        let step = Duration::from_secs(1);
        let elapsed = Duration::from_secs(4);
        let mut buckets = BTreeMap::new();
        // Warmup-like first bucket, two steady buckets, and a short tail.
        for (index, ops, errors) in [(0u64, 10u64, 5u64), (1, 100, 0), (2, 100, 1), (3, 4, 0)] {
            let mut bucket = IntervalBucket::new();
            bucket.ops = ops;
            bucket.errors = errors;
            bucket.bytes = ops * 1024 * 1024;
            for _ in 0..ops {
                record_ns(&mut bucket.latency, (index + 1) * 1_000_000);
            }
            buckets.insert(index, bucket);
        }
        let (rows, steady) = finalize_intervals(buckets, step, elapsed, 1);
        assert_eq!(rows.len(), 4);
        assert!((rows[0].ops_per_sec - 10.0).abs() < 1e-6);
        assert!((rows[0].mib_per_s - 10.0).abs() < 1e-6);
        assert_eq!(rows[0].errors, 5);
        let steady = steady.expect("trim 1 of 4 leaves the middle");
        assert_eq!(steady.trimmed_each_end, 1);
        assert_eq!(steady.intervals, 2);
        assert_eq!(steady.successful_ops, 200);
        assert_eq!(steady.errors, 1);
        assert!((steady.duration_secs - 2.0).abs() < 1e-6);
        assert!((steady.ops_per_sec - 100.0).abs() < 1e-6);

        let (all, none) = finalize_intervals(BTreeMap::new(), step, elapsed, 1);
        assert!(all.is_empty());
        assert!(none.is_none());

        let mut out = Vec::new();
        write_intervals(&mut out, crate::cli::IntervalFormat::Csv, &rows).unwrap();
        let csv = String::from_utf8(out).unwrap();
        let mut lines = csv.lines();
        assert_eq!(
            lines.next().unwrap(),
            "index,start_s,end_s,ops,errors,verify_failures,ops_per_s,mib_per_s,p50_ms,p99_ms"
        );
        assert_eq!(lines.clone().count(), 4);
        assert!(lines
            .next()
            .unwrap()
            .starts_with("0,0.000000,1.000000,10,5,0,"));

        let mut jsonl = Vec::new();
        write_intervals(&mut jsonl, crate::cli::IntervalFormat::Jsonl, &rows[..1]).unwrap();
        let line = String::from_utf8(jsonl).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
        assert_eq!(parsed["ops"], 10);
        assert_eq!(parsed["errors"], 5);
    }
}
