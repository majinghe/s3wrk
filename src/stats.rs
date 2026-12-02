//! Counters and the report printed after a finished run.

use crate::cli::Transport;
use crate::wire::Outcome;
use serde::Serialize;
use std::time::Duration;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Tally {
    pub successful: u64,
    pub failed: u64,
    pub missing_reply: u64,
    pub missing_reply_2xx: u64,
    pub rdma_receipts: u64,
}

impl Tally {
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
/// it exits 2 only when no transfer succeeded.
pub fn finish_code(transport: Transport, tally: &Tally) -> i32 {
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
    pub p50_ms: f64,
    pub p90_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct Report {
    pub operation: String,
    pub transport: String,
    pub size_bytes: u64,
    pub size: String,
    pub concurrency: usize,
    pub duration_secs: f64,
    pub successful_ops: u64,
    pub failed_ops: u64,
    pub missing_reply: u64,
    pub missing_reply_2xx: u64,
    pub rdma_receipts: u64,
    pub throughput_mib_s: f64,
    pub throughput: String,
    pub objects_per_sec: f64,
    pub latency: LatencyReport,
    pub exit_code: i32,
}

pub fn report(
    operation: &str,
    transport: Transport,
    size_bytes: u64,
    concurrency: usize,
    elapsed: Duration,
    tally: &Tally,
    mut latency_ns: Vec<u64>,
) -> Report {
    latency_ns.sort_unstable();
    let secs = elapsed.as_secs_f64();
    let good_bytes = tally.successful.saturating_mul(size_bytes);
    let mib_s = if secs > 0.0 {
        (good_bytes as f64 / secs) / (1024.0 * 1024.0)
    } else {
        0.0
    };
    let ops_s = if secs > 0.0 {
        tally.successful as f64 / secs
    } else {
        0.0
    };
    Report {
        operation: operation.to_string(),
        transport: transport.as_str().to_string(),
        size_bytes,
        size: crate::size::format_bytes(size_bytes),
        concurrency,
        duration_secs: secs,
        successful_ops: tally.successful,
        failed_ops: tally.failed,
        missing_reply: tally.missing_reply,
        missing_reply_2xx: tally.missing_reply_2xx,
        rdma_receipts: tally.rdma_receipts,
        throughput_mib_s: mib_s,
        throughput: format_throughput(mib_s),
        objects_per_sec: ops_s,
        latency: LatencyReport {
            p50_ms: ns_to_ms(percentile(&latency_ns, 50.0)),
            p90_ms: ns_to_ms(percentile(&latency_ns, 90.0)),
            p99_ms: ns_to_ms(percentile(&latency_ns, 99.0)),
            max_ms: ns_to_ms(latency_ns.last().copied().unwrap_or(0)),
        },
        exit_code: finish_code(transport, tally),
    }
}

pub fn format_text(report: &Report) -> String {
    format!(
        "\
operation: {operation}
transport: {transport}
size: {size} ({size_bytes} bytes)
concurrency: {concurrency}
duration: {duration:.3} s
successful ops: {ok}
failed ops: {failed}
missing x-amz-rdma-reply: {missing} (2xx without receipt: {missing_2xx})
rdma receipts: {receipts}
throughput: {throughput}
objects/s: {ops:.2}
latency: p50 {p50:.3} ms  p90 {p90:.3} ms  p99 {p99:.3} ms  max {max:.3} ms
",
        operation = report.operation,
        transport = report.transport,
        size = report.size,
        size_bytes = report.size_bytes,
        concurrency = report.concurrency,
        duration = report.duration_secs,
        ok = report.successful_ops,
        failed = report.failed_ops,
        missing = report.missing_reply,
        missing_2xx = report.missing_reply_2xx,
        receipts = report.rdma_receipts,
        throughput = report.throughput,
        ops = report.objects_per_sec,
        p50 = report.latency.p50_ms,
        p90 = report.latency.p90_ms,
        p99 = report.latency.p99_ms,
        max = report.latency.max_ms,
    )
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
        let report = report(
            "put",
            Transport::Rdma,
            1_048_576,
            64,
            Duration::from_secs(1),
            &tally,
            vec![2_000_000],
        );
        assert_eq!(report.operation, "put");
        assert_eq!(report.transport, "rdma");
        assert_eq!(report.concurrency, 64);
        assert!((report.throughput_mib_s - 1.0).abs() < 1e-9);
        assert!((report.objects_per_sec - 1.0).abs() < 1e-9);
        assert!((report.latency.p50_ms - 2.0).abs() < 1e-9);
        let text = format_text(&report);
        assert!(text.contains("operation: put"));
        assert!(text.contains("transport: rdma"));
        assert!(text.contains("successful ops: 1"));
        assert!(text.contains("p50"));
        assert!(text.contains("MiB/s"));
        let json = format_json(&report);
        assert!(json.contains("\"transport\": \"rdma\""));
        assert!(json.contains("\"missing_reply_2xx\""));
        assert!(json.contains("\"rdma_receipts\": 1"));

        let mut http_tally = Tally::default();
        http_tally.account_outcome(&crate::wire::classify_http(200, 32, true, 32));
        let http_report = super::report(
            "get",
            Transport::Http,
            32,
            2,
            Duration::from_secs(1),
            &http_tally,
            vec![1_000_000],
        );
        assert_eq!(http_report.transport, "http");
        assert_eq!(http_report.exit_code, 0);
        assert!(format_text(&http_report).contains("transport: http"));
        assert!(format_json(&http_report).contains("\"transport\": \"http\""));
    }
}
