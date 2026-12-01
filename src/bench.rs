//! Concurrent put and get. Each worker keeps one registered window and
//! reuses it for every operation. Nothing in this module falls back to
//! copying the object through the HTTP body.

use crate::cli::{object_key, Endpoint, Invocation, Op};
use crate::engine::{RuntimeParts, Window};
use crate::sigv4::{self, SignInput};
use crate::stats::{self, Tally};
use crate::wire::{self, Outcome};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

pub async fn run(parts: RuntimeParts, invocation: Invocation) -> i32 {
    let client = match http_client(&invocation) {
        Ok(client) => client,
        Err(err) => {
            eprintln!("s3wrk: {err}");
            return 1;
        }
    };
    if parts.windows.len() != invocation.concurrent {
        eprintln!(
            "s3wrk: expected {} registered windows, found {}",
            invocation.concurrent,
            parts.windows.len()
        );
        return 1;
    }
    if parts
        .windows
        .iter()
        .any(|window| (window.capacity() as u64) < invocation.object_size)
    {
        eprintln!("s3wrk: registered window is smaller than the object");
        return 1;
    }
    eprintln!(
        "s3wrk: NIXL agent {} , {} host windows of {}",
        parts.agent_name,
        parts.windows.len(),
        crate::size::format_bytes(invocation.window)
    );

    // Control-plane calls carry no NIXL headers. The bucket has to exist
    // before prepare, put, or get sends a data request.
    if let Err(err) = crate::s3api::ensure_bucket(&client, &invocation).await {
        eprintln!("s3wrk: {err}");
        return 1;
    }

    let mut windows = parts.windows;
    if invocation.prepare_first {
        let (code, returned, report, issued) = phase(
            &invocation,
            &parts.agent_name,
            &parts.metadata_b64,
            &client,
            windows,
            Phase {
                name: "prepare",
                put: true,
                limit: invocation.objects,
                duration: None,
                cycle: None,
            },
        )
        .await;
        windows = returned;
        if invocation.op == Op::Prepare || code != 0 {
            // get --prepare still removes what it wrote when the timed read
            // never starts. Standalone prepare does not reach this branch.
            let known = issued.min(invocation.objects.unwrap_or(issued));
            return finish(&invocation, &client, &report, known).await;
        }
        eprintln!(
            "s3wrk: prepared {} objects over RDMA",
            report.successful_ops
        );
    }

    let phase_spec = match invocation.op {
        Op::Prepare => Phase {
            name: "prepare",
            put: true,
            limit: invocation.objects,
            duration: None,
            cycle: None,
        },
        Op::Put => Phase {
            name: "put",
            put: true,
            // None unless --objects was passed. The prepare/get default of
            // 3000 must not stop a timed put early.
            limit: invocation.objects,
            duration: invocation.duration,
            cycle: None,
        },
        Op::Get => Phase {
            name: "get",
            put: false,
            // A duration run cycles the prepared set. A counted run performs
            // exactly --objects reads.
            limit: if invocation.duration.is_some() {
                None
            } else {
                invocation.objects
            },
            duration: invocation.duration,
            cycle: invocation.objects,
        },
    };
    let (_code, _windows, report, issued) = phase(
        &invocation,
        &parts.agent_name,
        &parts.metadata_b64,
        &client,
        windows,
        phase_spec,
    )
    .await;
    let known = crate::s3api::known_key_count(invocation.op, invocation.objects, issued);
    finish(&invocation, &client, &report, known).await
}

/// The measured interval is already frozen inside `phase`. The summary is
/// printed and flushed first, so a long cleanup cannot hide it. Cleanup
/// logs stay on stderr and are not part of `--json`.
async fn finish(
    invocation: &Invocation,
    client: &reqwest::Client,
    report: &stats::Report,
    known_keys: u64,
) -> i32 {
    emit(invocation, report);
    let _ = std::io::Write::flush(&mut std::io::stdout());
    if invocation.clears_objects() {
        let prefix = crate::cli::object_prefix(&invocation.prefix, invocation.object_size);
        let hosts = invocation.endpoints.len();
        eprintln!(
            "s3wrk: cleaning {bucket}/{prefix} across {hosts} host(s), concurrency {conc}",
            bucket = invocation.bucket,
            conc = invocation.cleanup_concurrency,
        );
        let started = Instant::now();
        match crate::s3api::clear_run(client, invocation, known_keys).await {
            Ok(cleanup) => {
                let secs = started.elapsed().as_secs_f64();
                eprintln!(
                    "s3wrk: cleaned {} objects from {}/{} in {secs:.1}s ({} failed)",
                    cleanup.deleted, invocation.bucket, prefix, cleanup.failed
                );
                for err in cleanup.errors.iter().take(8) {
                    eprintln!(
                        "s3wrk: cleanup error {}: {} {}",
                        err.key, err.code, err.message
                    );
                }
            }
            Err(err) => eprintln!("s3wrk: cleanup failed: {err}"),
        }
    }
    report.exit_code
}

struct Phase {
    name: &'static str,
    put: bool,
    limit: Option<u64>,
    duration: Option<std::time::Duration>,
    cycle: Option<u64>,
}

fn emit(invocation: &Invocation, report: &stats::Report) {
    if report.exit_code == 2 {
        eprintln!(
            "s3wrk: finished without a usable RDMA receipt, or a 2xx response omitted {}",
            wire::RDMA_REPLY_HEADER
        );
    }
    if invocation.json {
        println!("{}", stats::format_json(report));
    } else {
        print!("{}", stats::format_text(report));
    }
}

async fn phase(
    invocation: &Invocation,
    agent_name: &str,
    metadata_b64: &str,
    client: &reqwest::Client,
    windows: Vec<Window>,
    spec: Phase,
) -> (i32, Vec<Window>, stats::Report, u64) {
    let started = Instant::now();
    let shared = Arc::new(Shared {
        endpoints: invocation.endpoints.clone(),
        access_key: invocation.access_key.clone(),
        secret_key: invocation.secret_key.clone(),
        region: invocation.region.clone(),
        bucket: invocation.bucket.clone(),
        prefix: invocation.prefix.clone(),
        object_size: invocation.object_size,
        client: client.clone(),
        agent_name: agent_name.to_string(),
        metadata_b64: metadata_b64.to_string(),
        put: spec.put,
        limit: spec.limit,
        cycle: spec.cycle,
        deadline: spec.duration.map(|duration| started + duration),
        issued: AtomicU64::new(0),
        successful: AtomicU64::new(0),
        failed: AtomicU64::new(0),
        missing_reply: AtomicU64::new(0),
        missing_reply_2xx: AtomicU64::new(0),
        rdma_receipts: AtomicU64::new(0),
        latencies_ns: Mutex::new(Vec::new()),
        errors: Mutex::new(Vec::new()),
    });

    let mut joins = Vec::with_capacity(windows.len());
    for window in windows {
        let shared = Arc::clone(&shared);
        joins.push(tokio::spawn(async move { worker(shared, window).await }));
    }
    let mut windows = Vec::with_capacity(joins.len());
    for join in joins {
        match join.await {
            Ok(window) => windows.push(window),
            Err(err) => eprintln!("s3wrk: worker stopped: {err}"),
        }
    }
    let elapsed = started.elapsed();
    let tally = shared.tally();
    {
        let errors = shared.errors.lock().unwrap_or_else(|err| err.into_inner());
        for message in errors.iter() {
            eprintln!("s3wrk: {message}");
        }
    }
    let latencies = std::mem::take(
        &mut *shared
            .latencies_ns
            .lock()
            .unwrap_or_else(|err| err.into_inner()),
    );
    let report = stats::report(
        spec.name,
        invocation.object_size,
        invocation.concurrent,
        elapsed,
        &tally,
        latencies,
    );
    let issued = shared.issued.load(Ordering::Relaxed);
    (report.exit_code, windows, report, issued)
}

async fn worker(shared: Arc<Shared>, mut window: Window) -> Window {
    while let Some(index) = shared.next_index() {
        let started = Instant::now();
        let key_index = match shared.cycle {
            Some(set) if set > 0 => index % set,
            _ => index,
        };
        let endpoint = shared.endpoints[index as usize % shared.endpoints.len()].clone();
        let origin = endpoint.origin();
        let key = object_key(&shared.prefix, shared.object_size, key_index);
        match execute(&shared, &mut window, &endpoint, &key).await {
            Ok(outcome) => {
                let elapsed = started.elapsed().as_nanos() as u64;
                shared.record(outcome, elapsed, &origin, &key);
            }
            Err(err) => {
                let mut tally = Tally::default();
                tally.account_transport_error();
                shared.add_tally(&tally);
                shared.push_error(format!(
                    "{} {origin} {key}: {err}",
                    if shared.put { "PUT" } else { "GET" }
                ));
            }
        }
    }
    window
}

async fn execute(
    shared: &Shared,
    window: &mut Window,
    endpoint: &Endpoint,
    key: &str,
) -> Result<Outcome, String> {
    let uri = sigv4::object_uri(&shared.bucket, key);
    let url = format!("{}{uri}", endpoint.origin());
    let buffer = wire::dram_buffer(window.addr(), shared.object_size)?;
    // The payload already sits in the window. Touch the prefix so the
    // compiler cannot treat the registered memory as unused.
    let _ = window.bytes_mut(shared.object_size as usize);

    let mut owned = vec![
        ("user-agent".to_string(), "s3wrk".to_string()),
        (
            wire::NIXL_AGENT_HEADER.to_string(),
            shared.agent_name.clone(),
        ),
        (
            wire::NIXL_METADATA_HEADER.to_string(),
            shared.metadata_b64.clone(),
        ),
        (wire::NIXL_BUFFER_HEADER.to_string(), buffer),
    ];
    if shared.put {
        owned.push(("content-length".to_string(), "0".to_string()));
    }
    let refs: Vec<(&str, &str)> = owned
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_str()))
        .collect();
    let signed = sigv4::sign(&SignInput {
        method: if shared.put { "PUT" } else { "GET" },
        canonical_uri: &uri,
        query: &[],
        host: &endpoint.host_header(),
        region: &shared.region,
        access_key: &shared.access_key,
        secret_key: &shared.secret_key,
        headers: &refs,
        now: std::time::SystemTime::now(),
        payload_hash: None,
    })?;

    let method = if shared.put {
        reqwest::Method::PUT
    } else {
        reqwest::Method::GET
    };
    let mut builder = shared.client.request(method, &url);
    for (name, value) in &owned {
        builder = builder.header(name, value);
    }
    builder = builder
        .header("x-amz-date", &signed.amz_date)
        .header("x-amz-content-sha256", signed.payload_hash)
        .header("authorization", &signed.authorization);
    if shared.put {
        builder = builder.body("");
    }
    let response = shared
        .client
        .execute(builder.build().map_err(|err| err.to_string())?)
        .await
        .map_err(|err| err.to_string())?;
    let status = response.status().as_u16();
    let headers = response.headers().clone();
    let body = response.bytes().await.map_err(|err| err.to_string())?;
    Ok(wire::classify(
        status,
        &headers,
        body.len() as u64,
        200,
        shared.object_size,
    ))
}

struct Shared {
    endpoints: Vec<Endpoint>,
    access_key: String,
    secret_key: String,
    region: String,
    bucket: String,
    prefix: String,
    object_size: u64,
    client: reqwest::Client,
    agent_name: String,
    metadata_b64: String,
    put: bool,
    limit: Option<u64>,
    cycle: Option<u64>,
    deadline: Option<Instant>,
    issued: AtomicU64,
    successful: AtomicU64,
    failed: AtomicU64,
    missing_reply: AtomicU64,
    missing_reply_2xx: AtomicU64,
    rdma_receipts: AtomicU64,
    latencies_ns: Mutex<Vec<u64>>,
    errors: Mutex<Vec<String>>,
}

impl Shared {
    fn next_index(&self) -> Option<u64> {
        if let Some(deadline) = self.deadline {
            if Instant::now() >= deadline {
                return None;
            }
        }
        let index = self.issued.fetch_add(1, Ordering::Relaxed);
        if let Some(limit) = self.limit {
            if index >= limit {
                return None;
            }
        }
        Some(index)
    }

    fn record(&self, outcome: Outcome, latency_ns: u64, origin: &str, key: &str) {
        let mut tally = Tally::default();
        tally.account_outcome(&outcome);
        if outcome.is_success() {
            self.latencies_ns
                .lock()
                .unwrap_or_else(|err| err.into_inner())
                .push(latency_ns);
        } else {
            self.push_error(format!(
                "{} {origin} {key}: {}",
                if self.put { "PUT" } else { "GET" },
                outcome_message(&outcome)
            ));
        }
        self.add_tally(&tally);
    }

    fn add_tally(&self, tally: &Tally) {
        self.successful
            .fetch_add(tally.successful, Ordering::Relaxed);
        self.failed.fetch_add(tally.failed, Ordering::Relaxed);
        self.missing_reply
            .fetch_add(tally.missing_reply, Ordering::Relaxed);
        self.missing_reply_2xx
            .fetch_add(tally.missing_reply_2xx, Ordering::Relaxed);
        self.rdma_receipts
            .fetch_add(tally.rdma_receipts, Ordering::Relaxed);
    }

    fn push_error(&self, message: String) {
        let mut errors = self.errors.lock().unwrap_or_else(|err| err.into_inner());
        if errors.len() < 8 {
            errors.push(message);
        } else if errors.len() == 8 {
            errors.push("further errors omitted".to_string());
        }
    }

    fn tally(&self) -> Tally {
        Tally {
            successful: self.successful.load(Ordering::Relaxed),
            failed: self.failed.load(Ordering::Relaxed),
            missing_reply: self.missing_reply.load(Ordering::Relaxed),
            missing_reply_2xx: self.missing_reply_2xx.load(Ordering::Relaxed),
            rdma_receipts: self.rdma_receipts.load(Ordering::Relaxed),
        }
    }
}

fn outcome_message(outcome: &Outcome) -> String {
    match outcome {
        Outcome::Success { bytes } => format!("transferred {bytes} bytes"),
        Outcome::MissingReply { status, body_len } => format!(
            "missing {} (HTTP {status}, HTTP body {body_len} bytes)",
            wire::RDMA_REPLY_HEADER
        ),
        Outcome::Rejected { status, reason, .. } => format!("HTTP {status}: {reason}"),
    }
}

fn http_client(invocation: &Invocation) -> Result<reqwest::Client, String> {
    let mut builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .tcp_nodelay(true)
        .pool_max_idle_per_host(invocation.concurrent.max(invocation.cleanup_concurrency))
        .connect_timeout(std::time::Duration::from_secs(10))
        .timeout(std::time::Duration::from_secs(120));
    if invocation.insecure {
        builder = builder.danger_accept_invalid_certs(true);
    }
    builder.build().map_err(|err| format!("HTTP client: {err}"))
}
