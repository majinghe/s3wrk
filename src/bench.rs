//! Concurrent put and get.
//!
//! `--transport rdma` (the default) keeps one registered window per worker and
//! never copies the object through the HTTP body. `--rdma-backend nixl` is the
//! default RDMA path. `--rdma-backend cuobject` mints `x-amz-rdma-token` for
//! each transfer. `--transport http` sends one pre-allocated buffer in the
//! request body and does not open a NIXL agent or a cuObject client.

use crate::cli::{object_prefix, Invocation, Op, RdmaBackend, Transport};
use crate::engine::{self, PayloadSpec, RuntimeParts, Window};
use crate::sigv4::{self, Signer};
use crate::stats::{self, IntervalBucket, Tally};
use crate::wire::{self, Outcome};
use bytes::Bytes;
use hdrhistogram::Histogram;
use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub async fn run(parts: RuntimeParts, invocation: Invocation) -> i32 {
    if invocation.transport != Transport::Rdma {
        eprintln!(
            "s3wrk: refusing to send RDMA traffic for --transport {}",
            invocation.transport
        );
        return 1;
    }
    let client = match http_client(&invocation) {
        Ok(client) => client,
        Err(err) => {
            eprintln!("s3wrk: {err}");
            return 1;
        }
    };
    let expected = invocation.concurrent + invocation.cuobject_spares;
    if parts.windows.len() != expected {
        eprintln!(
            "s3wrk: expected {} registered windows, found {}",
            expected,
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
    let mode = match invocation.rdma_backend {
        RdmaBackend::Nixl => {
            if parts.windows.iter().any(Window::is_cuobject) {
                eprintln!("s3wrk: NIXL run received cuObject windows");
                return 1;
            }
            eprintln!(
                "s3wrk: NIXL agent {} , {} host windows of {}",
                parts.agent_name,
                parts.windows.len(),
                crate::size::format_bytes(invocation.window)
            );
            Mode::Rdma {
                agent_name: parts.agent_name,
                metadata_b64: parts.metadata_b64,
            }
        }
        RdmaBackend::Cuobject => {
            if parts.windows.iter().any(|window| !window.is_cuobject()) {
                eprintln!("s3wrk: cuObject run received NIXL windows");
                return 1;
            }
            eprintln!(
                "s3wrk: cuObject {} host windows of {} (no GPU memory)",
                parts.windows.len(),
                crate::size::format_bytes(invocation.window)
            );
            Mode::CuObject
        }
    };
    drive(invocation, client, mode, parts.windows).await
}

/// Plain HTTP benchmark. Does not initialize NIXL or register host memory.
pub async fn run_http(invocation: Invocation) -> i32 {
    if invocation.transport != Transport::Http {
        eprintln!(
            "s3wrk: refusing to start the HTTP benchmark for --transport {}",
            invocation.transport
        );
        return 1;
    }
    let client = match http_client(&invocation) {
        Ok(client) => client,
        Err(err) => {
            eprintln!("s3wrk: {err}");
            return 1;
        }
    };
    if usize::try_from(invocation.object_size).is_err() {
        eprintln!("s3wrk: object size does not fit this process");
        return 1;
    }
    eprintln!(
        "s3wrk: HTTP transport (NIXL not initialized), object {}, {} in flight",
        crate::size::format_bytes(invocation.object_size),
        invocation.concurrent
    );
    // The shared body is filled in `drive`. A pure GET leaves it empty.
    drive(
        invocation,
        client,
        Mode::Http {
            payload: Bytes::new(),
        },
        Vec::new(),
    )
    .await
}

/// Object bytes for an HTTP PUT under the default payload spec.
/// Clones share the allocation (`Bytes`).
#[cfg(test)]
fn http_payload(len: usize) -> Bytes {
    template_bytes(PayloadSpec::default(), len)
}

fn template_bytes(spec: PayloadSpec, len: usize) -> Bytes {
    let mut buf = vec![0u8; len];
    engine::fill_template(&mut buf, spec);
    Bytes::from(buf)
}

fn payload_spec(invocation: &Invocation) -> PayloadSpec {
    PayloadSpec {
        dedupable: invocation.dedupable,
        compressibility: invocation.compressibility,
        verify: invocation.verify,
    }
}

#[derive(Clone)]
enum Mode {
    Rdma {
        agent_name: String,
        metadata_b64: String,
    },
    CuObject,
    Http {
        payload: Bytes,
    },
}

fn mode_is_rdma(mode: &Mode) -> bool {
    matches!(mode, Mode::Rdma { .. } | Mode::CuObject)
}

struct PreparedPayload {
    spec: PayloadSpec,
    template: Bytes,
}

async fn drive(
    invocation: Invocation,
    client: reqwest::Client,
    mut mode: Mode,
    mut windows: Vec<Window>,
) -> i32 {
    match &invocation.client_id {
        crate::cli::ClientId::Legacy => eprintln!(
            "s3wrk: client-id legacy; keys are {{prefix}}/{{size}}/{{index}} and concurrent s3wrk processes share that prefix"
        ),
        crate::cli::ClientId::Generated(id) => eprintln!(
            "s3wrk: client-id {id} (generated; pass --client-id {id} so a later get reads this working set)"
        ),
        crate::cli::ClientId::Explicit(id) => eprintln!("s3wrk: client-id {id}"),
    }
    let spec = payload_spec(&invocation);
    let object_len = usize::try_from(invocation.object_size).unwrap_or(0);
    // A pure GET with the default payload never reads the template. Verify
    // and a non-dedupable or compressible PUT do.
    let will_put = invocation.op != Op::Get || invocation.prepare_first;
    let need_template = spec.verify
        || (will_put
            && (!mode_is_rdma(&mode) || spec.needs_per_object() || !spec.matches_startup_paint()));
    let template = if need_template && object_len > 0 {
        template_bytes(spec, object_len)
    } else {
        Bytes::new()
    };
    // RDMA windows were painted with the historical pattern before registration.
    // Repaint only when compressibility changes those bytes. Dedup and verify
    // stamp per object later, outside the timer, and do not need this copy.
    if mode_is_rdma(&mode) && will_put && !spec.matches_startup_paint() {
        for window in &mut windows {
            window
                .bytes_mut(object_len)
                .copy_from_slice(&template[..object_len]);
        }
    }
    if let Mode::Http { payload } = &mut mode {
        // Default HTTP PUTs share one refcounted buffer. A per-object stamp
        // cannot, so that path leaves this empty and copies from `template`.
        if will_put && !spec.needs_per_object() {
            *payload = template.clone();
        }
    }
    let prepared_payload = PreparedPayload { spec, template };
    // Control-plane calls carry no NIXL headers. The bucket has to exist
    // before prepare, put, or get sends a data request.
    if let Err(err) = crate::s3api::ensure_bucket(&client, &invocation).await {
        eprintln!("s3wrk: {err}");
        return 1;
    }

    let mut prepared = Vec::new();
    if invocation.prepare_first {
        let (code, returned, report, created) = phase(
            &invocation,
            &client,
            &mode,
            &prepared_payload,
            std::mem::take(&mut windows),
            Phase {
                name: "prepare",
                put: true,
                limit: invocation.objects,
                duration: None,
                warmup: None,
                keys: ReadSet::Sequential,
            },
        )
        .await;
        windows = returned;
        if invocation.op == Op::Prepare || code != 0 {
            // get --prepare still removes what it wrote when the timed read
            // never starts. Standalone prepare does not reach this branch.
            // Only indices that landed are deleted; failed PUTs are not keys.
            return finish(&invocation, &client, &report, &created).await;
        }
        prepared = created;
        let via = match (invocation.transport, invocation.rdma_backend) {
            (Transport::Http, _) => "HTTP",
            (Transport::Rdma, RdmaBackend::Cuobject) => "cuObject",
            (Transport::Rdma, RdmaBackend::Nixl) => "RDMA",
        };
        eprintln!(
            "s3wrk: prepared {} objects over {via}",
            report.successful_ops
        );
    }

    let phase_spec = match invocation.op {
        Op::Prepare => Phase {
            name: "prepare",
            put: true,
            limit: invocation.objects,
            duration: None,
            warmup: None,
            keys: ReadSet::Sequential,
        },
        Op::Put => Phase {
            name: "put",
            put: true,
            // None unless --objects was passed. The prepare/get default of
            // 3000 must not stop a timed put early.
            limit: invocation.objects,
            duration: invocation.duration,
            warmup: invocation.warmup,
            keys: ReadSet::Sequential,
        },
        Op::Get => {
            // After `get --prepare`, read and later delete only the keys that
            // were stored. A standalone get still cycles the configured
            // working set; cleanup discovers those objects by listing.
            let keys = if invocation.prepare_first {
                read_set_from_prepared(&prepared)
            } else {
                ReadSet::Modulus(invocation.objects.unwrap_or(0))
            };
            let limit = if invocation.duration.is_some() {
                None
            } else {
                Some(keys.len())
            };
            Phase {
                name: "get",
                put: false,
                limit,
                duration: invocation.duration,
                warmup: invocation.warmup,
                keys,
            }
        }
    };
    let (_code, _windows, report, created) = phase(
        &invocation,
        &client,
        &mode,
        &prepared_payload,
        windows,
        phase_spec,
    )
    .await;
    // Prepared keys, not every GET that was attempted. Standalone get passes
    // an empty list and deletes whatever the prefix list returns.
    let cleanup_keys: &[u64] = match invocation.op {
        Op::Put => &created,
        Op::Get => &prepared,
        Op::Prepare => &[],
    };
    finish(&invocation, &client, &report, cleanup_keys).await
}

/// `0..n` stays a modulus. A partial prepare keeps the exact indices so get
/// does not request keys that were never written.
fn read_set_from_prepared(indices: &[u64]) -> ReadSet {
    let indices = crate::s3api::normalize_indices(indices);
    match crate::s3api::dense_prefix_len(&indices) {
        Some(n) => ReadSet::Modulus(n),
        None => ReadSet::Indices(indices),
    }
}

/// The measured interval is already frozen inside `phase`. The summary is
/// printed and flushed first, so a long cleanup cannot hide it. Cleanup
/// logs stay on stderr and are not part of `--json`.
async fn finish(
    invocation: &Invocation,
    client: &reqwest::Client,
    report: &stats::Report,
    created: &[u64],
) -> i32 {
    emit(invocation, report);
    let _ = std::io::Write::flush(&mut std::io::stdout());
    if invocation.clears_objects() {
        let prefix = crate::cli::object_prefix(
            &invocation.prefix,
            invocation.object_size,
            invocation.client_id.as_key_component(),
        );
        let hosts = invocation.endpoints.len();
        eprintln!(
            "s3wrk: cleaning {bucket}/{prefix} across {hosts} host(s), concurrency {conc}",
            bucket = invocation.bucket,
            conc = invocation.cleanup_concurrency,
        );
        let started = Instant::now();
        match crate::s3api::clear_run(client, invocation, created).await {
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
    duration: Option<Duration>,
    warmup: Option<Duration>,
    keys: ReadSet,
}

/// Which object index an issued operation uses.
///
/// Puts and prepares mint a fresh index per attempt. Gets cycle a set that
/// already exists. An empty set issues nothing, so a prepare that stored no
/// objects cannot turn into a flood of GETs.
enum ReadSet {
    Sequential,
    /// `issued % n`. `0` means there is nothing to read.
    Modulus(u64),
    Indices(Vec<u64>),
}

impl ReadSet {
    fn len(&self) -> u64 {
        match self {
            Self::Sequential => 0,
            Self::Modulus(n) => *n,
            Self::Indices(keys) => keys.len() as u64,
        }
    }

    fn has_keys(&self) -> bool {
        match self {
            Self::Sequential => true,
            Self::Modulus(0) => false,
            Self::Modulus(_) => true,
            Self::Indices(keys) => !keys.is_empty(),
        }
    }

    fn object_index(&self, issued: u64) -> u64 {
        match self {
            Self::Sequential => issued,
            Self::Modulus(n) => issued % (*n).max(1),
            Self::Indices(keys) => keys[(issued as usize) % keys.len().max(1)],
        }
    }
}

fn emit(invocation: &Invocation, report: &stats::Report) {
    if report.verify_failures > 0 {
        eprintln!(
            "s3wrk: payload verification failed on {} operation(s)",
            report.verify_failures
        );
    }
    if report.exit_code == 2 && report.verify_failures == 0 {
        match invocation.transport {
            Transport::Rdma => eprintln!(
                "s3wrk: finished without a usable RDMA receipt, or a 2xx response omitted {}",
                wire::RDMA_REPLY_HEADER
            ),
            Transport::Http => {
                eprintln!("s3wrk: finished with no successful HTTP transfer");
            }
        }
    }
    if let Some(intervals) = &report.intervals {
        write_interval_series(invocation, intervals);
    }
    if invocation.json {
        println!("{}", stats::format_json(report));
    } else {
        print!("{}", stats::format_text(report));
    }
}

/// `--interval-file` (other than `-`) receives the series. Otherwise a text
/// run prints it on stdout before the summary, and `--json` keeps stdout as
/// one document with the series embedded.
fn write_interval_series(invocation: &Invocation, intervals: &[stats::IntervalReport]) {
    let dest = invocation.interval_file.as_deref();
    if dest.is_none() || dest == Some("-") {
        if invocation.json {
            return;
        }
        if let Err(err) = stats::write_intervals(
            &mut std::io::stdout().lock(),
            invocation.interval_format,
            intervals,
        ) {
            eprintln!("s3wrk: interval series: {err}");
        }
        println!();
        return;
    }
    let path = dest.unwrap_or_default();
    match std::fs::File::create(path) {
        Ok(mut file) => {
            if let Err(err) =
                stats::write_intervals(&mut file, invocation.interval_format, intervals)
            {
                eprintln!("s3wrk: interval series {path}: {err}");
            } else {
                eprintln!("s3wrk: wrote {} intervals to {path}", intervals.len());
            }
        }
        Err(err) => eprintln!("s3wrk: interval series {path}: {err}"),
    }
}

struct EndpointTarget {
    origin: String,
    host_header: String,
}

async fn phase(
    invocation: &Invocation,
    client: &reqwest::Client,
    mode: &Mode,
    payload: &PreparedPayload,
    mut windows: Vec<Window>,
    spec: Phase,
) -> (i32, Vec<Window>, stats::Report, Vec<u64>) {
    let started = Instant::now();
    let measure_start = started + spec.warmup.unwrap_or(Duration::ZERO);
    let deadline = spec.duration.map(|duration| measure_start + duration);
    let endpoints: Vec<EndpointTarget> = invocation
        .endpoints
        .iter()
        .map(|ep| EndpointTarget {
            origin: ep.origin(),
            host_header: ep.host_header(),
        })
        .collect();
    let object_len = usize::try_from(invocation.object_size).unwrap_or(0);
    let record_ttfb = !spec.put && matches!(mode, Mode::Http { .. });
    let spares = windows.split_off(invocation.concurrent.min(windows.len()));
    let spare_count = spares.len();
    let shared = Arc::new(Shared {
        endpoints,
        access_key: invocation.access_key.clone(),
        secret_key: invocation.secret_key.clone(),
        region: invocation.region.clone(),
        bucket: invocation.bucket.clone(),
        key_prefix: object_prefix(
            &invocation.prefix,
            invocation.object_size,
            invocation.client_id.as_key_component(),
        ),
        track_created: invocation.clears_objects() || invocation.prepare_first,
        object_size: invocation.object_size,
        object_len,
        object_size_str: invocation.object_size.to_string(),
        client: client.clone(),
        mode: mode.clone(),
        spec: payload.spec,
        template: payload.template.clone(),
        verify: invocation.verify,
        put: spec.put,
        limit: spec.limit,
        keys: spec.keys,
        measure_start,
        deadline,
        interval: invocation.interval,
        record_ttfb,
        issued: AtomicU64::new(0),
        measured_issued: AtomicU64::new(0),
        spares: Mutex::new(spares),
        errors: Mutex::new(Vec::new()),
        intervals: Mutex::new(BTreeMap::new()),
    });

    let slots: Vec<Option<Window>> = match mode {
        Mode::Rdma { .. } | Mode::CuObject => windows.into_iter().map(Some).collect(),
        Mode::Http { .. } => (0..invocation.concurrent).map(|_| None).collect(),
    };
    let mut joins = Vec::with_capacity(slots.len());
    for window in slots {
        let shared = Arc::clone(&shared);
        joins.push(tokio::spawn(async move { worker(shared, window).await }));
    }
    let mut windows = Vec::with_capacity(joins.len());
    let mut created = Vec::new();
    let mut latency = stats::latency_histogram();
    let mut ttfb = stats::latency_histogram();
    let mut saw_ttfb = false;
    let mut tally = Tally::default();
    let mut stages = Stages::default();
    let mut active = 0;
    let mut quarantined = 0;
    let mut finished = started;
    for join in joins {
        match join.await {
            Ok(done) => {
                finished = finished.max(done.finished);
                tally.merge(done.tally);
                stages.merge(done.stages);
                active += usize::from(done.active);
                quarantined += done.quarantined;
                if let Some(window) = done.window {
                    windows.push(window);
                }
                created.extend(done.created);
                latency
                    .add(&done.latency)
                    .expect("worker latency histograms share bounds");
                if let Some(worker_ttfb) = done.ttfb.filter(|hist| !hist.is_empty()) {
                    ttfb.add(&worker_ttfb)
                        .expect("worker ttfb histograms share bounds");
                    saw_ttfb = true;
                }
            }
            Err(err) => {
                finished = Instant::now();
                tally.account_transport_error();
                eprintln!("s3wrk: worker stopped: {err}");
            }
        }
    }
    let mut spares = shared.spares.lock().unwrap_or_else(|err| err.into_inner());
    let replacements = spare_count - spares.len();
    windows.append(&mut spares);
    drop(spares);
    // Freeze the measured interval at `deadline` so a slow tail request that
    // finishes after the timed window cannot dilute steady-state throughput.
    let effective_end = match deadline {
        Some(limit_time) => finished.min(limit_time),
        None => finished,
    };
    let elapsed = effective_end.saturating_duration_since(measure_start);
    {
        let errors = shared.errors.lock().unwrap_or_else(|err| err.into_inner());
        for message in errors.iter() {
            eprintln!("s3wrk: {message}");
        }
    }
    let (intervals, steady) = if let Some(step) = invocation.interval {
        let buckets = {
            let mut guard = shared
                .intervals
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            std::mem::take(&mut *guard)
        };
        let (rows, steady) =
            stats::finalize_intervals(buckets, step, elapsed, invocation.interval_trim);
        (Some(rows), steady)
    } else {
        (None, None)
    };
    let mut report = stats::report(
        spec.name,
        invocation.transport,
        invocation
            .transport
            .uses_rdma()
            .then_some(invocation.rdma_backend.as_str()),
        invocation.object_size,
        invocation.concurrent,
        elapsed,
        &tally,
        &latency,
        saw_ttfb.then_some(&ttfb),
        intervals,
        steady,
        invocation.client_id.label(),
    );
    report.active_workers_end = active;
    report.quarantined_windows = quarantined;
    report.replacement_windows = replacements;
    if quarantined > 0 {
        eprintln!("s3wrk: {}: {quarantined} quarantined windows, {replacements} replacements, {active} workers remaining", spec.name);
    }
    report.response_headers = stages.headers.as_ref().map(stats::latency_view);
    report.response_drain = stages.drain.as_ref().map(stats::latency_view);
    report.token_acquire = stages.acquire.as_ref().map(stats::latency_view);
    report.token_release = stages.release.as_ref().map(stats::latency_view);
    (report.exit_code, windows, report, created)
}

#[derive(Default)]
struct Stages {
    headers: Option<Histogram<u64>>,
    drain: Option<Histogram<u64>>,
    acquire: Option<Histogram<u64>>,
    release: Option<Histogram<u64>>,
}

impl Stages {
    fn record(&mut self, transfer: &Transfer) {
        fn sample(slot: &mut Option<Histogram<u64>>, ns: u64) {
            let hist = slot.get_or_insert_with(|| {
                Histogram::new_with_bounds(1, 3_600_000_000_000, 2).expect("stage histogram bounds")
            });
            stats::record_ns(hist, ns);
        }
        sample(&mut self.headers, transfer.headers_ns);
        sample(
            &mut self.drain,
            transfer.elapsed_ns.saturating_sub(transfer.headers_ns),
        );
        if let Some((acquire, release)) = transfer.token_ns {
            sample(&mut self.acquire, acquire);
            sample(&mut self.release, release);
        }
    }

    fn merge(&mut self, other: Self) {
        for (slot, source) in [
            (&mut self.headers, other.headers),
            (&mut self.drain, other.drain),
            (&mut self.acquire, other.acquire),
            (&mut self.release, other.release),
        ] {
            if let Some(hist) = source {
                if let Some(target) = slot {
                    target.add(&hist).expect("stage histograms share bounds");
                } else {
                    *slot = Some(hist);
                }
            }
        }
    }
}

struct WorkerDone {
    tally: Tally,
    stages: Stages,
    active: bool,
    quarantined: usize,
    finished: Instant,
    window: Option<Window>,
    created: Vec<u64>,
    latency: Histogram<u64>,
    ttfb: Option<Histogram<u64>>,
}

/// Per-worker scratch used only when the payload is not the shared template.
/// PUT verify/dedup fills `put` before the timer. GET verify poisons `recv`
/// before the timer and compares it after.
struct Scratch {
    put: Vec<u8>,
    recv: Vec<u8>,
}

struct OpenInterval {
    index: u64,
    bucket: IntervalBucket,
}

struct Transfer {
    outcome: Outcome,
    elapsed_ns: u64,
    headers_ns: u64,
    token_ns: Option<(u64, u64)>,
    ttfb_ns: Option<u64>,
    completed: Instant,
    /// Keep the registered window because DMA may still be in flight.
    quarantine: bool,
}

async fn worker(shared: Arc<Shared>, mut window: Option<Window>) -> WorkerDone {
    let mut tally = Tally::default();
    let mut stages = Stages::default();
    let mut quarantined = 0;
    // Local to the worker. Failures are not recorded, so a 503 storm does not
    // allocate an index per attempt. Only a successful PUT/prepare is a key.
    let mut created = Vec::new();
    // One histogram per worker. Merging at the end avoids a lock on every op.
    let mut latency = stats::latency_histogram();
    let mut ttfb = shared.record_ttfb.then(stats::latency_histogram);
    let mut open: Option<OpenInterval> = None;
    let mut signer = Signer::new(&shared.access_key, &shared.secret_key, &shared.region);
    let mut scratch = Scratch {
        put: if !mode_is_rdma(&shared.mode) && shared.put && shared.spec.needs_per_object() {
            shared.template.to_vec()
        } else {
            Vec::new()
        },
        recv: if !mode_is_rdma(&shared.mode) && !shared.put && shared.verify {
            vec![0u8; shared.object_len]
        } else {
            Vec::new()
        },
    };
    let dram_buf = match (&shared.mode, window.as_ref()) {
        (Mode::Rdma { .. }, Some(win)) => match wire::dram_buffer(win.addr(), shared.object_size) {
            Ok(buf) => Some(buf),
            Err(err) => {
                tally.account_transport_error();
                shared.push_error(err);
                return WorkerDone {
                    tally,
                    stages,
                    active: false,
                    quarantined,
                    finished: Instant::now(),
                    window,
                    created,
                    latency,
                    ttfb,
                };
            }
        },
        (Mode::CuObject, Some(win)) if win.is_cuobject() => None,
        (Mode::CuObject, _) => {
            tally.account_transport_error();
            shared.push_error("internal: cuObject worker is missing its window".into());
            return WorkerDone {
                tally,
                stages,
                active: false,
                quarantined,
                finished: Instant::now(),
                window,
                created,
                latency,
                ttfb,
            };
        }
        _ => None,
    };
    let mut key = shared.key_prefix.clone();
    while let Some(index) = shared.next_index() {
        let key_index = shared.keys.object_index(index);
        let endpoint = &shared.endpoints[index as usize % shared.endpoints.len()];
        key.truncate(shared.key_prefix.len());
        write!(key, "{key_index:016}").expect("write object index to String");
        match execute(
            &shared,
            &mut signer,
            dram_buf.as_deref(),
            &mut window,
            &mut scratch,
            endpoint,
            &key,
            key_index,
        )
        .await
        {
            Ok(transfer) => {
                if transfer.quarantine {
                    if let Some(held) = window.take() {
                        held.quarantine();
                    }
                    shared.push_error(format!(
                        "{} {} {key}: RDMA window kept after an uncertain transfer",
                        if shared.put { "PUT" } else { "GET" },
                        endpoint.origin,
                    ));
                }
                if shared.track_created && shared.put && transfer.outcome.is_success() {
                    created.push(key_index);
                }
                if shared.in_measurement_window(transfer.completed) {
                    tally.account_outcome(&transfer.outcome);
                    if transfer.outcome.is_success() {
                        stages.record(&transfer);
                    } else {
                        shared.push_error(format!(
                            "{} {} {key}: {}",
                            if shared.put { "PUT" } else { "GET" },
                            endpoint.origin,
                            outcome_message(&transfer.outcome)
                        ));
                    }
                    note_sample(
                        &shared,
                        &mut latency,
                        &mut ttfb,
                        &mut open,
                        &transfer.outcome,
                        transfer.elapsed_ns,
                        transfer.ttfb_ns,
                        transfer.completed,
                    );
                }
            }
            Err((err, completed_at)) => {
                if window.as_ref().is_some_and(Window::cuobject_has_token) {
                    if let Some(held) = window.take() {
                        held.quarantine();
                    }
                }
                if shared.in_measurement_window(completed_at) {
                    tally.account_transport_error();
                    note_sample(
                        &shared,
                        &mut latency,
                        &mut ttfb,
                        &mut open,
                        &Outcome::Rejected {
                            status: 0,
                            had_receipt: false,
                            reason: err.clone(),
                        },
                        0,
                        None,
                        completed_at,
                    );
                    shared.push_error(format!(
                        "{} {} {key}: {err}",
                        if shared.put { "PUT" } else { "GET" },
                        endpoint.origin,
                    ));
                }
            }
        }
        if window.is_none() && mode_is_rdma(&shared.mode) {
            quarantined += 1;
            window = shared
                .spares
                .lock()
                .unwrap_or_else(|err| err.into_inner())
                .pop();
            if window.is_none() {
                break;
            }
        }
    }
    if let Some(slot) = open.take() {
        shared.merge_interval(slot.index, slot.bucket);
    }
    WorkerDone {
        tally,
        stages,
        active: window.is_some() || !mode_is_rdma(&shared.mode),
        quarantined,
        finished: Instant::now(),
        window,
        created,
        latency,
        ttfb,
    }
}

fn note_sample(
    shared: &Shared,
    latency: &mut Histogram<u64>,
    ttfb: &mut Option<Histogram<u64>>,
    open: &mut Option<OpenInterval>,
    outcome: &Outcome,
    elapsed_ns: u64,
    ttfb_ns: Option<u64>,
    completed: Instant,
) {
    if outcome.is_success() {
        stats::record_ns(latency, elapsed_ns);
        if let (Some(hist), Some(ns)) = (ttfb.as_mut(), ttfb_ns) {
            stats::record_ns(hist, ns);
        }
    }
    let Some(step) = shared.interval else {
        return;
    };
    let index = stats::interval_index(completed, shared.measure_start, step);
    if open.as_ref().is_some_and(|slot| slot.index != index) {
        if let Some(slot) = open.take() {
            shared.merge_interval(slot.index, slot.bucket);
        }
    }
    let slot = open.get_or_insert_with(|| OpenInterval {
        index,
        bucket: IntervalBucket::new(),
    });
    if outcome.is_success() {
        slot.bucket.ops += 1;
        slot.bucket.bytes = slot.bucket.bytes.saturating_add(shared.object_size);
        stats::record_ns(&mut slot.bucket.latency, elapsed_ns);
    } else {
        slot.bucket.errors += 1;
        if outcome.is_verify_mismatch() {
            slot.bucket.verify_failures += 1;
        }
    }
}

async fn execute(
    shared: &Shared,
    signer: &mut Signer,
    dram_buf: Option<&str>,
    window: &mut Option<Window>,
    scratch: &mut Scratch,
    endpoint: &EndpointTarget,
    key: &str,
    key_index: u64,
) -> Result<Transfer, (String, Instant)> {
    match &shared.mode {
        Mode::Rdma { .. } => {
            let Some(buffer) = dram_buf else {
                return Err((
                    "internal: RDMA worker is missing its window".into(),
                    Instant::now(),
                ));
            };
            execute_rdma(shared, signer, buffer, window, endpoint, key, key_index).await
        }
        Mode::CuObject => execute_cuobject(shared, signer, window, endpoint, key, key_index).await,
        Mode::Http { .. } => execute_http(shared, signer, scratch, endpoint, key, key_index).await,
    }
}

async fn execute_rdma(
    shared: &Shared,
    signer: &mut Signer,
    buffer: &str,
    window: &mut Option<Window>,
    endpoint: &EndpointTarget,
    key: &str,
    key_index: u64,
) -> Result<Transfer, (String, Instant)> {
    // Stamp or poison before signing so neither sits inside the timed section.
    // The NIC reads or writes the registered window; the HTTP body stays empty.
    if let Some(win) = window.as_mut() {
        if shared.put && shared.spec.needs_per_object() {
            engine::prepare_object_bytes(
                win.bytes_mut(shared.object_len),
                &shared.template,
                shared.spec,
                key_index,
            );
        } else if !shared.put && shared.verify {
            engine::poison_payload(win.bytes_mut(shared.object_len));
        }
    }
    let (agent_name, metadata_b64) = match &shared.mode {
        Mode::Rdma {
            agent_name,
            metadata_b64,
        } => (agent_name.as_str(), metadata_b64.as_str()),
        Mode::Http { .. } | Mode::CuObject => {
            return Err((
                "internal: NIXL request while transport is not nixl".into(),
                Instant::now(),
            ));
        }
    };
    let uri = sigv4::object_uri(&shared.bucket, key);
    let url = format!("{}{uri}", endpoint.origin);
    let put_headers = [
        ("user-agent", "s3wrk"),
        (wire::NIXL_AGENT_HEADER, agent_name),
        (wire::NIXL_METADATA_HEADER, metadata_b64),
        (wire::NIXL_BUFFER_HEADER, buffer),
        ("content-length", "0"),
    ];
    let refs: &[(&str, &str)] = if shared.put {
        &put_headers
    } else {
        &put_headers[..4]
    };
    let signed = signer
        .sign(
            if shared.put { "PUT" } else { "GET" },
            &uri,
            &[],
            &endpoint.host_header,
            refs,
            std::time::SystemTime::now(),
            None,
        )
        .map_err(|err| (err, Instant::now()))?;

    let method = if shared.put {
        reqwest::Method::PUT
    } else {
        reqwest::Method::GET
    };
    let mut builder = shared.client.request(method, &url);
    for (name, value) in refs {
        builder = builder.header(*name, *value);
    }
    builder = builder
        .header("x-amz-date", &signed.amz_date)
        .header("x-amz-content-sha256", &signed.payload_hash)
        .header("authorization", &signed.authorization);
    if shared.put {
        builder = builder.body("");
    }
    let request = builder
        .build()
        .map_err(|err| (err.to_string(), Instant::now()))?;
    let mut transfer = rdma_exchange(shared, request).await.inspect_err(|_| {
        if let Some(held) = window.take() {
            held.quarantine();
        }
    })?;
    // The compare is after the timer. A window the server never wrote is
    // still the poison pattern and fails here.
    if shared.verify && !shared.put && transfer.outcome.is_success() {
        let matched = window.as_mut().is_some_and(|win| {
            engine::contents_match(
                win.bytes_mut(shared.object_len),
                &shared.template,
                shared.spec,
                key_index,
            )
        });
        if !matched {
            transfer.outcome = Outcome::VerifyMismatch { had_receipt: true };
        }
    }
    Ok(transfer)
}

fn unsent_error(win: &mut Window, message: String) -> (String, Instant) {
    let message = match win.release_cuobject_token() {
        Ok(()) => message,
        Err(err) => format!("{message}; token release failed: {err}"),
    };
    (message, Instant::now())
}

async fn execute_cuobject(
    shared: &Shared,
    signer: &mut Signer,
    window: &mut Option<Window>,
    endpoint: &EndpointTarget,
    key: &str,
    key_index: u64,
) -> Result<Transfer, (String, Instant)> {
    let Some(win) = window.as_mut() else {
        return Err((
            "internal: cuObject worker is missing its window".into(),
            Instant::now(),
        ));
    };
    if shared.put && shared.spec.needs_per_object() {
        engine::prepare_object_bytes(
            win.bytes_mut(shared.object_len),
            &shared.template,
            shared.spec,
            key_index,
        );
    } else if !shared.put && shared.verify {
        engine::poison_payload(win.bytes_mut(shared.object_len));
    }
    let acquiring = Instant::now();
    let token = match win.acquire_cuobject_token(shared.put, shared.object_len) {
        Ok(token) => token,
        Err(err) if win.cuobject_has_token() => return Err(unsent_error(win, err)),
        Err(err) => return Err((err, Instant::now())),
    };
    let acquire_ns = acquiring.elapsed().as_nanos() as u64;
    let uri = sigv4::object_uri(&shared.bucket, key);
    let url = format!("{}{uri}", endpoint.origin);
    let put_headers = [
        ("user-agent", "s3wrk"),
        (wire::CUOBJECT_TOKEN_HEADER, token.as_str()),
        ("content-length", "0"),
    ];
    let refs: &[(&str, &str)] = if shared.put {
        &put_headers
    } else {
        &put_headers[..2]
    };
    let signed = match signer.sign(
        if shared.put { "PUT" } else { "GET" },
        &uri,
        &[],
        &endpoint.host_header,
        refs,
        std::time::SystemTime::now(),
        None,
    ) {
        Ok(signed) => signed,
        Err(err) => return Err(unsent_error(win, err)),
    };

    let method = if shared.put {
        reqwest::Method::PUT
    } else {
        reqwest::Method::GET
    };
    let mut builder = shared.client.request(method, &url);
    for (name, value) in refs {
        builder = builder.header(*name, *value);
    }
    builder = builder
        .header("x-amz-date", &signed.amz_date)
        .header("x-amz-content-sha256", &signed.payload_hash)
        .header("authorization", &signed.authorization);
    if shared.put {
        builder = builder.body("");
    }
    let request = match builder.build() {
        Ok(request) => request,
        Err(err) => return Err(unsent_error(win, err.to_string())),
    };
    let mut transfer = rdma_exchange(shared, request).await?;
    if crate::cuobject::token_may_release(true, !transfer.quarantine) {
        let releasing = Instant::now();
        win.release_cuobject_token()
            .map_err(|err| (err, Instant::now()))?;
        transfer.token_ns = Some((acquire_ns, releasing.elapsed().as_nanos() as u64));
        if shared.verify
            && !shared.put
            && !engine::contents_match(
                win.bytes_mut(shared.object_len),
                &shared.template,
                shared.spec,
                key_index,
            )
        {
            transfer.outcome = Outcome::VerifyMismatch { had_receipt: true };
        }
    }
    Ok(transfer)
}

async fn rdma_exchange(
    shared: &Shared,
    request: reqwest::Request,
) -> Result<Transfer, (String, Instant)> {
    let started = Instant::now();
    let response = match shared.client.execute(request).await {
        Ok(response) => response,
        Err(err) => {
            // The request may have reached the server. Keep the window.
            return Err((err.to_string(), Instant::now()));
        }
    };
    let headers_ns = started.elapsed().as_nanos() as u64;
    let status = response.status().as_u16();
    let mut body_len = 0u64;
    let mut response = response;
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) => body_len += chunk.len() as u64,
            Ok(None) => break,
            Err(err) => return Err((err.to_string(), Instant::now())),
        }
    }
    let completed = Instant::now();
    let elapsed_ns = completed.saturating_duration_since(started).as_nanos() as u64;
    let outcome = wire::classify(
        status,
        response.headers(),
        body_len,
        200,
        shared.object_size,
    );
    // A malformed or contradictory receipt counts as present, not proof of completion.
    let quarantine = !outcome.is_success();
    Ok(Transfer {
        outcome,
        elapsed_ns,
        headers_ns,
        token_ns: None,
        ttfb_ns: None,
        completed,
        quarantine,
    })
}

async fn execute_http(
    shared: &Shared,
    signer: &mut Signer,
    scratch: &mut Scratch,
    endpoint: &EndpointTarget,
    key: &str,
    key_index: u64,
) -> Result<Transfer, (String, Instant)> {
    // Unique content is copied into a `Bytes` before the timer. The default
    // path only bumps the refcount of the shared buffer.
    let body = if shared.put {
        if shared.spec.needs_per_object() {
            engine::prepare_object_bytes(
                &mut scratch.put,
                &shared.template,
                shared.spec,
                key_index,
            );
            Some(Bytes::copy_from_slice(&scratch.put))
        } else {
            match &shared.mode {
                Mode::Http { payload } => {
                    if payload.len() != shared.object_len {
                        return Err((
                            "internal: HTTP payload length does not match the object size".into(),
                            Instant::now(),
                        ));
                    }
                    Some(payload.clone())
                }
                Mode::Rdma { .. } | Mode::CuObject => {
                    return Err((
                        "internal: HTTP request while transport is rdma".into(),
                        Instant::now(),
                    ));
                }
            }
        }
    } else {
        if shared.verify {
            engine::poison_payload(&mut scratch.recv);
        }
        None
    };
    let uri = sigv4::object_uri(&shared.bucket, key);
    let url = format!("{}{uri}", endpoint.origin);
    let put_headers = [
        ("user-agent", "s3wrk"),
        ("content-length", shared.object_size_str.as_str()),
    ];
    let refs: &[(&str, &str)] = if shared.put {
        &put_headers
    } else {
        &put_headers[..1]
    };
    // UNSIGNED-PAYLOAD matches the RDMA data path, so HTTP mode does not
    // hash the object on every request.
    let signed = signer
        .sign(
            if shared.put { "PUT" } else { "GET" },
            &uri,
            &[],
            &endpoint.host_header,
            refs,
            std::time::SystemTime::now(),
            None,
        )
        .map_err(|err| (err, Instant::now()))?;

    let method = if shared.put {
        reqwest::Method::PUT
    } else {
        reqwest::Method::GET
    };
    let mut builder = shared.client.request(method, &url);
    for (name, value) in refs {
        builder = builder.header(*name, *value);
    }
    builder = builder
        .header("x-amz-date", &signed.amz_date)
        .header("x-amz-content-sha256", &signed.payload_hash)
        .header("authorization", &signed.authorization);
    if let Some(body) = body {
        builder = builder.body(body);
    }
    let request = builder
        .build()
        .map_err(|err| (err.to_string(), Instant::now()))?;
    let started = Instant::now();
    let mut response = shared
        .client
        .execute(request)
        .await
        .map_err(|err| (err.to_string(), Instant::now()))?;
    let headers_ns = started.elapsed().as_nanos() as u64;
    let status = response.status().as_u16();
    // Stream-drain the body chunk by chunk so the transfer is end-to-end and
    // the length is real without allocating a full 64 MiB buffer per GET.
    // `--verify` is the exception: the bytes have to be retained so the
    // compare can run after the timer. TTFB is the first non-empty chunk.
    let mut body_len = 0u64;
    let mut filled = 0usize;
    let mut ttfb_ns = None;
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|err| (err.to_string(), Instant::now()))?
    {
        if ttfb_ns.is_none() && !chunk.is_empty() && !shared.put {
            ttfb_ns = Some(started.elapsed().as_nanos() as u64);
        }
        body_len += chunk.len() as u64;
        if shared.verify && !shared.put {
            let room = scratch.recv.len().saturating_sub(filled);
            let n = room.min(chunk.len());
            scratch.recv[filled..filled + n].copy_from_slice(&chunk[..n]);
            filled += n;
        }
    }
    let completed = Instant::now();
    let elapsed_ns = completed.saturating_duration_since(started).as_nanos() as u64;
    let mut outcome = wire::classify_http(status, body_len, shared.put, shared.object_size);
    if shared.verify && !shared.put && outcome.is_success() {
        let got = &scratch.recv[..filled.min(scratch.recv.len())];
        if !engine::contents_match(got, &shared.template, shared.spec, key_index) {
            outcome = Outcome::VerifyMismatch { had_receipt: false };
        }
    }
    Ok(Transfer {
        outcome,
        elapsed_ns,
        headers_ns,
        token_ns: None,
        ttfb_ns,
        completed,
        quarantine: false,
    })
}

/// Headers on an RDMA data request. The body stays empty; NIXL moves the bytes.
#[cfg(test)]
fn rdma_request_headers(
    agent_name: &str,
    metadata_b64: &str,
    buffer: &str,
    put: bool,
) -> Vec<(String, String)> {
    let mut owned = vec![
        ("user-agent".to_string(), "s3wrk".to_string()),
        (wire::NIXL_AGENT_HEADER.to_string(), agent_name.to_string()),
        (
            wire::NIXL_METADATA_HEADER.to_string(),
            metadata_b64.to_string(),
        ),
        (wire::NIXL_BUFFER_HEADER.to_string(), buffer.to_string()),
    ];
    if put {
        owned.push(("content-length".to_string(), "0".to_string()));
    }
    owned
}

/// Headers on a cuObject data request. The body stays empty; the token names
/// the registered host buffer. NIXL descriptor headers are not sent.
#[cfg(test)]
fn cuobject_request_headers(token: &str, put: bool) -> Vec<(String, String)> {
    let mut owned = vec![
        ("user-agent".to_string(), "s3wrk".to_string()),
        (wire::CUOBJECT_TOKEN_HEADER.to_string(), token.to_string()),
    ];
    if put {
        owned.push(("content-length".to_string(), "0".to_string()));
    }
    owned
}

/// Headers on an HTTP data request. No NIXL metadata. PUT names the real length.
#[cfg(test)]
fn http_request_headers(put: bool, object_size: u64) -> Vec<(String, String)> {
    let mut owned = vec![("user-agent".to_string(), "s3wrk".to_string())];
    if put {
        owned.push(("content-length".to_string(), object_size.to_string()));
    }
    owned
}

struct Shared {
    endpoints: Vec<EndpointTarget>,
    access_key: String,
    secret_key: String,
    region: String,
    bucket: String,
    key_prefix: String,
    track_created: bool,
    object_size: u64,
    object_len: usize,
    object_size_str: String,
    client: reqwest::Client,
    mode: Mode,
    spec: PayloadSpec,
    template: Bytes,
    verify: bool,
    put: bool,
    limit: Option<u64>,
    keys: ReadSet,
    measure_start: Instant,
    deadline: Option<Instant>,
    interval: Option<Duration>,
    record_ttfb: bool,
    issued: AtomicU64,
    measured_issued: AtomicU64,
    spares: Mutex<Vec<Window>>,
    errors: Mutex<Vec<String>>,
    intervals: Mutex<BTreeMap<u64, IntervalBucket>>,
}

impl Shared {
    fn in_measurement_window(&self, completed_at: Instant) -> bool {
        if completed_at < self.measure_start {
            return false;
        }
        if let Some(deadline) = self.deadline {
            if completed_at > deadline {
                return false;
            }
        }
        true
    }

    fn next_index(&self) -> Option<u64> {
        if !self.keys.has_keys() {
            return None;
        }
        let now = Instant::now();
        if let Some(deadline) = self.deadline {
            if now >= deadline {
                return None;
            }
        }
        if let Some(limit) = self.limit {
            if now >= self.measure_start {
                let measured = self.measured_issued.fetch_add(1, Ordering::Relaxed);
                if measured >= limit {
                    return None;
                }
            }
        }
        Some(self.issued.fetch_add(1, Ordering::Relaxed))
    }

    fn merge_interval(&self, index: u64, bucket: IntervalBucket) {
        let mut map = self.intervals.lock().unwrap_or_else(|err| err.into_inner());
        match map.entry(index) {
            std::collections::btree_map::Entry::Occupied(mut slot) => {
                slot.get_mut().merge(bucket);
            }
            std::collections::btree_map::Entry::Vacant(slot) => {
                slot.insert(bucket);
            }
        }
    }

    fn push_error(&self, message: String) {
        let mut errors = self.errors.lock().unwrap_or_else(|err| err.into_inner());
        if errors.len() < 8 {
            errors.push(message);
        } else if errors.len() == 8 {
            errors.push("further errors omitted".to_string());
        }
    }
}

fn outcome_message(outcome: &Outcome) -> String {
    match outcome {
        Outcome::Success { bytes } | Outcome::Http { bytes } => {
            format!("transferred {bytes} bytes")
        }
        Outcome::MissingReply { status, body_len } => format!(
            "missing {} (HTTP {status}, HTTP body {body_len} bytes)",
            wire::RDMA_REPLY_HEADER
        ),
        Outcome::Rejected { status, reason, .. } => format!("HTTP {status}: {reason}"),
        Outcome::VerifyMismatch { .. } => "payload verification failed".into(),
    }
}

fn http_client(invocation: &Invocation) -> Result<reqwest::Client, String> {
    let mut builder = reqwest::Client::builder()
        .http1_only()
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::{object_key, Endpoint, Scheme};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    #[test]
    fn rdma_headers_advertise_nixl_and_an_empty_body() {
        let headers = rdma_request_headers("agent", "b64", "dram:0:4096:4", true);
        assert!(headers
            .iter()
            .any(|(name, value)| name == wire::NIXL_AGENT_HEADER && value == "agent"));
        assert!(headers
            .iter()
            .any(|(name, value)| name == wire::NIXL_METADATA_HEADER && value == "b64"));
        assert!(headers
            .iter()
            .any(|(name, value)| name == wire::NIXL_BUFFER_HEADER && value == "dram:0:4096:4"));
        assert!(headers
            .iter()
            .any(|(name, value)| name == "content-length" && value == "0"));
        let get = rdma_request_headers("agent", "b64", "dram:0:1:4", false);
        assert!(get.iter().all(|(name, _)| name != "content-length"));
        assert!(get.iter().any(|(name, _)| name == wire::NIXL_BUFFER_HEADER));
        assert!(headers
            .iter()
            .all(|(name, _)| name != wire::CUOBJECT_TOKEN_HEADER));
    }

    #[test]
    fn cuobject_headers_sign_a_token_and_omit_nixl_descriptors() {
        let headers = cuobject_request_headers("tok:16:put:1", true);
        assert!(headers.iter().any(|(name, value)| {
            name == wire::CUOBJECT_TOKEN_HEADER && value == "tok:16:put:1"
        }));
        assert!(headers
            .iter()
            .any(|(name, value)| name == "content-length" && value == "0"));
        assert!(headers
            .iter()
            .all(|(name, _)| !name.starts_with("x-rustfs-nixl")));
        let get = cuobject_request_headers("tok:16:get:1", false);
        assert!(get.iter().all(|(name, _)| name != "content-length"));
        assert!(get
            .iter()
            .any(|(name, _)| name == wire::CUOBJECT_TOKEN_HEADER));
        assert!(get
            .iter()
            .all(|(name, _)| !name.starts_with("x-rustfs-nixl")));
    }

    #[test]
    fn http_headers_omit_nixl_and_name_the_object_length() {
        let headers = http_request_headers(true, 128);
        assert!(headers
            .iter()
            .all(|(name, _)| !name.starts_with("x-rustfs-nixl")));
        assert!(headers
            .iter()
            .any(|(name, value)| name == "content-length" && value == "128"));
        let get = http_request_headers(false, 128);
        assert!(get.iter().all(|(name, _)| name != "content-length"));
        assert!(get
            .iter()
            .all(|(name, _)| !name.starts_with("x-rustfs-nixl")));
    }

    #[test]
    fn http_put_payload_is_one_shared_buffer() {
        let payload = http_payload(1024 * 1024);
        let cloned = payload.clone();
        assert_eq!(payload.len(), 1024 * 1024);
        assert_eq!(payload.as_ptr(), cloned.as_ptr());
        assert!(payload.iter().any(|byte| *byte != 0));
        let mut painted = vec![0u8; payload.len()];
        crate::engine::paint_payload(&mut painted);
        assert_eq!(&payload[..], painted.as_slice());
    }

    #[tokio::test]
    async fn http_runner_refuses_rdma_transport() {
        let mut invocation = http_inv(&[1], Op::Put, 32, 1, 1, false, true);
        invocation.transport = Transport::Rdma;
        assert_eq!(run_http(invocation).await, 1);
    }

    #[tokio::test]
    async fn http_put_sends_the_body_without_nixl_headers_and_cleans_up() {
        let mock = Arc::new(Mock::new(128, 128));
        let port = spawn(&mock).await;
        let code = timeout(run_http(http_inv(
            &[port],
            Op::Put,
            128,
            4,
            2,
            false,
            false,
        )))
        .await;
        assert_eq!(code, 0);
        let hits = mock.hits();
        assert_no_nixl(&hits);
        let puts = object_hits(&hits, "PUT");
        assert_eq!(puts.len(), 4, "hits={hits:?}");
        let expected = http_payload(128);
        let mut paths = Vec::new();
        for hit in &puts {
            assert_eq!(
                header(hit, "x-amz-content-sha256"),
                Some(wire::UNSIGNED_PAYLOAD)
            );
            assert_eq!(header(hit, "content-length"), Some("128"));
            assert_eq!(header(hit, "user-agent"), Some("s3wrk"));
            assert!(header(hit, "authorization").is_some());
            assert_eq!(hit.body.as_slice(), expected.as_ref());
            paths.push(hit.path.clone());
        }
        paths.sort();
        let mut want: Vec<_> = (0..4)
            .map(|index| format!("/bench/{}", object_key("s3wrk", 128, None, index)))
            .collect();
        want.sort();
        assert_eq!(paths, want);
        assert_control_plane_hashes_its_body(&hits);
        assert_deleted(&hits, 128, 4);
    }

    #[tokio::test]
    async fn http_get_drains_the_body_and_checks_its_length() {
        let mock = Arc::new(Mock::new(64, 64));
        let port = spawn(&mock).await;
        let code = timeout(run_http(http_inv(&[port], Op::Get, 64, 3, 2, false, true))).await;
        assert_eq!(code, 0, "short or unread bodies would not succeed");
        let hits = mock.hits();
        assert_no_nixl(&hits);
        let gets = object_hits(&hits, "GET");
        assert_eq!(gets.len(), 3, "hits={hits:?}");
        for hit in &gets {
            assert_eq!(
                header(hit, "x-amz-content-sha256"),
                Some(wire::UNSIGNED_PAYLOAD)
            );
            assert!(header(hit, "authorization").is_some());
            assert!(hit
                .headers
                .iter()
                .all(|(name, _)| !name.starts_with("x-rustfs-nixl")));
        }
        assert!(hits.iter().all(|hit| hit.method != "POST"));
    }

    #[tokio::test]
    async fn http_get_short_body_fails_without_calling_it_a_missing_receipt() {
        // Chunked, with no content-length, so the only way to know the length
        // is to read the body. A 200 of the wrong size is a failed op, not an
        // RDMA missing-reply.
        let mock = Arc::new(Mock::new(64, 1));
        let port = spawn(&mock).await;
        let code = timeout(run_http(http_inv(&[port], Op::Get, 64, 2, 1, false, true))).await;
        assert_eq!(code, 2);
        let hits = mock.hits();
        assert_no_nixl(&hits);
        assert_eq!(object_hits(&hits, "GET").len(), 2);
    }

    #[tokio::test]
    async fn http_prepare_writes_the_working_set_and_does_not_delete_it() {
        let mock = Arc::new(Mock::new(32, 32));
        let port = spawn(&mock).await;
        let code = timeout(run_http(http_inv(
            &[port],
            Op::Prepare,
            32,
            3,
            2,
            false,
            false,
        )))
        .await;
        assert_eq!(code, 0);
        let hits = mock.hits();
        assert_no_nixl(&hits);
        assert_eq!(object_hits(&hits, "PUT").len(), 3);
        assert!(object_hits(&hits, "GET").is_empty());
        assert!(hits.iter().all(|hit| hit.method != "POST"));
        let expected = http_payload(32);
        for hit in object_hits(&hits, "PUT") {
            assert_eq!(hit.body.as_slice(), expected.as_ref());
            assert_eq!(
                header(&hit, "x-amz-content-sha256"),
                Some(wire::UNSIGNED_PAYLOAD)
            );
        }
    }

    #[tokio::test]
    async fn http_get_prepare_puts_then_gets_then_cleans_up() {
        let mock = Arc::new(Mock::new(48, 48));
        let port = spawn(&mock).await;
        let code = timeout(run_http(http_inv(&[port], Op::Get, 48, 3, 2, true, false))).await;
        assert_eq!(code, 0);
        let hits = mock.hits();
        assert_no_nixl(&hits);
        let puts = object_hits(&hits, "PUT");
        let gets = object_hits(&hits, "GET");
        assert_eq!(puts.len(), 3, "hits={hits:?}");
        assert_eq!(gets.len(), 3, "hits={hits:?}");
        let expected = http_payload(48);
        for hit in &puts {
            assert_eq!(hit.body.as_slice(), expected.as_ref());
            assert_eq!(header(hit, "content-length"), Some("48"));
            assert_eq!(
                header(hit, "x-amz-content-sha256"),
                Some(wire::UNSIGNED_PAYLOAD)
            );
        }
        for hit in &gets {
            assert_eq!(
                header(hit, "x-amz-content-sha256"),
                Some(wire::UNSIGNED_PAYLOAD)
            );
        }
        // Prepare runs before the measured GET, so the first object request is a PUT.
        let first_object = hits
            .iter()
            .find(|hit| hit.path.contains("/s3wrk/"))
            .unwrap();
        assert_eq!(first_object.method, "PUT");
        assert_deleted(&hits, 48, 3);
    }

    #[tokio::test]
    async fn http_put_noclear_skips_delete() {
        let mock = Arc::new(Mock::new(16, 16));
        let port = spawn(&mock).await;
        let code = timeout(run_http(http_inv(&[port], Op::Put, 16, 2, 1, false, true))).await;
        assert_eq!(code, 0);
        let hits = mock.hits();
        assert_no_nixl(&hits);
        assert_eq!(object_hits(&hits, "PUT").len(), 2);
        assert!(hits.iter().all(|hit| hit.method != "POST"));
        assert!(hits.iter().all(|hit| hit.method != "GET"));
    }

    #[tokio::test]
    async fn http_put_round_robins_hosts() {
        let left = Arc::new(Mock::new(32, 32));
        let right = Arc::new(Mock::new(32, 32));
        let left_port = spawn(&left).await;
        let right_port = spawn(&right).await;
        let code = timeout(run_http(http_inv(
            &[left_port, right_port],
            Op::Put,
            32,
            4,
            2,
            false,
            true,
        )))
        .await;
        assert_eq!(code, 0);
        assert_eq!(object_hits(&left.hits(), "PUT").len(), 2);
        assert_eq!(object_hits(&right.hits(), "PUT").len(), 2);
        assert_no_nixl(&left.hits());
        assert_no_nixl(&right.hits());
        let mut indexes = Vec::new();
        for hit in object_hits(&left.hits(), "PUT")
            .into_iter()
            .chain(object_hits(&right.hits(), "PUT"))
        {
            indexes.push(hit.path.rsplit('/').next().unwrap().to_string());
        }
        indexes.sort();
        assert_eq!(
            indexes,
            vec![
                "0000000000000000".to_string(),
                "0000000000000001".to_string(),
                "0000000000000002".to_string(),
                "0000000000000003".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn http_put_cleanup_deletes_only_keys_that_survived_http_503() {
        // More failures than one DeleteObjects batch, and the successes are
        // not `0..n`. Cleanup used to walk every attempted index.
        let attempts = 10_000u64;
        let ok = [7u64, 100, 2_500, 8_000, 9_999];
        let mock = Arc::new(Mock::failing_puts(8, 8, &ok));
        let port = spawn(&mock).await;
        let code = timeout_in(
            Duration::from_secs(60),
            run_http(http_inv(&[port], Op::Put, 8, attempts, 16, false, false)),
        )
        .await;
        assert_eq!(code, 0);
        let hits = mock.hits();
        assert_no_nixl(&hits);
        assert_eq!(object_hits(&hits, "PUT").len(), attempts as usize);
        let mut want: Vec<_> = ok
            .iter()
            .map(|index| object_key("s3wrk", 8, None, *index))
            .collect();
        want.sort();
        assert_eq!(deleted_keys(&hits), want);
        let posts = hits.iter().filter(|hit| hit.method == "POST").count();
        assert_eq!(
            posts, 1,
            "failed attempts were expanded into extra delete batches"
        );
        let lists = hits
            .iter()
            .filter(|hit| hit.method == "GET" && !hit.path.contains("/s3wrk/"))
            .count();
        assert!(lists < 50, "list fan-out was {lists}, not a short probe");
    }

    #[tokio::test]
    async fn http_get_prepare_reads_and_deletes_only_keys_that_were_written() {
        let attempts = 1_000u64;
        let ok = [2u64, 50, 900];
        let mock = Arc::new(Mock::failing_puts(8, 8, &ok));
        let port = spawn(&mock).await;
        let code = timeout_in(
            Duration::from_secs(60),
            run_http(http_inv(&[port], Op::Get, 8, attempts, 8, true, false)),
        )
        .await;
        assert_eq!(code, 0);
        let hits = mock.hits();
        assert_no_nixl(&hits);
        assert_eq!(object_hits(&hits, "PUT").len(), attempts as usize);
        let mut got: Vec<u64> = object_hits(&hits, "GET")
            .iter()
            .filter_map(|hit| path_index(&hit.path))
            .collect();
        got.sort_unstable();
        assert_eq!(got, ok.to_vec());
        let mut want: Vec<_> = ok
            .iter()
            .map(|index| object_key("s3wrk", 8, None, *index))
            .collect();
        want.sort();
        assert_eq!(deleted_keys(&hits), want);
        assert!(hits.iter().filter(|hit| hit.method == "POST").count() <= 1);
    }

    #[tokio::test]
    async fn http_get_prepare_with_no_stored_keys_does_not_walk_the_missing_set() {
        let attempts = 1_000u64;
        let mock = Arc::new(Mock::failing_puts(8, 8, &[]));
        let port = spawn(&mock).await;
        let code = timeout_in(
            Duration::from_secs(60),
            run_http(http_inv(&[port], Op::Get, 8, attempts, 8, true, false)),
        )
        .await;
        assert_eq!(code, 2);
        let hits = mock.hits();
        assert_eq!(object_hits(&hits, "PUT").len(), attempts as usize);
        assert!(
            object_hits(&hits, "GET").is_empty(),
            "get targeted keys that were not written"
        );
        assert!(
            hits.iter().all(|hit| hit.method != "POST"),
            "cleanup deleted indices that were never created"
        );
    }

    #[tokio::test]
    async fn http_timed_put_with_warmup_succeeds_and_cleans_all_written_keys() {
        let mock = Arc::new(Mock::new(64, 64));
        let port = spawn(&mock).await;
        let mut inv = http_inv(&[port], Op::Put, 64, 1, 2, false, false);
        inv.objects = None;
        inv.warmup = Some(Duration::from_millis(50));
        inv.duration = Some(Duration::from_millis(120));
        let code = timeout(run_http(inv)).await;
        assert_eq!(code, 0);
        let hits = mock.hits();
        assert_no_nixl(&hits);
        let puts = object_hits(&hits, "PUT");
        assert!(!puts.is_empty(), "expected timed PUT requests");
        // Every PUT (including warmup writes) must be cleaned up afterwards.
        let mut put_keys: Vec<String> = puts
            .iter()
            .filter_map(|hit| hit.path.strip_prefix("/bench/").map(str::to_string))
            .collect();
        put_keys.sort();
        put_keys.dedup();
        assert_eq!(deleted_keys(&hits), put_keys);
    }

    #[tokio::test]
    async fn http_get_streams_large_body_without_truncation() {
        let size: usize = 256 * 1024; // 256 KiB spans multiple TCP/HTTP chunks
        let mock = Arc::new(Mock::new(size, size));
        let port = spawn(&mock).await;
        let code = timeout(run_http(http_inv(
            &[port],
            Op::Get,
            size as u64,
            4,
            2,
            false,
            true,
        )))
        .await;
        assert_eq!(code, 0);
        assert_eq!(object_hits(&mock.hits(), "GET").len(), 4);
    }

    #[tokio::test]
    async fn http_verify_accepts_echoed_bytes_and_rejects_the_shared_paint() {
        let mock = Arc::new(Mock::echoing(64));
        let port = spawn(&mock).await;
        let mut inv = http_inv(&[port], Op::Get, 64, 3, 2, true, true);
        inv.verify = true;
        let code = timeout(run_http(inv)).await;
        assert_eq!(code, 0);
        let hits = mock.hits();
        let puts = object_hits(&hits, "PUT");
        assert_eq!(puts.len(), 3);
        let mut bodies: Vec<_> = puts.iter().map(|hit| hit.body.clone()).collect();
        bodies.sort();
        bodies.dedup();
        assert_eq!(
            bodies.len(),
            3,
            "verify must stamp a different image per key"
        );

        let bad = Arc::new(Mock::new(64, 64));
        let port = spawn(&bad).await;
        let mut inv = http_inv(&[port], Op::Get, 64, 2, 1, true, true);
        inv.verify = true;
        assert_eq!(timeout(run_http(inv)).await, 2);
    }

    #[tokio::test]
    async fn http_dedup_stamp_and_compressibility_are_visible_on_the_wire() {
        let mock = Arc::new(Mock::new(64, 64));
        let port = spawn(&mock).await;
        let mut inv = http_inv(&[port], Op::Put, 64, 2, 1, false, true);
        inv.dedupable = false;
        assert_eq!(timeout(run_http(inv)).await, 0);
        let puts = object_hits(&mock.hits(), "PUT");
        assert_eq!(puts.len(), 2);
        let mut by_index: Vec<_> = puts
            .iter()
            .map(|hit| (path_index(&hit.path).unwrap(), hit.body.clone()))
            .collect();
        by_index.sort_by_key(|(index, _)| *index);
        assert_eq!(&by_index[0].1[..8], &0u64.to_le_bytes());
        assert_eq!(&by_index[1].1[..8], &1u64.to_le_bytes());
        assert_eq!(&by_index[0].1[8..16], &0u64.to_le_bytes());
        // Only the 16-byte header differs. The template tail is shared.
        assert_eq!(by_index[0].1[16..], by_index[1].1[16..]);
        assert_ne!(by_index[0].1, by_index[1].1);

        let mock = Arc::new(Mock::new(128, 128));
        let port = spawn(&mock).await;
        let mut inv = http_inv(&[port], Op::Put, 128, 2, 1, false, true);
        inv.compressibility = Some(100);
        assert_eq!(timeout(run_http(inv)).await, 0);
        for hit in object_hits(&mock.hits(), "PUT") {
            assert!(hit.body.iter().all(|byte| *byte == 0));
            assert_eq!(hit.body.len(), 128);
        }
    }

    #[tokio::test]
    async fn http_client_id_namespaces_keys_and_cleanup() {
        let mock = Arc::new(Mock::new(32, 32));
        let port = spawn(&mock).await;
        let mut inv = http_inv(&[port], Op::Put, 32, 2, 1, false, false);
        inv.client_id = crate::cli::ClientId::Explicit("node-a".into());
        assert_eq!(timeout(run_http(inv)).await, 0);
        let hits = mock.hits();
        let paths: Vec<_> = object_hits(&hits, "PUT")
            .into_iter()
            .map(|hit| hit.path)
            .collect();
        assert!(paths.iter().all(|path| path.contains("/s3wrk/32/node-a/")));
        let deleted = deleted_keys(&hits);
        assert_eq!(deleted.len(), 2);
        assert!(deleted
            .iter()
            .all(|key| key.starts_with("s3wrk/32/node-a/")));
        assert!(deleted.iter().all(|key| !key.starts_with("s3wrk/32/000")));
    }

    #[tokio::test]
    async fn http_interval_file_records_completed_ops() {
        let mock = Arc::new(Mock::new(16, 16));
        let port = spawn(&mock).await;
        let path = std::env::temp_dir().join(format!(
            "s3wrk-interval-{}-{}.csv",
            std::process::id(),
            port
        ));
        let mut inv = http_inv(&[port], Op::Put, 16, 1, 2, false, true);
        inv.objects = None;
        inv.duration = Some(Duration::from_millis(80));
        inv.interval = Some(Duration::from_millis(20));
        inv.interval_file = Some(path.display().to_string());
        assert_eq!(timeout(run_http(inv)).await, 0);
        let csv = std::fs::read_to_string(&path).unwrap_or_else(|err| panic!("{path:?}: {err}"));
        let _ = std::fs::remove_file(&path);
        let mut lines = csv.lines();
        assert_eq!(
            lines.next().unwrap(),
            "index,start_s,end_s,ops,errors,verify_failures,ops_per_s,mib_per_s,p50_ms,p99_ms"
        );
        let rows: Vec<_> = lines.filter(|line| !line.is_empty()).collect();
        assert!(!rows.is_empty(), "series was empty:\n{csv}");
        let ops: u64 = rows
            .iter()
            .map(|line| line.split(',').nth(3).unwrap().parse::<u64>().unwrap())
            .sum();
        assert!(ops > 0, "{csv}");
    }

    #[test]
    fn measurement_window_excludes_warmup_and_post_deadline() {
        let base = Instant::now();
        let measure_start = base + Duration::from_millis(100);
        let deadline = measure_start + Duration::from_millis(500);
        let client = reqwest::Client::new();
        let shared = Shared {
            endpoints: Vec::new(),
            access_key: String::new(),
            secret_key: String::new(),
            region: "us-east-1".into(),
            bucket: "bench".into(),
            key_prefix: "s3wrk/64/".into(),
            track_created: false,
            object_size: 64,
            object_len: 64,
            object_size_str: "64".into(),
            client,
            mode: Mode::Http {
                payload: Bytes::new(),
            },
            spec: PayloadSpec::default(),
            template: Bytes::new(),
            verify: false,
            put: false,
            limit: None,
            keys: ReadSet::Sequential,
            measure_start,
            deadline: Some(deadline),
            interval: None,
            record_ttfb: false,
            issued: AtomicU64::new(0),
            measured_issued: AtomicU64::new(0),
            spares: Mutex::new(Vec::new()),
            errors: Mutex::new(Vec::new()),
            intervals: Mutex::new(BTreeMap::new()),
        };
        assert!(!shared.in_measurement_window(base + Duration::from_millis(99)));
        assert!(shared.in_measurement_window(measure_start));
        assert!(shared.in_measurement_window(measure_start + Duration::from_millis(250)));
        assert!(shared.in_measurement_window(deadline));
        assert!(!shared.in_measurement_window(deadline + Duration::from_millis(1)));
    }

    fn rdma_inv(
        ports: &[u16],
        op: Op,
        size: u64,
        objects: u64,
        concurrent: usize,
        backend: RdmaBackend,
    ) -> Invocation {
        let mut inv = http_inv(ports, op, size, objects, concurrent, false, true);
        inv.transport = Transport::Rdma;
        inv.rdma_backend = backend;
        inv
    }

    async fn run_fake_cuobject(inv: Invocation) -> i32 {
        let mut engine =
            crate::engine::open_fake_cuobject(inv.concurrent + inv.cuobject_spares, inv.window)
                .expect("fake cuObject");
        let parts = engine.runtime();
        crate::bench::run(parts, inv).await
    }

    #[cfg(not(all(feature = "nixl", target_os = "linux")))]
    #[tokio::test]
    async fn nixl_503_retires_worker_before_the_next_request() {
        let mock = Arc::new(Mock::failing_puts(64, 0, &[1]));
        let port = spawn(&mock).await;
        let inv = rdma_inv(&[port], Op::Put, 64, 2, 1, RdmaBackend::Nixl);
        let mode = Mode::Rdma {
            agent_name: "test-agent".into(),
            metadata_b64: "dGVzdA==".into(),
        };
        let (code, returned, report, _) =
            test_put_phase(&inv, mode, vec![Window::fake_nixl(64)]).await;
        let puts = object_hits(&mock.hits(), "PUT");
        assert_eq!(puts.len(), 1);
        assert_eq!(path_index(&puts[0].path), Some(0));
        assert!(header(&puts[0], wire::NIXL_BUFFER_HEADER).is_some());
        assert_eq!(code, 2);
        assert!(returned.is_empty());
        assert_eq!((report.failed_ops, report.missing_reply), (1, 1));
        assert_eq!(report.quarantined_windows, 1);
        assert_eq!(report.replacement_windows, 0);
        assert_eq!(report.active_workers_end, 0);
        assert!(report.response_headers.is_none());
    }

    #[tokio::test]
    async fn spare_replaces_uncertain_window_without_retrying_failed_key() {
        let bad = Arc::new(Mock::failing_puts(64, 0, &[]));
        let good = Arc::new(Mock::rdma(64));
        let ports = [spawn(&bad).await, spawn(&good).await];
        let mut inv = rdma_inv(&ports, Op::Put, 64, 4, 1, RdmaBackend::Cuobject);
        inv.cuobject_spares = 1;
        let windows = engine::open_fake_cuobject(2, 64).unwrap().runtime().windows;
        let (_, returned, report, _) = test_put_phase(&inv, Mode::CuObject, windows).await;
        assert!(returned.is_empty());
        assert_eq!(report.quarantined_windows, 2);
        assert_eq!(report.replacement_windows, 1);
        assert_eq!(report.active_workers_end, 0);
        assert_eq!((report.successful_ops, report.failed_ops), (1, 2));
        assert_eq!(report.missing_reply, 2);
        assert_eq!(
            path_index(&object_hits(&good.hits(), "PUT")[0].path),
            Some(1)
        );
        let json = serde_json::to_value(&report).unwrap();
        assert!(json["token_acquire"]["mean_ms"].is_number());
        assert!(json["token_release"]["mean_ms"].is_number());
        assert!(stats::format_text(&report).contains("quarantined_windows: 2"));
        assert!(
            stats::format_text(&report).contains("stages: successful measured requests only (1)")
        );
    }

    #[tokio::test]
    async fn unused_spares_survive_phase_boundary_without_adding_workers() {
        let good = Arc::new(Mock::rdma(64));
        let bad = Arc::new(Mock::rdma_missing_receipt(64));
        let mut inv = rdma_inv(
            &[spawn(&good).await],
            Op::Put,
            64,
            2,
            1,
            RdmaBackend::Cuobject,
        );
        inv.cuobject_spares = 1;
        let windows = engine::open_fake_cuobject(2, 64).unwrap().runtime().windows;
        let (_, returned, report, _) = test_put_phase(&inv, Mode::CuObject, windows).await;
        assert_eq!(report.active_workers_end, 1);
        assert_eq!(returned.len(), 2);
        inv.endpoints.insert(
            0,
            Endpoint {
                scheme: Scheme::Http,
                host: "127.0.0.1".into(),
                port: spawn(&bad).await,
            },
        );
        let (code, returned, report, _) = test_put_phase(&inv, Mode::CuObject, returned).await;
        assert_eq!(code, 2);
        assert_eq!(report.missing_reply_2xx, 1);
        assert_eq!(report.successful_ops, 1);
        assert_eq!(report.replacement_windows, 1);
        assert_eq!(report.active_workers_end, 1);
        assert_eq!(returned.len(), 1);
        assert!(!returned[0].cuobject_has_token());
    }

    #[tokio::test]
    async fn contradictory_receipt_retires_window_but_unsent_error_does_not() {
        let mock = Arc::new(Mock::rdma(63));
        let port = spawn(&mock).await;
        let mut inv = rdma_inv(&[port], Op::Put, 64, 2, 1, RdmaBackend::Cuobject);
        let windows = engine::open_fake_cuobject(1, 64).unwrap().runtime().windows;
        inv.access_key.push('\n');
        let (_, returned, report, _) = test_put_phase(&inv, Mode::CuObject, windows).await;
        assert_eq!(report.failed_ops, 2);
        assert_eq!(report.quarantined_windows, 0);
        assert!(!returned[0].cuobject_has_token());
        assert!(mock.hits().is_empty());
        inv.access_key.pop();
        let (_, returned, report, _) = test_put_phase(&inv, Mode::CuObject, returned).await;
        assert!(returned.is_empty());
        assert_eq!(report.rdma_receipts, 1);
        assert_eq!(report.quarantined_windows, 1);
        assert!(report.response_headers.is_none());
    }

    #[tokio::test]
    async fn http_stages_cover_only_successful_transfers_without_token_samples() {
        let mock = Arc::new(Mock::failing_puts(64, 0, &[0, 2]));
        let port = spawn(&mock).await;
        let inv = http_inv(&[port], Op::Put, 64, 4, 2, false, true);
        let (_, _, report, _) = test_put_phase(
            &inv,
            Mode::Http {
                payload: http_payload(64),
            },
            vec![],
        )
        .await;
        assert_eq!((report.successful_ops, report.failed_ops), (2, 2));
        assert_eq!(report.active_workers_end, 2);
        let json = serde_json::to_value(&report).unwrap();
        assert!(json.get("token_acquire").is_none());
        assert!(json.get("token_release").is_none());
        let total =
            report.response_headers.unwrap().mean_ms + report.response_drain.unwrap().mean_ms;
        assert!((total - report.latency.mean_ms).abs() < report.latency.mean_ms * 0.02);
    }

    async fn test_put_phase(
        inv: &Invocation,
        mode: Mode,
        windows: Vec<Window>,
    ) -> (i32, Vec<Window>, stats::Report, Vec<u64>) {
        phase(
            inv,
            &http_client(inv).unwrap(),
            &mode,
            &PreparedPayload {
                spec: payload_spec(inv),
                template: Bytes::new(),
            },
            windows,
            Phase {
                name: "put",
                put: true,
                limit: inv.objects,
                duration: None,
                warmup: None,
                keys: ReadSet::Sequential,
            },
        )
        .await
    }

    #[tokio::test]
    async fn cuobject_put_sends_signed_token_without_nixl_headers() {
        let mock = Arc::new(Mock::rdma(64));
        let port = spawn(&mock).await;
        let code = timeout(run_fake_cuobject(rdma_inv(
            &[port],
            Op::Put,
            64,
            3,
            2,
            RdmaBackend::Cuobject,
        )))
        .await;
        assert_eq!(code, 0);
        let hits = mock.hits();
        let puts = object_hits(&hits, "PUT");
        assert_eq!(puts.len(), 3, "hits={hits:?}");
        for hit in &puts {
            let token = header(hit, wire::CUOBJECT_TOKEN_HEADER).expect("token");
            assert!(token.starts_with("s3wrk-fake:64:put:"), "{token}");
            assert_eq!(header(hit, "content-length"), Some("0"));
            assert!(hit.body.is_empty());
            assert_eq!(
                header(hit, "x-amz-content-sha256"),
                Some(wire::UNSIGNED_PAYLOAD)
            );
            let auth = header(hit, "authorization").expect("authorization");
            assert!(auth.contains("x-amz-rdma-token"), "{auth}");
            assert!(!auth.contains("x-rustfs-nixl"), "{auth}");
            assert!(hit
                .headers
                .iter()
                .all(|(name, _)| !name.starts_with("x-rustfs-nixl")));
        }
        assert_no_nixl(&hits);
    }

    #[tokio::test]
    async fn cuobject_get_sends_token_and_requires_receipt() {
        let mock = Arc::new(Mock::rdma(32));
        let port = spawn(&mock).await;
        let code = timeout(run_fake_cuobject(rdma_inv(
            &[port],
            Op::Get,
            32,
            2,
            1,
            RdmaBackend::Cuobject,
        )))
        .await;
        assert_eq!(code, 0);
        let gets = object_hits(&mock.hits(), "GET");
        assert_eq!(gets.len(), 2);
        for hit in &gets {
            let token = header(hit, wire::CUOBJECT_TOKEN_HEADER).expect("token");
            assert!(token.contains(":get:"), "{token}");
            assert!(hit.body.is_empty());
            assert!(header(hit, "authorization")
                .unwrap()
                .contains("x-amz-rdma-token"));
        }
    }

    #[tokio::test]
    async fn cuobject_missing_receipt_is_a_failed_operation() {
        let mock = Arc::new(Mock::rdma_missing_receipt(16));
        let port = spawn(&mock).await;
        let code = timeout(run_fake_cuobject(rdma_inv(
            &[port],
            Op::Put,
            16,
            2,
            1,
            RdmaBackend::Cuobject,
        )))
        .await;
        assert_eq!(code, 2);
        let puts = object_hits(&mock.hits(), "PUT");
        // The first missing receipt is uncertain, so that worker keeps the
        // token and does not reuse the window for the second object.
        assert_eq!(puts.len(), 1);
        for hit in &puts {
            assert!(header(hit, wire::CUOBJECT_TOKEN_HEADER).is_some());
        }
    }

    #[tokio::test]
    async fn cuobject_runner_refuses_http_transport() {
        let mut inv = rdma_inv(&[1], Op::Put, 32, 1, 1, RdmaBackend::Cuobject);
        inv.transport = Transport::Http;
        let mut engine = crate::engine::open_fake_cuobject(1, inv.window).unwrap();
        assert_eq!(crate::bench::run(engine.runtime(), inv).await, 1);
    }

    fn http_inv(
        ports: &[u16],
        op: Op,
        size: u64,
        objects: u64,
        concurrent: usize,
        prepare_first: bool,
        noclear: bool,
    ) -> Invocation {
        Invocation {
            op,
            endpoints: ports
                .iter()
                .copied()
                .map(|port| Endpoint {
                    scheme: Scheme::Http,
                    host: "127.0.0.1".into(),
                    port,
                })
                .collect(),
            access_key: "ak".into(),
            secret_key: "sk".into(),
            bucket: "bench".into(),
            object_size: size,
            window: crate::size::window_bytes(size),
            concurrent,
            cuobject_spares: 0,
            duration: None,
            warmup: None,
            objects: Some(objects),
            region: "us-east-1".into(),
            insecure: false,
            json: false,
            prefix: "s3wrk".into(),
            prepare_first,
            noclear,
            cleanup_concurrency: 4,
            transport: Transport::Http,
            rdma_backend: RdmaBackend::Nixl,
            nixl_workers: 1,
            pthr_delay_us: 0,
            verify: false,
            dedupable: true,
            compressibility: None,
            interval: None,
            interval_format: crate::cli::IntervalFormat::Csv,
            interval_file: None,
            interval_trim: 0,
            client_id: crate::cli::ClientId::Legacy,
        }
    }

    async fn timeout(run: impl std::future::Future<Output = i32>) -> i32 {
        timeout_in(Duration::from_secs(15), run).await
    }

    async fn timeout_in(limit: Duration, run: impl std::future::Future<Output = i32>) -> i32 {
        match tokio::time::timeout(limit, run).await {
            Ok(code) => code,
            Err(_) => panic!("HTTP transport test timed out"),
        }
    }

    fn assert_no_nixl(hits: &[Hit]) {
        for hit in hits {
            for (name, _) in &hit.headers {
                assert!(
                    !name.starts_with("x-rustfs-nixl"),
                    "{} {} sent {name}",
                    hit.method,
                    hit.path
                );
            }
        }
    }

    fn assert_control_plane_hashes_its_body(hits: &[Hit]) {
        let create = hits
            .iter()
            .find(|hit| hit.method == "PUT" && !hit.path.contains("/s3wrk/"))
            .expect("CreateBucket");
        let hash = header(create, "x-amz-content-sha256").unwrap();
        assert_ne!(hash, wire::UNSIGNED_PAYLOAD);
        assert_eq!(
            hash,
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        for hit in hits.iter().filter(|hit| hit.method == "POST") {
            let hash = header(hit, "x-amz-content-sha256").unwrap();
            assert_ne!(hash, wire::UNSIGNED_PAYLOAD);
        }
    }

    fn assert_deleted(hits: &[Hit], size: u64, objects: u64) {
        let deletes: Vec<_> = hits.iter().filter(|hit| hit.method == "POST").collect();
        assert!(!deletes.is_empty(), "cleanup did not POST DeleteObjects");
        let body = String::from_utf8_lossy(&deletes[0].body);
        for index in 0..objects {
            let key = object_key("s3wrk", size, None, index);
            assert!(body.contains(&key), "delete body missing {key}: {body}");
        }
    }

    fn object_hits(hits: &[Hit], method: &str) -> Vec<Hit> {
        hits.iter()
            .filter(|hit| hit.method == method && hit.path.contains("/s3wrk/"))
            .cloned()
            .collect()
    }

    fn header<'a>(hit: &'a Hit, name: &str) -> Option<&'a str> {
        let mut values = hit
            .headers
            .iter()
            .filter(|(header, _)| header == name)
            .map(|(_, value)| value.as_str());
        let first = values.next()?;
        assert!(values.next().is_none(), "duplicate {name} on {hit:?}");
        Some(first)
    }

    #[derive(Clone, Debug)]
    struct Hit {
        method: String,
        path: String,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    }

    struct Mock {
        hits: Mutex<Vec<Hit>>,
        get_body: Vec<u8>,
        /// When set, object PUTs whose index is absent return HTTP 503.
        /// `None` means every PUT succeeds.
        put_ok: Option<std::collections::HashSet<u64>>,
        /// GET of an object returns the body last PUT to that path.
        echo: bool,
        stored: Mutex<std::collections::HashMap<String, Vec<u8>>>,
        /// Serve object PUT/GET as RDMA receipts when the request carries a token.
        rdma: bool,
        /// Reply 200 without `x-amz-rdma-reply`, the silent HTTP fallback.
        omit_receipt: bool,
        object_size: u64,
    }

    impl Mock {
        fn new(object_size: usize, get_len: usize) -> Self {
            let mut painted = vec![0u8; object_size.max(get_len).max(1)];
            crate::engine::paint_payload(&mut painted);
            painted.truncate(get_len);
            Self {
                hits: Mutex::new(Vec::new()),
                get_body: painted,
                put_ok: None,
                echo: false,
                stored: Mutex::new(std::collections::HashMap::new()),
                rdma: false,
                omit_receipt: false,
                object_size: object_size as u64,
            }
        }

        fn rdma(object_size: usize) -> Self {
            let mut mock = Self::new(object_size, object_size);
            mock.rdma = true;
            mock
        }

        fn rdma_missing_receipt(object_size: usize) -> Self {
            let mut mock = Self::rdma(object_size);
            mock.omit_receipt = true;
            mock
        }

        fn echoing(object_size: usize) -> Self {
            let mut mock = Self::new(object_size, object_size);
            mock.echo = true;
            mock
        }

        fn failing_puts(object_size: usize, get_len: usize, ok: &[u64]) -> Self {
            let mut mock = Self::new(object_size, get_len);
            mock.put_ok = Some(ok.iter().copied().collect());
            mock
        }

        fn hits(&self) -> Vec<Hit> {
            self.hits.lock().unwrap().clone()
        }

        fn record(&self, hit: Hit) {
            self.hits.lock().unwrap().push(hit);
        }
    }

    async fn spawn(mock: &Arc<Mock>) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let mock = Arc::clone(mock);
        drop(tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    break;
                };
                let mock = Arc::clone(&mock);
                drop(tokio::spawn(async move {
                    if let Err(err) = serve_one(sock, &mock).await {
                        eprintln!("mock http: {err}");
                    }
                }));
            }
        }));
        port
    }

    async fn serve_one(mut sock: TcpStream, mock: &Mock) -> std::io::Result<()> {
        let hit = read_request(&mut sock).await?;
        let response = respond(mock, &hit);
        mock.record(hit);
        sock.write_all(&response).await?;
        Ok(())
    }

    fn respond(mock: &Mock, hit: &Hit) -> Vec<u8> {
        if hit.method == "PUT" && hit.path.contains("/s3wrk/") && mock.echo {
            let rejected = mock
                .put_ok
                .as_ref()
                .is_some_and(|ok| path_index(&hit.path).is_none_or(|index| !ok.contains(&index)));
            if !rejected {
                mock.stored
                    .lock()
                    .unwrap()
                    .insert(hit.path.clone(), hit.body.clone());
            }
        }
        if mock.rdma && hit.path.contains("/s3wrk/") && (hit.method == "PUT" || hit.method == "GET")
        {
            if mock.omit_receipt {
                return empty_ok();
            }
            return rdma_receipt(mock.object_size);
        }
        if hit.method == "GET" && hit.path.contains("/s3wrk/") {
            if mock.echo {
                let body = mock
                    .stored
                    .lock()
                    .unwrap()
                    .get(&hit.path)
                    .cloned()
                    .unwrap_or_default();
                return chunked(&body);
            }
            return chunked(&mock.get_body);
        }
        if hit.method == "GET" {
            return bytes_ok(
                br#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
<IsTruncated>false</IsTruncated>
<KeyCount>0</KeyCount>
</ListBucketResult>"#,
            );
        }
        if hit.method == "PUT"
            && hit.path.contains("/s3wrk/")
            && mock
                .put_ok
                .as_ref()
                .is_some_and(|ok| path_index(&hit.path).is_none_or(|index| !ok.contains(&index)))
        {
            return http_status(
                503,
                "Service Unavailable",
                br#"<Error><Code>ServiceUnavailable</Code><Message>slow down</Message></Error>"#,
            );
        }
        empty_ok()
    }

    fn path_index(path: &str) -> Option<u64> {
        path.rsplit('/').next()?.parse().ok()
    }

    fn deleted_keys(hits: &[Hit]) -> Vec<String> {
        let mut keys = Vec::new();
        for hit in hits.iter().filter(|hit| hit.method == "POST") {
            let body = String::from_utf8_lossy(&hit.body);
            for part in body.split("<Key>").skip(1) {
                if let Some(key) = part.split("</Key>").next() {
                    keys.push(key.to_string());
                }
            }
        }
        keys.sort();
        keys
    }

    fn empty_ok() -> Vec<u8> {
        http_status(200, "OK", b"")
    }

    fn rdma_receipt(bytes: u64) -> Vec<u8> {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nx-amz-rdma-reply: 200\r\nx-amz-rdma-bytes-transferred: {bytes}\r\nConnection: close\r\n\r\n"
        )
        .into_bytes()
    }

    fn http_status(status: u16, reason: &str, body: &[u8]) -> Vec<u8> {
        let mut out = format!(
            "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .into_bytes();
        out.extend_from_slice(body);
        out
    }

    fn bytes_ok(body: &[u8]) -> Vec<u8> {
        let mut out = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .into_bytes();
        out.extend_from_slice(body);
        out
    }

    fn chunked(body: &[u8]) -> Vec<u8> {
        let mut out =
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n".to_vec();
        out.extend_from_slice(format!("{:X}\r\n", body.len()).as_bytes());
        out.extend_from_slice(body);
        out.extend_from_slice(b"\r\n0\r\n\r\n");
        out
    }

    async fn read_request(sock: &mut TcpStream) -> std::io::Result<Hit> {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 8192];
        let header_end = loop {
            if let Some(pos) = buf.windows(4).position(|window| window == b"\r\n\r\n") {
                break pos;
            }
            let n = read_some(sock, &mut tmp).await?;
            if n == 0 {
                return Err(std::io::Error::other("client closed before headers"));
            }
            buf.extend_from_slice(&tmp[..n]);
            if buf.len() > 2 * 1024 * 1024 {
                return Err(std::io::Error::other("headers too large"));
            }
        };
        let head = std::str::from_utf8(&buf[..header_end])
            .map_err(|err| std::io::Error::other(err.to_string()))?;
        let mut lines = head.split("\r\n");
        let request_line = lines.next().unwrap_or("");
        let mut parts = request_line.split(' ');
        let method = parts.next().unwrap_or("").to_string();
        let target = parts.next().unwrap_or("").to_string();
        let path = target
            .split_once('?')
            .map(|(path, _)| path)
            .unwrap_or(&target);
        let mut headers = Vec::new();
        let mut content_length = 0usize;
        for line in lines {
            let Some((name, value)) = line.split_once(':') else {
                continue;
            };
            let name = name.trim().to_ascii_lowercase();
            let value = value.trim().to_string();
            if name == "content-length" {
                content_length = value.parse().unwrap_or(0);
            }
            headers.push((name, value));
        }
        let mut body = buf[header_end + 4..].to_vec();
        while body.len() < content_length {
            let n = read_some(sock, &mut tmp).await?;
            if n == 0 {
                break;
            }
            body.extend_from_slice(&tmp[..n]);
        }
        body.truncate(content_length);
        Ok(Hit {
            method,
            path: path.to_string(),
            headers,
            body,
        })
    }

    async fn read_some(sock: &mut TcpStream, tmp: &mut [u8]) -> std::io::Result<usize> {
        match tokio::time::timeout(Duration::from_secs(5), sock.read(tmp)).await {
            Ok(result) => result,
            Err(_) => Err(std::io::Error::other("read timed out")),
        }
    }
}
