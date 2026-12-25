//! Warp-like command line. Hosts are node data addresses, not a VIP.

use crate::size;
use clap::{Args, Parser, Subcommand};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scheme {
    Http,
    Https,
}

impl Scheme {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Https => "https",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoint {
    pub scheme: Scheme,
    pub host: String,
    pub port: u16,
}

impl Endpoint {
    /// Host header, including the port, which is what SigV4 signs.
    pub fn host_header(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }

    pub fn origin(&self) -> String {
        format!("{}://{}", self.scheme.as_str(), self.host_header())
    }
}

/// Data path. `rdma` never falls back to an HTTP body. `http` does not open NIXL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, clap::ValueEnum)]
pub enum Transport {
    #[default]
    Rdma,
    Http,
}

impl Transport {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Rdma => "rdma",
            Self::Http => "http",
        }
    }

    /// RDMA never falls back to an HTTP body. HTTP must not open NIXL or cuObject.
    pub fn uses_rdma(self) -> bool {
        matches!(self, Self::Rdma)
    }

    /// Default RDMA still initializes NIXL/UCX. HTTP must not.
    pub fn uses_nixl(self) -> bool {
        self.uses_rdma()
    }
}

/// RDMA backend. `nixl` is the default so existing `--transport rdma` commands
/// keep the NIXL/UCX path. `cuobject` uses NVIDIA cuObject host-memory tokens.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, clap::ValueEnum)]
pub enum RdmaBackend {
    #[default]
    Nixl,
    Cuobject,
}

impl RdmaBackend {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Nixl => "nixl",
            Self::Cuobject => "cuobject",
        }
    }
}

impl std::fmt::Display for RdmaBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::fmt::Display for Transport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// How `--interval` rows are written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, clap::ValueEnum)]
pub enum IntervalFormat {
    #[default]
    Csv,
    Jsonl,
}

impl IntervalFormat {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Csv => "csv",
            Self::Jsonl => "jsonl",
        }
    }
}

/// Namespace under `{prefix}/{size}/`.
///
/// A generated or explicit id keeps concurrent processes off each other's
/// keys. `Legacy` is the historical `{prefix}/{size}/{index}` layout and is
/// only safe for one s3wrk at a time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientId {
    Legacy,
    Explicit(String),
    Generated(String),
}

impl ClientId {
    /// Path segment inserted before the index, or `None` for the legacy layout.
    pub fn as_key_component(&self) -> Option<&str> {
        match self {
            Self::Legacy => None,
            Self::Explicit(id) | Self::Generated(id) => Some(id.as_str()),
        }
    }

    /// Value printed in the summary. `legacy` is the compatibility layout.
    pub fn label(&self) -> &str {
        match self {
            Self::Legacy => "legacy",
            Self::Explicit(id) | Self::Generated(id) => id.as_str(),
        }
    }

    pub fn is_generated(&self) -> bool {
        matches!(self, Self::Generated(_))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Put,
    Get,
    Prepare,
}

impl Op {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Put => "put",
            Self::Get => "get",
            Self::Prepare => "prepare",
        }
    }
}

#[derive(Debug, Clone)]
pub struct Invocation {
    pub op: Op,
    pub endpoints: Vec<Endpoint>,
    pub access_key: String,
    pub secret_key: String,
    pub bucket: String,
    pub object_size: u64,
    pub window: u64,
    pub concurrent: usize,
    pub cuobject_spares: usize,
    /// Wall-clock limit. Absent on get means stop after `objects` reads.
    /// A put with neither this nor an explicit `--objects` is one minute.
    pub duration: Option<Duration>,
    /// Unmeasured warmup period before the timed or counted benchmark begins.
    pub warmup: Option<Duration>,
    /// Working-set size for prepare and get. For put, the operation cap
    /// only when `--objects` was passed; absent means a timed put is not capped.
    pub objects: Option<u64>,
    pub region: String,
    pub insecure: bool,
    pub json: bool,
    pub prefix: String,
    /// `get --prepare`: write the working set, then time the reads.
    pub prepare_first: bool,
    /// Skip post-run deletion. `prepare` never deletes, even when this is false.
    pub noclear: bool,
    /// Parallel cleanup requests. Ignored when this run does not delete.
    pub cleanup_concurrency: usize,
    /// `rdma` (default) or `http`. RDMA never falls back to an HTTP body.
    pub transport: Transport,
    /// `nixl` (default) or `cuobject`. Ignored for `--transport http`.
    pub rdma_backend: RdmaBackend,
    /// Number of UCX workers for the NIXL agent (`--transport rdma`).
    pub nixl_workers: usize,
    /// NIXL progress thread poll delay in microseconds (`--transport rdma`).
    pub pthr_delay_us: u32,
    /// Compare GET bytes with the key-specific image written by PUT.
    pub verify: bool,
    /// When false, each 4 KiB block is stamped with the object index and offset.
    pub dedupable: bool,
    /// Percent of each 4 KiB block that is zeros. `None` is the historical paint.
    pub compressibility: Option<u8>,
    /// Emit a per-interval series when set.
    pub interval: Option<Duration>,
    pub interval_format: IntervalFormat,
    /// File for the series. `None` and `"-"` mean stdout (embedded when `--json`).
    pub interval_file: Option<String>,
    /// Drop this many intervals from each end of the steady-state summary.
    pub interval_trim: u32,
    /// Key namespace. Generated by default so two processes do not share a prefix.
    pub client_id: ClientId,
}

impl Invocation {
    /// `put` and `get` delete `{prefix}/{size}/` after the measured run.
    /// Standalone `prepare` leaves that set for a later `get`.
    pub fn clears_objects(&self) -> bool {
        !self.noclear && self.op != Op::Prepare
    }
}

pub fn from_env() -> Result<Invocation, String> {
    from_args(std::env::args_os())
}

pub fn from_args<I, T>(args: I) -> Result<Invocation, String>
where
    I: IntoIterator<Item = T>,
    T: Into<std::ffi::OsString> + Clone,
{
    match Cli::try_parse_from(args) {
        Ok(cli) => invocation(cli),
        Err(err) => {
            if err.use_stderr() {
                Err(err.to_string())
            } else {
                // Help and version. Print and leave the process with status 0
                // by using a sentinel the caller treats as success text.
                print!("{err}");
                std::process::exit(0);
            }
        }
    }
}

#[derive(Parser, Debug)]
#[command(
    name = "s3wrk",
    version,
    about = "Benchmark RustFS S3 over RDMA/NIXL, RDMA/cuObject, or plain HTTP",
    long_about = "Warp-style put and get against RustFS.\n\
--transport rdma (default) is S3-over-RDMA and never falls back to HTTP.\n\
--rdma-backend nixl (default) uses NIXL/UCX. --rdma-backend cuobject uses NVIDIA cuObject host memory.\n\
--transport http sends the object bytes in the body and does not initialize NIXL or cuObject.\n\
Path-style addressing. Pass node data IPs to --host, not a VIP.\n\
This is not MinIO warp --rdma."
)]
struct Cli {
    /// Data path. `rdma` (default) registers host memory and refuses an HTTP
    /// fallback. `http` sends the object in the request body and does not
    /// initialize NIXL or cuObject.
    #[arg(
        long,
        value_enum,
        value_name = "rdma|http",
        default_value_t = Transport::Rdma,
        global = true
    )]
    transport: Transport,
    /// RDMA backend. `nixl` (default) keeps the NIXL/UCX path. `cuobject`
    /// registers host memory with the NVIDIA cuObject client SDK.
    #[arg(
        long = "rdma-backend",
        value_enum,
        value_name = "nixl|cuobject",
        default_value_t = RdmaBackend::Nixl,
        global = true
    )]
    rdma_backend: RdmaBackend,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// PUT objects until --duration elapses. An explicit --objects caps the run.
    Put(Common),
    /// GET a working set of --objects keys (default 3000), written by prepare or get --prepare.
    Get(GetArgs),
    /// Write --objects keys (default 3000). Not timed. A later get reads them.
    Prepare(Common),
}

#[derive(Args, Debug)]
struct GetArgs {
    #[command(flatten)]
    common: Common,
    /// PUT the working set before the measured GET.
    #[arg(long)]
    prepare: bool,
}

#[derive(Args, Debug)]
struct Common {
    /// Node data address. Repeat the flag or separate addresses with commas.
    /// `host`, `host:port` (default port 9000), or an http(s) URL. Not a VIP.
    #[arg(long = "host", value_delimiter = ',', action = clap::ArgAction::Append)]
    host: Vec<String>,
    #[arg(long = "access-key")]
    access_key: Option<String>,
    #[arg(long = "secret-key")]
    secret_key: Option<String>,
    /// Bucket name. Defaults to `s3wrk-rustfs-bench`, or `S3WRK_BUCKET` when set.
    #[arg(long)]
    bucket: Option<String>,
    /// Object size: 1MiB, 4MiB, 64MiB, or a byte count. Maximum 64 MiB.
    #[arg(long = "obj.size", value_name = "SIZE")]
    obj_size: String,
    /// In-flight operations. RDMA also registers this many host windows.
    #[arg(long, default_value_t = 1)]
    concurrent: usize,
    /// Extra registered cuObject windows to replace quarantined windows.
    #[arg(long, default_value_t = 0)]
    cuobject_spares: usize,
    /// Measured run length, for example 60s, 5m, or 1h.
    #[arg(long)]
    duration: Option<String>,
    /// Unmeasured warmup duration before metrics are recorded (for example 5s).
    #[arg(long)]
    warmup: Option<String>,
    /// Object count. For prepare and get, the working set (default 3000).
    /// For put, an operation cap only when this flag is given. A timed put
    /// is not limited to 3000.
    #[arg(long)]
    objects: Option<u64>,
    #[arg(long, default_value = "us-east-1")]
    region: String,
    /// Use HTTPS for hosts that do not already name a scheme.
    #[arg(long)]
    tls: bool,
    /// Do not verify TLS certificates.
    #[arg(long)]
    insecure: bool,
    /// Print the summary as JSON.
    #[arg(long)]
    json: bool,
    /// Key prefix shared by prepare and get.
    #[arg(long, default_value = "s3wrk")]
    prefix: String,
    /// Leave objects in place after put or get. prepare never deletes its set.
    #[arg(long)]
    noclear: bool,
    /// Parallel ListObjects and DeleteObjects calls after put or get.
    /// The benchmark summary is printed before this work starts.
    #[arg(long, default_value_t = DEFAULT_CLEANUP_CONCURRENCY)]
    cleanup_concurrency: usize,
    /// Number of UCX workers for the NIXL agent (RDMA only).
    #[arg(long = "nixl-workers", default_value_t = 1)]
    nixl_workers: usize,
    /// NIXL progress thread poll delay in microseconds (RDMA only; 0 = lowest latency).
    #[arg(long = "pthr-delay-us", default_value_t = 0)]
    pthr_delay_us: u32,
    /// Stamp each object from its key on PUT, poison the GET buffer outside
    /// the timer, and compare the bytes afterward. Failures are counted
    /// separately and make the run exit 2.
    #[arg(long)]
    verify: bool,
    /// Identical objects share one payload (the default). `false` writes the
    /// object index and the 4 KiB block offset into each block so storage
    /// cannot deduplicate them. The stamp runs before the request timer.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    dedupable: bool,
    /// Percent of each 4 KiB block to fill with zeros (0-100), applied once
    /// when the payload is built. Omit to keep the historical incompressible
    /// bytes. 0 is that same fill.
    #[arg(long, value_name = "PERCENT")]
    compressibility: Option<u8>,
    /// Emit ops/s, MiB/s, p50, p99, and errors for each interval (for example 1s).
    #[arg(long, value_name = "DUR")]
    interval: Option<String>,
    /// Series layout. `csv` is the default. `jsonl` is one JSON object per line.
    #[arg(long = "interval-format", value_enum, default_value_t = IntervalFormat::Csv)]
    interval_format: IntervalFormat,
    /// Write the interval series here. `-` or omitting the flag uses stdout,
    /// except with `--json`, where the series is a field of the summary.
    #[arg(long = "interval-file", value_name = "PATH")]
    interval_file: Option<String>,
    /// Drop this many intervals from each end when computing the steady-state
    /// block of the JSON summary. Requires `--interval`.
    #[arg(long = "interval-trim", default_value_t = 0)]
    interval_trim: u32,
    /// Namespace object keys as `{prefix}/{size}/{id}/{index}`. Omit to
    /// generate a unique id. Pass the same id to `prepare` and a later `get`.
    /// `legacy` keeps `{prefix}/{size}/{index}` and is not safe for two
    /// concurrent s3wrk processes.
    #[arg(long = "client-id", value_name = "ID")]
    client_id: Option<String>,
}

fn invocation(cli: Cli) -> Result<Invocation, String> {
    let transport = cli.transport;
    let rdma_backend = cli.rdma_backend;
    let (op, common, prepare_first) = match cli.command {
        Command::Put(common) => (Op::Put, common, false),
        Command::Prepare(common) => (Op::Prepare, common, false),
        Command::Get(get) => (Op::Get, get.common, get.prepare),
    };
    let endpoints = endpoints_from(&common.host, common.tls)?;
    let access_key = required_secret(
        common.access_key,
        &["S3WRK_ACCESS_KEY", "AWS_ACCESS_KEY_ID"],
        "--access-key",
    )?;
    let secret_key = required_secret(
        common.secret_key,
        &["S3WRK_SECRET_KEY", "AWS_SECRET_ACCESS_KEY"],
        "--secret-key",
    )?;
    let object_size = size::parse_size(&common.obj_size)?;
    size::check_object_size(object_size)?;
    if common.concurrent == 0 {
        return Err("--concurrent must be at least 1".into());
    }
    if common.cuobject_spares > 0 {
        if transport != Transport::Rdma || rdma_backend != RdmaBackend::Cuobject {
            return Err(
                "--cuobject-spares requires --transport rdma --rdma-backend cuobject".into(),
            );
        }
        if common
            .concurrent
            .checked_add(common.cuobject_spares)
            .is_none()
        {
            return Err("cuObject window count overflow".into());
        }
    }
    let env_bucket = std::env::var("S3WRK_BUCKET").ok();
    let bucket = bucket_from(common.bucket.as_deref(), env_bucket.as_deref())?;
    if common.prefix.is_empty() {
        return Err("--prefix must not be empty".into());
    }
    let duration = match common.duration.as_deref() {
        Some(text) => {
            let parsed = size::parse_duration(text)?;
            if parsed.is_zero() {
                return Err("--duration must be positive".into());
            }
            Some(parsed)
        }
        None => None,
    };
    let warmup = match common.warmup.as_deref() {
        Some(text) => {
            let parsed = size::parse_duration(text)?;
            if parsed.is_zero() {
                None
            } else {
                Some(parsed)
            }
        }
        None => None,
    };
    if let Some(0) = common.objects {
        return Err("--objects must be at least 1".into());
    }
    if common.cleanup_concurrency == 0 || common.cleanup_concurrency > 512 {
        return Err("--cleanup-concurrency must be from 1 to 512".into());
    }
    if common.nixl_workers == 0 {
        return Err("--nixl-workers must be at least 1".into());
    }
    if let Some(percent) = common.compressibility {
        if percent > 100 {
            return Err("--compressibility must be from 0 to 100".into());
        }
    }
    let interval = match common.interval.as_deref() {
        Some(text) => {
            let parsed = size::parse_duration(text)?;
            if parsed.is_zero() {
                return Err("--interval must be positive".into());
            }
            Some(parsed)
        }
        None => None,
    };
    if interval.is_none() && common.interval_trim > 0 {
        return Err("--interval-trim requires --interval".into());
    }
    if interval.is_none() && common.interval_file.is_some() {
        return Err("--interval-file requires --interval".into());
    }
    let client_id = resolve_client_id(common.client_id)?;
    if op == Op::Prepare && duration.is_some() {
        return Err("prepare is not timed; omit --duration".into());
    }
    if op == Op::Prepare && warmup.is_some() {
        return Err("prepare is not timed; omit --warmup".into());
    }
    // A put with neither bound would run until killed. Default to one minute,
    // matching a short warp invocation. An explicit --objects run stays counted.
    // The 3000 default applies only to prepare and get, so it must not become
    // a put cap here.
    let duration = if op == Op::Put && duration.is_none() && common.objects.is_none() {
        Some(Duration::from_secs(60))
    } else {
        duration
    };
    let objects = objects_for(op, common.objects);

    Ok(Invocation {
        op,
        endpoints,
        access_key,
        secret_key,
        bucket,
        object_size,
        window: size::window_bytes(object_size),
        concurrent: common.concurrent,
        cuobject_spares: common.cuobject_spares,
        duration,
        warmup,
        objects,
        region: common.region,
        insecure: common.insecure,
        json: common.json,
        prefix: common.prefix,
        prepare_first,
        noclear: common.noclear,
        cleanup_concurrency: common.cleanup_concurrency,
        transport,
        rdma_backend,
        nixl_workers: common.nixl_workers,
        pthr_delay_us: common.pthr_delay_us,
        verify: common.verify,
        dedupable: common.dedupable,
        compressibility: common.compressibility,
        interval,
        interval_format: common.interval_format,
        interval_file: common.interval_file,
        interval_trim: common.interval_trim,
        client_id,
    })
}

fn resolve_client_id(raw: Option<String>) -> Result<ClientId, String> {
    match raw {
        None => Ok(ClientId::Generated(generate_client_id())),
        Some(id) if id.eq_ignore_ascii_case("legacy") => Ok(ClientId::Legacy),
        Some(id) => {
            validate_client_id(&id)?;
            Ok(ClientId::Explicit(id))
        }
    }
}

/// Printable path segment. A counter keeps two parses in the same nanosecond apart.
pub fn generate_client_id() -> String {
    let seq = CLIENT_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos() as u64)
        .unwrap_or(0);
    format!("r{:x}-{nanos:x}-{seq:x}", std::process::id())
}

static CLIENT_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

pub fn validate_client_id(id: &str) -> Result<(), String> {
    if id.is_empty() || id.len() > 128 {
        return Err("--client-id must be 1 to 128 characters".into());
    }
    if id == "." || id == ".." {
        return Err("--client-id must not be '.' or '..'".into());
    }
    if !id
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        return Err("--client-id may contain only ASCII letters, digits, '.', '_' and '-'".into());
    }
    Ok(())
}

fn endpoints_from(raw_hosts: &[String], tls: bool) -> Result<Vec<Endpoint>, String> {
    let mut raw = raw_hosts.to_vec();
    if raw.is_empty() {
        if let Ok(env) = std::env::var("S3WRK_HOST") {
            raw.extend(env.split(',').map(|part| part.to_string()));
        }
    }
    let mut endpoints = Vec::new();
    for item in raw {
        for piece in item.split(',') {
            let piece = piece.trim();
            if piece.is_empty() {
                continue;
            }
            endpoints.push(parse_host(piece, tls)?);
        }
    }
    if endpoints.is_empty() {
        return Err("--host is required (node data IP:port, repeatable or comma-separated)".into());
    }
    Ok(endpoints)
}

pub fn parse_host(raw: &str, tls_default: bool) -> Result<Endpoint, String> {
    let raw = raw.trim().trim_end_matches('/');
    if raw.is_empty() {
        return Err("empty --host".into());
    }
    if raw.contains('/') && !raw.starts_with("http://") && !raw.starts_with("https://") {
        return Err(format!(
            "host {raw:?} contains a path; pass the node address to --host and the bucket to --bucket"
        ));
    }
    let (scheme, authority) = if let Some(rest) = raw.strip_prefix("https://") {
        (Scheme::Https, rest)
    } else if let Some(rest) = raw.strip_prefix("http://") {
        (Scheme::Http, rest)
    } else if tls_default {
        (Scheme::Https, raw)
    } else {
        (Scheme::Http, raw)
    };
    let authority = authority.trim_end_matches('/');
    if authority.contains('/') {
        return Err(format!(
            "host {raw:?} contains a path; s3wrk always uses path-style /bucket/key"
        ));
    }
    if let Some(rest) = authority.strip_prefix('[') {
        if let Some((host, port)) = rest.split_once("]:") {
            let port = parse_port(port, raw)?;
            if host.is_empty() {
                return Err(format!("empty host in {raw:?}"));
            }
            return Ok(Endpoint {
                scheme,
                host: host.to_string(),
                port,
            });
        }
        if let Some(host) = rest.strip_suffix(']') {
            if host.is_empty() {
                return Err(format!("empty host in {raw:?}"));
            }
            return Ok(Endpoint {
                scheme,
                host: host.to_string(),
                port: 9000,
            });
        }
        return Err(format!("invalid IPv6 host {raw:?}"));
    }
    if let Some((host, port)) = authority.rsplit_once(':') {
        if !host.is_empty() && !host.contains(':') && port.chars().all(|c| c.is_ascii_digit()) {
            return Ok(Endpoint {
                scheme,
                host: host.to_string(),
                port: parse_port(port, raw)?,
            });
        }
    }
    Ok(Endpoint {
        scheme,
        host: authority.to_string(),
        port: 9000,
    })
}

fn parse_port(port: &str, raw: &str) -> Result<u16, String> {
    port.parse::<u16>()
        .map_err(|_| format!("invalid port in {raw:?}"))
}

fn required_secret(flag: Option<String>, env_vars: &[&str], name: &str) -> Result<String, String> {
    if let Some(value) = flag.filter(|value| !value.is_empty()) {
        return Ok(value);
    }
    for var in env_vars {
        if let Ok(value) = std::env::var(var) {
            if !value.is_empty() {
                return Ok(value);
            }
        }
    }
    Err(format!("{name} is required"))
}

/// Default bucket when `--bucket` and `S3WRK_BUCKET` are both absent.
pub const DEFAULT_BUCKET: &str = "s3wrk-rustfs-bench";

/// In-flight ListObjects and DeleteObjects requests after a measured run.
pub const DEFAULT_CLEANUP_CONCURRENCY: usize = 32;

/// Working-set size for `prepare` and `get` when `--objects` is omitted.
/// `put` does not use this unless the flag is passed.
pub const DEFAULT_OBJECTS: u64 = 3000;

/// `prepare` and `get` use [`DEFAULT_OBJECTS`] when the flag is omitted.
/// `put` keeps `None`, so a timed put is not capped at that pool size.
pub fn objects_for(op: Op, explicit: Option<u64>) -> Option<u64> {
    match op {
        Op::Put => explicit,
        Op::Get | Op::Prepare => Some(explicit.unwrap_or(DEFAULT_OBJECTS)),
    }
}

/// Directory of every key this run creates or reads.
///
/// `client_id` of `None` is the legacy `{prefix}/{size}/` layout. An id
/// inserts one path segment so cleanup of this process cannot see another
/// process's keys.
pub fn object_prefix(prefix: &str, size: u64, client_id: Option<&str>) -> String {
    match client_id {
        Some(id) => format!("{prefix}/{size}/{id}/"),
        None => format!("{prefix}/{size}/"),
    }
}

/// Object key shared by prepare, put, and get.
pub fn object_key(prefix: &str, size: u64, client_id: Option<&str>, index: u64) -> String {
    format!("{}{index:016}", object_prefix(prefix, size, client_id))
}

/// `--bucket` wins, then `S3WRK_BUCKET`, then [`DEFAULT_BUCKET`].
pub fn bucket_from(flag: Option<&str>, env: Option<&str>) -> Result<String, String> {
    let raw = if let Some(flag) = flag {
        flag.to_string()
    } else if let Some(env) = env.filter(|value| !value.is_empty()) {
        env.to_string()
    } else {
        DEFAULT_BUCKET.to_string()
    };
    if raw.is_empty() || raw.contains('/') {
        return Err("--bucket must be a single path segment".into());
    }
    Ok(raw)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Invocation {
        from_args(args).unwrap_or_else(|err| panic!("parse failed: {err}"))
    }

    #[test]
    fn put_accepts_repeated_and_comma_separated_hosts() {
        let inv = parse(&[
            "s3wrk",
            "put",
            "--host",
            "10.0.0.1,10.0.0.2:9001",
            "--host",
            "https://10.0.0.3:9443",
            "--access-key",
            "ak",
            "--secret-key",
            "sk",
            "--bucket",
            "bench",
            "--obj.size",
            "4MiB",
            "--concurrent",
            "64",
            "--duration",
            "30s",
            "--region",
            "us-east-1",
            "--json",
        ]);
        assert_eq!(inv.op, Op::Put);
        assert_eq!(inv.endpoints.len(), 3);
        assert_eq!(inv.endpoints[0].host, "10.0.0.1");
        assert_eq!(inv.endpoints[0].port, 9000);
        assert_eq!(inv.endpoints[0].scheme, Scheme::Http);
        assert_eq!(inv.endpoints[1].port, 9001);
        assert_eq!(inv.endpoints[2].scheme, Scheme::Https);
        assert_eq!(inv.endpoints[2].port, 9443);
        assert_eq!(inv.endpoints[2].host_header(), "10.0.0.3:9443");
        assert_eq!(inv.object_size, 4 * 1024 * 1024);
        assert_eq!(inv.window, 4 * 1024 * 1024);
        assert_eq!(inv.concurrent, 64);
        assert_eq!(inv.duration, Some(Duration::from_secs(30)));
        assert!(inv.objects.is_none());
        assert!(inv.json);
        assert!(!inv.prepare_first);
        assert_eq!(inv.transport, Transport::Rdma);
        assert_eq!(inv.rdma_backend, RdmaBackend::Nixl);
        assert!(inv.transport.uses_nixl());
    }

    #[test]
    fn tls_flag_and_fixed_count_get_with_prepare() {
        let inv = parse(&[
            "s3wrk",
            "get",
            "--prepare",
            "--host",
            "10.0.0.8",
            "--tls",
            "--insecure",
            "--access-key",
            "ak",
            "--secret-key",
            "sk",
            "--bucket",
            "bench",
            "--obj.size",
            "1MiB",
            "--objects",
            "128",
            "--concurrent",
            "8",
        ]);
        assert_eq!(inv.op, Op::Get);
        assert!(inv.prepare_first);
        assert!(inv.insecure);
        assert_eq!(inv.endpoints[0].scheme, Scheme::Https);
        assert_eq!(inv.endpoints[0].port, 9000);
        assert_eq!(inv.objects, Some(128));
        assert!(inv.duration.is_none());
        assert_eq!(inv.object_size, 1024 * 1024);
    }

    #[test]
    fn prepare_rejects_duration_and_oversized_objects() {
        let err = from_args([
            "s3wrk",
            "prepare",
            "--host",
            "10.0.0.1",
            "--access-key",
            "ak",
            "--secret-key",
            "sk",
            "--bucket",
            "bench",
            "--obj.size",
            "1MiB",
            "--duration",
            "30s",
        ])
        .unwrap_err();
        assert!(err.contains("--duration"), "{err}");

        let err = from_args([
            "s3wrk",
            "put",
            "--host",
            "10.0.0.1",
            "--access-key",
            "ak",
            "--secret-key",
            "sk",
            "--bucket",
            "bench",
            "--obj.size",
            "65MiB",
            "--objects",
            "1",
        ])
        .unwrap_err();
        assert!(err.contains("64 MiB"), "{err}");

        let err = from_args([
            "s3wrk",
            "get",
            "--host",
            "10.0.0.1",
            "--access-key",
            "ak",
            "--secret-key",
            "sk",
            "--bucket",
            "bench",
            "--obj.size",
            "1MiB",
            "--objects",
            "0",
        ])
        .unwrap_err();
        assert!(err.contains("--objects"), "{err}");
    }

    #[test]
    fn ipv6_host_and_object_key_are_stable() {
        let endpoint = parse_host("[2001:db8::1]:9000", false).unwrap();
        assert_eq!(endpoint.host, "2001:db8::1");
        assert_eq!(endpoint.port, 9000);
        assert_eq!(endpoint.host_header(), "[2001:db8::1]:9000");
        assert_eq!(
            object_key("s3wrk", 4_194_304, None, 7),
            "s3wrk/4194304/0000000000000007"
        );
        assert_eq!(
            object_key("s3wrk", 4_194_304, Some("node-a"), 7),
            "s3wrk/4194304/node-a/0000000000000007"
        );
    }

    #[test]
    fn put_without_a_bound_defaults_to_one_minute() {
        let inv = parse(&[
            "s3wrk",
            "put",
            "--host",
            "10.0.0.1:9000",
            "--access-key",
            "ak",
            "--secret-key",
            "sk",
            "--bucket",
            "bench",
            "--obj.size",
            "64MiB",
        ]);
        assert_eq!(inv.duration, Some(Duration::from_secs(60)));
        assert!(inv.objects.is_none());
        assert_eq!(inv.window, 64 * 1024 * 1024);
        assert_eq!(inv.concurrent, 1);
        assert!(!inv.noclear);
        assert!(inv.clears_objects());
        assert_eq!(inv.cleanup_concurrency, DEFAULT_CLEANUP_CONCURRENCY);
        assert_eq!(DEFAULT_CLEANUP_CONCURRENCY, 32);
    }

    #[test]
    fn objects_default_to_3000_for_prepare_and_get_only() {
        assert_eq!(DEFAULT_OBJECTS, 3000);
        assert_eq!(objects_for(Op::Prepare, None), Some(3000));
        assert_eq!(objects_for(Op::Get, None), Some(3000));
        assert_eq!(objects_for(Op::Get, Some(10)), Some(10));
        assert_eq!(objects_for(Op::Put, None), None);
        assert_eq!(objects_for(Op::Put, Some(10)), Some(10));

        let prepare = parse(&[
            "s3wrk",
            "prepare",
            "--host",
            "10.0.0.1",
            "--access-key",
            "ak",
            "--secret-key",
            "sk",
            "--obj.size",
            "1MiB",
        ]);
        assert_eq!(prepare.op, Op::Prepare);
        assert_eq!(prepare.objects, Some(3000));
        assert!(prepare.duration.is_none());

        let get = parse(&[
            "s3wrk",
            "get",
            "--host",
            "10.0.0.1",
            "--access-key",
            "ak",
            "--secret-key",
            "sk",
            "--obj.size",
            "4MiB",
            "--duration",
            "30s",
        ]);
        assert_eq!(get.objects, Some(3000));
        assert_eq!(get.duration, Some(Duration::from_secs(30)));
        assert!(!get.prepare_first);

        let prepared_get = parse(&[
            "s3wrk",
            "get",
            "--prepare",
            "--host",
            "10.0.0.1",
            "--access-key",
            "ak",
            "--secret-key",
            "sk",
            "--obj.size",
            "1MiB",
        ]);
        assert!(prepared_get.prepare_first);
        assert_eq!(prepared_get.objects, Some(3000));
        assert!(prepared_get.duration.is_none());

        let timed_put = parse(&[
            "s3wrk",
            "put",
            "--host",
            "10.0.0.1",
            "--access-key",
            "ak",
            "--secret-key",
            "sk",
            "--obj.size",
            "1MiB",
            "--duration",
            "5m",
        ]);
        assert!(timed_put.objects.is_none());
        assert_eq!(timed_put.duration, Some(Duration::from_secs(300)));

        let capped_put = parse(&[
            "s3wrk",
            "put",
            "--host",
            "10.0.0.1",
            "--access-key",
            "ak",
            "--secret-key",
            "sk",
            "--obj.size",
            "1MiB",
            "--duration",
            "5m",
            "--objects",
            "10",
        ]);
        assert_eq!(capped_put.objects, Some(10));
        assert_eq!(capped_put.duration, Some(Duration::from_secs(300)));

        let counted_put = parse(&[
            "s3wrk",
            "put",
            "--host",
            "10.0.0.1",
            "--access-key",
            "ak",
            "--secret-key",
            "sk",
            "--obj.size",
            "1MiB",
            "--objects",
            "10",
        ]);
        assert_eq!(counted_put.objects, Some(10));
        assert!(counted_put.duration.is_none());
    }

    #[test]
    fn bucket_defaults_to_s3wrk_rustfs_bench() {
        assert_eq!(bucket_from(None, None).unwrap(), "s3wrk-rustfs-bench");
        assert_eq!(DEFAULT_BUCKET, "s3wrk-rustfs-bench");
        assert_eq!(bucket_from(None, Some("from-env")).unwrap(), "from-env");
        assert_eq!(
            bucket_from(Some("from-flag"), Some("from-env")).unwrap(),
            "from-flag"
        );
        // An empty env value is unset, not a bucket name.
        assert_eq!(bucket_from(None, Some("")).unwrap(), DEFAULT_BUCKET);
        assert!(bucket_from(Some(""), None).is_err());
        assert!(bucket_from(Some("a/b"), None).is_err());

        let inv = parse(&[
            "s3wrk",
            "put",
            "--host",
            "10.0.0.1",
            "--access-key",
            "ak",
            "--secret-key",
            "sk",
            "--obj.size",
            "1MiB",
            "--objects",
            "1",
        ]);
        let expected = std::env::var("S3WRK_BUCKET")
            .ok()
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| DEFAULT_BUCKET.to_string());
        assert_eq!(inv.bucket, expected);
        assert_eq!(object_prefix("s3wrk", 1_048_576, None), "s3wrk/1048576/");
        assert!(object_key("s3wrk", 1_048_576, None, 2).starts_with("s3wrk/1048576/"));
    }

    #[test]
    fn noclear_parsing_and_who_deletes() {
        let put = parse(&[
            "s3wrk",
            "put",
            "--host",
            "10.0.0.1",
            "--access-key",
            "ak",
            "--secret-key",
            "sk",
            "--bucket",
            "bench",
            "--obj.size",
            "1MiB",
            "--objects",
            "1",
            "--noclear",
        ]);
        assert!(put.noclear);
        assert!(!put.clears_objects());
        assert_eq!(put.cleanup_concurrency, 32);

        let get = parse(&[
            "s3wrk",
            "get",
            "--prepare",
            "--host",
            "10.0.0.1",
            "--access-key",
            "ak",
            "--secret-key",
            "sk",
            "--bucket",
            "bench",
            "--obj.size",
            "1MiB",
            "--objects",
            "4",
        ]);
        assert!(!get.noclear);
        assert!(get.prepare_first);
        assert!(get.clears_objects());

        let prepare = parse(&[
            "s3wrk",
            "prepare",
            "--host",
            "10.0.0.1",
            "--access-key",
            "ak",
            "--secret-key",
            "sk",
            "--bucket",
            "bench",
            "--obj.size",
            "1MiB",
            "--objects",
            "4",
        ]);
        assert_eq!(prepare.op, Op::Prepare);
        assert!(!prepare.noclear);
        assert!(!prepare.clears_objects());

        let tuned = parse(&[
            "s3wrk",
            "put",
            "--host",
            "10.0.0.1",
            "--access-key",
            "ak",
            "--secret-key",
            "sk",
            "--bucket",
            "bench",
            "--obj.size",
            "1MiB",
            "--objects",
            "1",
            "--cleanup-concurrency",
            "8",
            "--noclear",
        ]);
        assert_eq!(tuned.cleanup_concurrency, 8);
        assert!(!tuned.clears_objects());

        let err = from_args([
            "s3wrk",
            "put",
            "--host",
            "10.0.0.1",
            "--access-key",
            "ak",
            "--secret-key",
            "sk",
            "--bucket",
            "bench",
            "--obj.size",
            "1MiB",
            "--cleanup-concurrency",
            "0",
        ])
        .unwrap_err();
        assert!(err.contains("--cleanup-concurrency"), "{err}");
    }

    fn host_args() -> Vec<&'static str> {
        vec![
            "--host",
            "10.0.0.1",
            "--access-key",
            "ak",
            "--secret-key",
            "sk",
            "--bucket",
            "bench",
            "--obj.size",
            "1MiB",
        ]
    }

    #[test]
    fn transport_defaults_to_rdma_and_is_available_on_every_command() {
        let mut args = vec!["s3wrk", "put"];
        args.extend(host_args());
        args.extend(["--objects", "1"]);
        let inv = parse(&args);
        assert_eq!(inv.transport, Transport::Rdma);
        assert_eq!(inv.rdma_backend, RdmaBackend::Nixl);
        assert_eq!(RdmaBackend::default(), RdmaBackend::Nixl);
        assert!(Transport::Rdma.uses_nixl());
        assert!(Transport::Rdma.uses_rdma());
        assert!(!Transport::Http.uses_nixl());
        assert!(!Transport::Http.uses_rdma());
        assert_eq!(Transport::default(), Transport::Rdma);

        let mut before = vec!["s3wrk", "--transport", "http", "put"];
        before.extend(host_args());
        before.extend(["--objects", "1"]);
        assert_eq!(parse(&before).transport, Transport::Http);

        let mut after = vec!["s3wrk", "get", "--prepare", "--transport", "http"];
        after.extend(host_args());
        after.extend(["--objects", "4"]);
        let get = parse(&after);
        assert_eq!(get.op, Op::Get);
        assert!(get.prepare_first);
        assert_eq!(get.transport, Transport::Http);
        assert!(!get.transport.uses_nixl());

        let mut prepare = vec!["s3wrk", "prepare", "--transport", "rdma"];
        prepare.extend(host_args());
        prepare.extend(["--objects", "4"]);
        let prepared = parse(&prepare);
        assert_eq!(prepared.op, Op::Prepare);
        assert_eq!(prepared.transport, Transport::Rdma);

        let mut big = vec!["s3wrk", "put", "--transport", "http"];
        big.extend([
            "--host",
            "10.0.0.1",
            "--access-key",
            "ak",
            "--secret-key",
            "sk",
            "--bucket",
            "bench",
            "--obj.size",
            "64MiB",
            "--objects",
            "1",
        ]);
        assert_eq!(parse(&big).object_size, 64 * 1024 * 1024);

        let mut bad = vec!["s3wrk", "put", "--transport", "grpc"];
        bad.extend(host_args());
        let err = from_args(bad).unwrap_err();
        assert!(err.contains("rdma") && err.contains("http"), "{err}");
    }

    #[test]
    fn rdma_backend_defaults_to_nixl_and_selects_cuobject() {
        let mut args = vec!["s3wrk", "put"];
        args.extend(host_args());
        args.extend(["--objects", "1"]);
        let inv = parse(&args);
        assert_eq!(inv.rdma_backend, RdmaBackend::Nixl);
        assert_eq!(inv.transport, Transport::Rdma);

        let mut cuobject = vec!["s3wrk", "--rdma-backend", "cuobject", "put"];
        cuobject.extend(host_args());
        cuobject.extend(["--objects", "1"]);
        let selected = parse(&cuobject);
        assert_eq!(selected.rdma_backend, RdmaBackend::Cuobject);
        assert_eq!(selected.transport, Transport::Rdma);
        cuobject.extend(["--cuobject-spares", "2"]);
        assert_eq!(parse(&cuobject).cuobject_spares, 2);
        args.extend(["--cuobject-spares", "1"]);
        assert!(from_args(&args).unwrap_err().contains("--cuobject-spares"));

        let mut after = vec!["s3wrk", "get", "--rdma-backend", "nixl"];
        after.extend(host_args());
        assert_eq!(parse(&after).rdma_backend, RdmaBackend::Nixl);

        let mut http = vec![
            "s3wrk",
            "--transport",
            "http",
            "--rdma-backend",
            "cuobject",
            "put",
        ];
        http.extend(host_args());
        http.extend(["--objects", "1"]);
        let http_inv = parse(&http);
        assert_eq!(http_inv.transport, Transport::Http);
        assert_eq!(http_inv.rdma_backend, RdmaBackend::Cuobject);
        http.extend(["--cuobject-spares", "1"]);
        assert!(from_args(&http).unwrap_err().contains("--cuobject-spares"));

        let mut bad = vec!["s3wrk", "put", "--rdma-backend", "ucx"];
        bad.extend(host_args());
        let err = from_args(bad).unwrap_err();
        assert!(err.contains("nixl") && err.contains("cuobject"), "{err}");
    }

    #[test]
    fn warmup_nixl_tuning_and_zero_duration_validation() {
        let mut defaults = vec!["s3wrk", "put"];
        defaults.extend(host_args());
        defaults.extend(["--objects", "1"]);
        let inv = parse(&defaults);
        assert_eq!(inv.warmup, None);
        assert_eq!(inv.nixl_workers, 1);
        assert_eq!(inv.pthr_delay_us, 0);

        let mut custom = vec!["s3wrk", "put"];
        custom.extend(host_args());
        custom.extend([
            "--duration",
            "30s",
            "--warmup",
            "5s",
            "--nixl-workers",
            "4",
            "--pthr-delay-us",
            "50",
        ]);
        let inv = parse(&custom);
        assert_eq!(inv.duration, Some(Duration::from_secs(30)));
        assert_eq!(inv.warmup, Some(Duration::from_secs(5)));
        assert_eq!(inv.nixl_workers, 4);
        assert_eq!(inv.pthr_delay_us, 50);

        // --warmup 0s is accepted as a no-op (None).
        let mut zero_warmup = vec!["s3wrk", "put"];
        zero_warmup.extend(host_args());
        zero_warmup.extend(["--objects", "1", "--warmup", "0s"]);
        assert_eq!(parse(&zero_warmup).warmup, None);

        // --duration 0s must be rejected.
        let mut zero_duration = vec!["s3wrk", "put"];
        zero_duration.extend(host_args());
        zero_duration.extend(["--duration", "0s"]);
        let err = from_args(zero_duration).unwrap_err();
        assert!(err.contains("--duration"), "{err}");

        // --nixl-workers 0 must be rejected.
        let mut zero_workers = vec!["s3wrk", "put"];
        zero_workers.extend(host_args());
        zero_workers.extend(["--objects", "1", "--nixl-workers", "0"]);
        let err = from_args(zero_workers).unwrap_err();
        assert!(err.contains("--nixl-workers"), "{err}");

        // prepare rejects --warmup.
        let mut prep_warmup = vec!["s3wrk", "prepare"];
        prep_warmup.extend(host_args());
        prep_warmup.extend(["--warmup", "5s"]);
        let err = from_args(prep_warmup).unwrap_err();
        assert!(err.contains("--warmup"), "{err}");
    }

    #[test]
    fn new_flags_default_to_the_historical_payload_and_a_unique_client() {
        let mut args = vec!["s3wrk", "put"];
        args.extend(host_args());
        args.extend(["--objects", "1"]);
        let inv = parse(&args);
        assert!(!inv.verify);
        assert!(inv.dedupable);
        assert_eq!(inv.compressibility, None);
        assert_eq!(inv.interval, None);
        assert_eq!(inv.interval_format, IntervalFormat::Csv);
        assert_eq!(inv.interval_file, None);
        assert_eq!(inv.interval_trim, 0);
        assert!(inv.client_id.is_generated(), "{:?}", inv.client_id);
        let again = parse(&args);
        assert_ne!(inv.client_id, again.client_id);
        validate_client_id(inv.client_id.label()).unwrap();
    }

    #[test]
    fn client_id_legacy_and_explicit_namespaces() {
        let mut legacy = vec!["s3wrk", "get", "--prepare", "--client-id", "legacy"];
        legacy.extend(host_args());
        legacy.extend(["--objects", "4"]);
        let inv = parse(&legacy);
        assert_eq!(inv.client_id, ClientId::Legacy);
        assert_eq!(inv.client_id.as_key_component(), None);
        assert_eq!(
            object_key("s3wrk", 1_048_576, inv.client_id.as_key_component(), 3),
            "s3wrk/1048576/0000000000000003"
        );

        let mut named = vec!["s3wrk", "prepare", "--client-id", "node-a"];
        named.extend(host_args());
        let inv = parse(&named);
        assert_eq!(inv.client_id.label(), "node-a");
        assert_eq!(
            object_prefix("s3wrk", 1_048_576, inv.client_id.as_key_component()),
            "s3wrk/1048576/node-a/"
        );
        // A later get with the same id sees the working set prepare wrote.
        let mut get = vec!["s3wrk", "get", "--client-id", "node-a"];
        get.extend(host_args());
        assert_eq!(parse(&get).client_id, inv.client_id);

        let mut bad = vec!["s3wrk", "put", "--client-id", "a/b"];
        bad.extend(host_args());
        bad.extend(["--objects", "1"]);
        let err = from_args(bad).unwrap_err();
        assert!(err.contains("--client-id"), "{err}");
    }

    #[test]
    fn verify_interval_and_payload_flags_parse() {
        let mut args = vec!["s3wrk", "put", "--verify", "--dedupable=false"];
        args.extend(host_args());
        args.extend([
            "--duration",
            "30s",
            "--compressibility",
            "50",
            "--interval",
            "1s",
            "--interval-format",
            "jsonl",
            "--interval-file",
            "series.jsonl",
            "--interval-trim",
            "1",
        ]);
        let inv = parse(&args);
        assert!(inv.verify);
        assert!(!inv.dedupable);
        assert_eq!(inv.compressibility, Some(50));
        assert_eq!(inv.interval, Some(Duration::from_secs(1)));
        assert_eq!(inv.interval_format, IntervalFormat::Jsonl);
        assert_eq!(inv.interval_file.as_deref(), Some("series.jsonl"));
        assert_eq!(inv.interval_trim, 1);

        let mut zero = vec!["s3wrk", "put"];
        zero.extend(host_args());
        zero.extend(["--interval", "0s"]);
        let err = from_args(zero).unwrap_err();
        assert!(err.contains("--interval"), "{err}");

        let mut trim = vec!["s3wrk", "put"];
        trim.extend(host_args());
        trim.extend(["--objects", "1", "--interval-trim", "1"]);
        let err = from_args(trim).unwrap_err();
        assert!(err.contains("--interval-trim"), "{err}");

        let mut file = vec!["s3wrk", "get"];
        file.extend(host_args());
        file.extend(["--interval-file", "out.csv"]);
        let err = from_args(file).unwrap_err();
        assert!(err.contains("--interval-file"), "{err}");

        let mut percent = vec!["s3wrk", "put"];
        percent.extend(host_args());
        percent.extend(["--objects", "1", "--compressibility", "101"]);
        let err = from_args(percent).unwrap_err();
        assert!(err.contains("--compressibility"), "{err}");
    }
}
