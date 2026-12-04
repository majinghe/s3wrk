//! S3 control plane: CreateBucket, ListObjectsV2, and DeleteObjects.
//!
//! These are ordinary signed HTTP calls. They do not carry NIXL headers, and
//! they run outside the measured RDMA interval.

use crate::cli::{object_key, object_prefix, Endpoint, Invocation};
use crate::sigv4::{self, SignInput};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use md5::{Digest, Md5};
use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex as AsyncMutex, Semaphore};

/// S3 DeleteObjects accepts at most 1000 keys per request. List pages use the
/// same cap so one page is one batch.
pub const DELETE_BATCH_MAX: usize = 1000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BucketEnsure {
    Created,
    AlreadyExists,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListPage {
    pub keys: Vec<String>,
    pub truncated: bool,
    pub continuation_token: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteError {
    pub key: String,
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteObjectsParsed {
    pub deleted: Vec<String>,
    pub errors: Vec<DeleteError>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CleanupReport {
    pub deleted: u64,
    pub failed: u64,
    /// A short sample. `failed` is the full count.
    pub errors: Vec<DeleteError>,
}

/// Sort and drop duplicate indices. Cleanup and `get --prepare` both key off
/// this list, and it must stay the size of the writes that landed.
pub fn normalize_indices(indices: &[u64]) -> Vec<u64> {
    let mut indices = indices.to_vec();
    indices.sort_unstable();
    indices.dedup();
    indices
}

/// `Some(n)` when `indices` is exactly `0..n` (already sorted and unique).
/// `Some(0)` is the empty list. Anything with a hole or a non-zero start is
/// `None`: those gaps were not written and must not be turned into deletes.
pub fn dense_prefix_len(indices: &[u64]) -> Option<u64> {
    if indices
        .iter()
        .enumerate()
        .all(|(offset, index)| *index == offset as u64)
    {
        Some(indices.len() as u64)
    } else {
        None
    }
}

/// `PUT /bucket`. 200 (any 2xx) and 409 BucketAlreadyOwnedByYou /
/// BucketAlreadyExists are success. Every other status is an error.
pub fn classify_create_bucket(status: u16, body: &str) -> Result<BucketEnsure, String> {
    if (200..300).contains(&status) {
        return Ok(BucketEnsure::Created);
    }
    if status == 409 {
        let code = xml_text(body, "Code").unwrap_or_default();
        if code == "BucketAlreadyOwnedByYou" || code == "BucketAlreadyExists" {
            return Ok(BucketEnsure::AlreadyExists);
        }
        // A non-XML 409 still counts when the S3 code is the whole body.
        if code.is_empty()
            && (body.contains("BucketAlreadyOwnedByYou") || body.contains("BucketAlreadyExists"))
        {
            return Ok(BucketEnsure::AlreadyExists);
        }
    }
    Err(s3_error_summary(status, body))
}

pub fn parse_list_objects_v2(xml: &str) -> Result<ListPage, String> {
    if !xml.contains("<ListBucketResult") {
        return Err(format!(
            "ListObjectsV2 response was not ListBucketResult XML: {}",
            snippet(xml)
        ));
    }
    let mut keys = Vec::new();
    for contents in element_inner(xml, "Contents") {
        if let Some(key) = xml_text(contents, "Key") {
            if !key.is_empty() {
                keys.push(key);
            }
        }
    }
    let truncated = xml_text(xml, "IsTruncated")
        .map(|value| value.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    let continuation_token =
        xml_text(xml, "NextContinuationToken").filter(|token| !token.is_empty());
    if truncated && continuation_token.is_none() {
        return Err("ListObjectsV2 response is truncated without NextContinuationToken".into());
    }
    Ok(ListPage {
        keys,
        truncated,
        continuation_token,
    })
}

pub fn delete_objects_xml<S: AsRef<str>>(keys: &[S]) -> String {
    delete_objects_body(keys, false)
}

pub fn delete_objects_body<S: AsRef<str>>(keys: &[S], quiet: bool) -> String {
    let mut body = String::from(r#"<?xml version="1.0" encoding="UTF-8"?><Delete>"#);
    for key in keys {
        body.push_str("<Object><Key>");
        body.push_str(&xml_escape(key.as_ref()));
        body.push_str("</Key></Object>");
    }
    body.push_str(if quiet {
        "<Quiet>true</Quiet></Delete>"
    } else {
        "<Quiet>false</Quiet></Delete>"
    });
    body
}

pub fn parse_delete_objects(xml: &str) -> Result<DeleteObjectsParsed, String> {
    let trimmed = xml.trim();
    if trimmed.is_empty() {
        return Ok(DeleteObjectsParsed {
            deleted: Vec::new(),
            errors: Vec::new(),
        });
    }
    if !trimmed.contains("<DeleteResult") && !trimmed.contains("<Deleted") {
        return Err(format!(
            "DeleteObjects response was not DeleteResult XML: {}",
            snippet(trimmed)
        ));
    }
    let mut deleted = Vec::new();
    for block in element_inner(trimmed, "Deleted") {
        if let Some(key) = xml_text(block, "Key") {
            if !key.is_empty() {
                deleted.push(key);
            }
        }
    }
    let mut errors = Vec::new();
    for block in element_inner(trimmed, "Error") {
        errors.push(DeleteError {
            key: xml_text(block, "Key").unwrap_or_default(),
            code: xml_text(block, "Code").unwrap_or_default(),
            message: xml_text(block, "Message").unwrap_or_default(),
        });
    }
    Ok(DeleteObjectsParsed { deleted, errors })
}

/// Keys the batch still needs to delete one by one. A key listed under
/// `<Deleted>` is done; anything else is retried.
pub fn delete_followup<'a, S: AsRef<str>>(
    requested: &'a [S],
    parsed: &DeleteObjectsParsed,
) -> (u64, Vec<&'a str>) {
    let deleted_set: HashSet<&str> = parsed.deleted.iter().map(String::as_str).collect();
    let mut retry = Vec::new();
    for key in requested {
        let key = key.as_ref();
        if !deleted_set.contains(key) {
            retry.push(key);
        }
    }
    let deleted = (requested.len() - retry.len()) as u64;
    (deleted, retry)
}

/// Turn one DeleteObjects HTTP response into a deleted count and keys to retry.
/// An empty 2xx body is treated as success. A 2xx body that names nothing is
/// not: the caller falls back to single DELETE.
pub fn interpret_delete_response(
    keys: &[String],
    status: u16,
    body: &str,
) -> Result<(u64, Vec<String>), String> {
    if !(200..300).contains(&status) {
        return Err(s3_error_summary(status, body));
    }
    if body.trim().is_empty() {
        return Ok((keys.len() as u64, Vec::new()));
    }
    let parsed = parse_delete_objects(body)?;
    if parsed.deleted.is_empty() && parsed.errors.is_empty() {
        return Err("DeleteObjects response did not list deleted keys".into());
    }
    let (deleted, retry) = delete_followup(keys, &parsed);
    Ok((deleted, retry.into_iter().map(str::to_string).collect()))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuietSplit {
    pub deleted: u64,
    pub retry: Vec<String>,
    pub permanent: Vec<DeleteError>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IoError {
    Transient(String),
    Fatal(String),
}

impl std::fmt::Display for IoError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Transient(message) | Self::Fatal(message) => f.write_str(message),
        }
    }
}

pub fn is_transient_status(status: u16) -> bool {
    matches!(status, 408 | 429 | 500 | 502 | 503 | 504)
}

pub fn is_transient_error_code(code: &str) -> bool {
    matches!(
        code,
        "InternalError"
            | "ServiceUnavailable"
            | "SlowDown"
            | "RequestTimeout"
            | "RequestTimeTooSkewed"
            | "OperationAborted"
            | "Busy"
    )
}

pub fn is_already_gone(code: &str) -> bool {
    matches!(code, "NoSuchKey" | "NoSuchVersion")
}

/// Quiet DeleteObjects: keys that are not listed as errors were removed.
/// An empty 2xx body is success. Transient per-key codes are returned in
/// `retry`; the rest are permanent.
pub fn interpret_quiet_delete(
    keys: &[String],
    status: u16,
    body: &str,
) -> Result<QuietSplit, IoError> {
    if is_transient_status(status) {
        return Err(IoError::Transient(s3_error_summary(status, body)));
    }
    if !(200..300).contains(&status) {
        return Err(IoError::Fatal(s3_error_summary(status, body)));
    }
    if body.trim().is_empty() {
        return Ok(QuietSplit {
            deleted: keys.len() as u64,
            retry: Vec::new(),
            permanent: Vec::new(),
        });
    }
    let parsed = parse_delete_objects(body).map_err(IoError::Fatal)?;
    let mut retry = Vec::new();
    let mut permanent = Vec::new();
    for err in parsed.errors {
        if err.key.is_empty() {
            return Err(IoError::Fatal(format!(
                "DeleteObjects error without a key: {} {}",
                err.code, err.message
            )));
        }
        if is_already_gone(&err.code) {
            continue;
        } else if is_transient_error_code(&err.code) {
            retry.push(err.key);
        } else {
            permanent.push(err);
        }
    }
    let bad: HashSet<&str> = retry
        .iter()
        .map(String::as_str)
        .chain(permanent.iter().map(|err| err.key.as_str()))
        .collect();
    let deleted = keys
        .iter()
        .filter(|key| !bad.contains(key.as_str()))
        .count() as u64;
    Ok(QuietSplit {
        deleted,
        retry,
        permanent,
    })
}

/// Index encoded into `{base}{index:016}`, if this key is one of ours.
/// `base` is [`object_prefix`], so a client id in that prefix keeps another
/// instance's keys from parsing as this run's indexes.
pub fn parse_index(base: &str, key: &str) -> Option<u64> {
    let rest = key.strip_prefix(base)?;
    if rest.len() != 16 || !rest.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    rest.parse().ok()
}

/// List prefixes covering `[start, end)` in blocks of 1000 keys. Each prefix
/// is the shared leading digits of that block, so the blocks can be listed
/// at the same time instead of one continuation chain.
pub fn list_shard_prefixes(base: &str, start: u64, end: u64) -> Vec<String> {
    if end <= start {
        return Vec::new();
    }
    let mut shards = Vec::new();
    let mut cursor = start / DELETE_BATCH_MAX as u64 * DELETE_BATCH_MAX as u64;
    while cursor < end {
        let index = format!("{cursor:016}");
        shards.push(format!("{base}{}", &index[..13]));
        cursor += DELETE_BATCH_MAX as u64;
    }
    shards
}

pub fn content_md5_base64(body: &[u8]) -> String {
    STANDARD.encode(Md5::digest(body))
}

pub fn bucket_uri(bucket: &str) -> String {
    format!("/{}", sigv4::uri_encode(bucket))
}

pub fn s3_error_summary(status: u16, body: &str) -> String {
    let code = xml_text(body, "Code").unwrap_or_default();
    let message = xml_text(body, "Message").unwrap_or_default();
    if code.is_empty() && message.is_empty() {
        let text = snippet(body);
        if text.is_empty() {
            format!("HTTP {status}")
        } else {
            format!("HTTP {status}: {text}")
        }
    } else if message.is_empty() {
        format!("HTTP {status} {code}")
    } else if code.is_empty() {
        format!("HTTP {status}: {message}")
    } else {
        format!("HTTP {status} {code}: {message}")
    }
}

/// Create the bucket on the first host. 200 and 409 already-exists are fine.
pub async fn ensure_bucket(
    client: &reqwest::Client,
    invocation: &Invocation,
) -> Result<BucketEnsure, String> {
    let endpoint = invocation
        .endpoints
        .first()
        .ok_or("no host for CreateBucket")?;
    let body = create_bucket_body(&invocation.region);
    let mut headers = vec![("content-length".to_string(), body.len().to_string())];
    if !body.is_empty() {
        headers.push(("content-type".to_string(), "application/xml".to_string()));
        headers.push(("content-md5".to_string(), content_md5_base64(&body)));
    }
    let uri = bucket_uri(&invocation.bucket);
    let response = send_signed(
        client,
        endpoint,
        invocation,
        "PUT",
        &uri,
        &[],
        &body,
        &headers,
    )
    .await
    .map_err(|err| {
        format!(
            "create bucket {} on {}: {err}",
            invocation.bucket,
            endpoint.origin()
        )
    })?;
    classify_create_bucket(response.status, &response.body).map_err(|err| {
        format!(
            "create bucket {} on {}: {err}",
            invocation.bucket,
            endpoint.origin()
        )
    })
}

const CLEANUP_ATTEMPTS: u32 = 5;

/// Parallel ListObjects shards are one request per 1000 indices. Past this
/// many shards the span is no longer a normal working set: sample the prefix
/// before fanning out, so a handful of high indices cannot become 10^5 empty
/// lists.
const MAX_INDEX_SHARDS: u64 = 4096;

/// Even a dense leftover prefix stops being sharded past this. The
/// continuation chain then stays proportional to the objects that exist.
const HARD_SHARD_CAP: u64 = 100_000;

trait CleanupTransport: Send + Sync {
    fn list_page<'a>(
        &'a self,
        endpoint: usize,
        prefix: &'a str,
        token: Option<String>,
        start_after: Option<String>,
        max_keys: u32,
    ) -> impl std::future::Future<Output = Result<ListPage, IoError>> + Send + 'a;

    fn delete_batch<'a>(
        &'a self,
        endpoint: usize,
        keys: Vec<String>,
    ) -> impl std::future::Future<Output = Result<QuietSplit, IoError>> + Send + 'a;
}

/// Delete the keys this run actually wrote, and list any older keys under the
/// same prefix. `created` is the succeeded indices only. Failed attempts are
/// not keys and are not expanded into `DeleteObjects` batches.
pub async fn clear_run(
    client: &reqwest::Client,
    invocation: &Invocation,
    created: &[u64],
) -> Result<CleanupReport, String> {
    if invocation.endpoints.is_empty() {
        return Err("no host for cleanup".into());
    }
    let http = Arc::new(HttpCleanup {
        client: client.clone(),
        invocation: invocation.clone(),
    });
    CleanupJob {
        http,
        endpoints: invocation.endpoints.len(),
        concurrency: invocation.cleanup_concurrency,
        bucket: invocation.bucket.clone(),
        prefix: invocation.prefix.clone(),
        client_id: invocation.client_id.as_key_component().map(str::to_string),
        object_size: invocation.object_size,
        base: object_prefix(
            &invocation.prefix,
            invocation.object_size,
            invocation.client_id.as_key_component(),
        ),
    }
    .run(created)
    .await
}

/// Indices to delete directly, plus any already-rendered leftover keys.
struct DirectKeys {
    indices: Vec<u64>,
    extra: Vec<String>,
}

fn no_direct() -> DirectKeys {
    DirectKeys {
        indices: Vec::new(),
        extra: Vec::new(),
    }
}

struct CleanupJob<T> {
    http: Arc<T>,
    endpoints: usize,
    concurrency: usize,
    bucket: String,
    prefix: String,
    /// `None` is the legacy `{prefix}/{size}/` layout.
    client_id: Option<String>,
    object_size: u64,
    base: String,
}

impl<T> CleanupJob<T>
where
    T: CleanupTransport + 'static,
{
    async fn run(self, created: &[u64]) -> Result<CleanupReport, String> {
        let indices = normalize_indices(created);
        let dense = dense_prefix_len(&indices);
        let created_any = !indices.is_empty();
        // The direct deletes name only indices that were written. The probe
        // is a short binary search for anything else under the prefix, and
        // it runs beside those deletes.
        let probe = {
            let http = Arc::clone(&self.http);
            let base = self.base.clone();
            let prefix = self.prefix.clone();
            let client_id = self.client_id.clone();
            let object_size = self.object_size;
            async move {
                highest_index(
                    http.as_ref(),
                    &base,
                    &prefix,
                    client_id.as_deref(),
                    object_size,
                )
                .await
            }
        };
        let (probed, mut report) = if created_any {
            let delete_known = self.pipeline(
                Vec::new(),
                DirectKeys {
                    indices,
                    extra: Vec::new(),
                },
            );
            tokio::join!(probe, delete_known)
        } else {
            (
                probe.await,
                CleanupReport {
                    deleted: 0,
                    failed: 0,
                    errors: Vec::new(),
                },
            )
        };
        let probed = match probed {
            Ok(upper) => upper,
            Err(err) => {
                if !created_any {
                    return Err(format!("list {}: {err}", self.bucket));
                }
                note_list_failure(&mut report, &self.base, err);
                return Ok(report);
            }
        };

        // `0..covered` was deleted by index. A sparse write does not cover
        // that range: the holes were failed attempts, and walking them is
        // what turns a fast 503 storm into hours of empty deletes.
        let covered = dense.unwrap_or(0);
        let upper = probed.max(covered);
        if upper <= covered {
            return self.finish_stray(upper, report).await;
        }
        if dense.is_some() {
            self.sweep_above(covered, upper, report).await
        } else {
            self.sweep_sparse(upper, report).await
        }
    }

    fn pipeline(
        &self,
        list_prefixes: Vec<String>,
        direct: DirectKeys,
    ) -> impl std::future::Future<Output = CleanupReport> + Send {
        let http = Arc::clone(&self.http);
        let endpoints = self.endpoints;
        let concurrency = self.concurrency;
        let prefix = self.prefix.clone();
        let client_id = self.client_id.clone();
        let object_size = self.object_size;
        async move {
            run_pipeline(
                http,
                endpoints,
                concurrency,
                list_prefixes,
                direct,
                &prefix,
                client_id.as_deref(),
                object_size,
            )
            .await
        }
    }

    async fn sweep_above(
        &self,
        covered: u64,
        upper: u64,
        report: CleanupReport,
    ) -> Result<CleanupReport, String> {
        let span = shard_count(covered, upper);
        if span <= MAX_INDEX_SHARDS {
            return self.shard_and_stray(covered, upper, report).await;
        }
        // The probe's high watermark is far above the keys this run wrote.
        // One page tells us whether any of that span is real.
        self.sweep_sampled(covered, upper, report).await
    }

    async fn sweep_sparse(
        &self,
        upper: u64,
        report: CleanupReport,
    ) -> Result<CleanupReport, String> {
        // Succeeded indices are not a prefix. List the objects that remain
        // instead of emitting a delete for every index up to `upper`.
        self.sweep_sampled(0, upper, report).await
    }

    async fn sweep_sampled(
        &self,
        covered: u64,
        upper: u64,
        mut report: CleanupReport,
    ) -> Result<CleanupReport, String> {
        let page = match list_retry(
            self.http.as_ref(),
            0,
            &self.base,
            None,
            None,
            DELETE_BATCH_MAX as u32,
        )
        .await
        {
            Ok(page) => page,
            Err(err) => {
                note_list_failure(&mut report, &self.base, err);
                return Ok(report);
            }
        };
        if page.keys.is_empty() {
            return Ok(report);
        }
        if !page.truncated {
            return self.delete_extra(page.keys, report).await;
        }
        let upper = match highest_index(
            self.http.as_ref(),
            &self.base,
            &self.prefix,
            self.client_id.as_deref(),
            self.object_size,
        )
        .await
        {
            Ok(found) => found.max(upper),
            Err(err) => {
                note_list_failure(&mut report, &self.base, err);
                upper
            }
        };
        let span = shard_count(covered, upper);
        if span <= MAX_INDEX_SHARDS || (page_is_dense(&self.base, &page) && span <= HARD_SHARD_CAP)
        {
            return self.shard_and_stray(covered, upper, report).await;
        }
        let listed = self.pipeline(vec![self.base.clone()], no_direct()).await;
        merge_report(&mut report, listed);
        Ok(report)
    }

    async fn shard_and_stray(
        &self,
        start: u64,
        end: u64,
        mut report: CleanupReport,
    ) -> Result<CleanupReport, String> {
        let shards = list_shard_prefixes(&self.base, start, end);
        if !shards.is_empty() {
            let extra = self.pipeline(shards, no_direct()).await;
            merge_report(&mut report, extra);
        }
        self.finish_stray(end, report).await
    }

    async fn delete_extra(
        &self,
        keys: Vec<String>,
        mut report: CleanupReport,
    ) -> Result<CleanupReport, String> {
        if keys.is_empty() {
            return Ok(report);
        }
        let extra = self
            .pipeline(
                Vec::new(),
                DirectKeys {
                    indices: Vec::new(),
                    extra: keys,
                },
            )
            .await;
        merge_report(&mut report, extra);
        Ok(report)
    }

    /// A non-index key, or a key past the numeric range, is paged from the
    /// whole prefix. An empty probe result still checks once.
    async fn finish_stray(
        &self,
        upper: u64,
        mut report: CleanupReport,
    ) -> Result<CleanupReport, String> {
        let Some(extra) = stray_prefix(
            self.http.as_ref(),
            &self.base,
            &self.prefix,
            self.client_id.as_deref(),
            self.object_size,
            upper,
        )
        .await
        .map_err(|err| err.to_string())?
        else {
            return Ok(report);
        };
        let extra_report = self.pipeline(vec![extra], no_direct()).await;
        merge_report(&mut report, extra_report);
        Ok(report)
    }
}

fn note_list_failure(report: &mut CleanupReport, key: &str, err: impl std::fmt::Display) {
    push_error(
        &mut report.errors,
        DeleteError {
            key: key.to_string(),
            code: "ListFailed".into(),
            message: err.to_string(),
        },
    );
    report.failed += 1;
}

fn merge_report(report: &mut CleanupReport, extra: CleanupReport) {
    report.deleted += extra.deleted;
    report.failed += extra.failed;
    for err in extra.errors {
        push_error(&mut report.errors, err);
    }
}

/// How many 1000-index blocks `[start, end)` covers, matching
/// [`list_shard_prefixes`].
fn shard_count(start: u64, end: u64) -> u64 {
    if end <= start {
        return 0;
    }
    let width = DELETE_BATCH_MAX as u64;
    let first = start / width;
    let last = (end - 1) / width;
    last - first + 1
}

/// The first list page is packed with consecutive indices, so sharding that
/// span lists real objects instead of empty blocks.
fn page_is_dense(base: &str, page: &ListPage) -> bool {
    if page.keys.len() < DELETE_BATCH_MAX {
        return false;
    }
    let mut first = None;
    let mut last = 0u64;
    let mut count = 0u64;
    for key in &page.keys {
        let Some(index) = parse_index(base, key) else {
            return false;
        };
        if first.is_none() {
            first = Some(index);
        }
        last = index;
        count += 1;
    }
    let Some(first) = first else {
        return false;
    };
    last - first < count * 2
}

struct HttpCleanup {
    client: reqwest::Client,
    invocation: Invocation,
}

impl CleanupTransport for HttpCleanup {
    async fn list_page(
        &self,
        endpoint: usize,
        prefix: &str,
        token: Option<String>,
        start_after: Option<String>,
        max_keys: u32,
    ) -> Result<ListPage, IoError> {
        let endpoint = &self.invocation.endpoints[endpoint % self.invocation.endpoints.len()];
        match list_page_http(
            &self.client,
            endpoint,
            &self.invocation,
            prefix,
            token.as_deref(),
            start_after.as_deref(),
            max_keys,
        )
        .await
        {
            Ok(page) => Ok(page),
            Err(err) if err.starts_with("transient ") => Err(IoError::Transient(err)),
            Err(err) => Err(IoError::Fatal(err)),
        }
    }

    async fn delete_batch(
        &self,
        endpoint: usize,
        keys: Vec<String>,
    ) -> Result<QuietSplit, IoError> {
        let endpoint = &self.invocation.endpoints[endpoint % self.invocation.endpoints.len()];
        let xml = delete_objects_body(&keys, true);
        let body = xml.into_bytes();
        let headers = vec![
            ("content-length".to_string(), body.len().to_string()),
            ("content-md5".to_string(), content_md5_base64(&body)),
            ("content-type".to_string(), "application/xml".to_string()),
        ];
        let query = [("delete", "")];
        let uri = bucket_uri(&self.invocation.bucket);
        let response = match send_signed(
            &self.client,
            endpoint,
            &self.invocation,
            "POST",
            &uri,
            &query,
            &body,
            &headers,
        )
        .await
        {
            Ok(response) => response,
            Err(err) => return Err(IoError::Transient(err)),
        };
        interpret_quiet_delete(&keys, response.status, &response.body)
    }
}

async fn highest_index(
    ops: &impl CleanupTransport,
    base: &str,
    prefix: &str,
    client_id: Option<&str>,
    object_size: u64,
) -> Result<u64, IoError> {
    let Some(mut lo) = next_index(ops, base, prefix, client_id, object_size, None).await? else {
        return Ok(0);
    };
    let mut hi = lo;
    for _ in 0..48 {
        let jump = hi.saturating_mul(2).saturating_add(1);
        if jump <= hi {
            break;
        }
        match next_index(ops, base, prefix, client_id, object_size, Some(jump)).await? {
            Some(found) => {
                lo = found;
                hi = found;
            }
            None => {
                hi = jump;
                break;
            }
        }
    }
    // `lo` exists. Nothing with an index greater than `hi` exists, and `hi`
    // itself might. Bias toward the high half so the last key is not dropped.
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        match next_index(ops, base, prefix, client_id, object_size, Some(mid - 1)).await? {
            Some(found) => lo = found.max(lo),
            None => hi = mid - 1,
        }
    }
    Ok(lo + 1)
}

async fn next_index(
    ops: &impl CleanupTransport,
    base: &str,
    prefix: &str,
    client_id: Option<&str>,
    object_size: u64,
    after: Option<u64>,
) -> Result<Option<u64>, IoError> {
    let start_after = after.map(|index| object_key(prefix, object_size, client_id, index));
    let page = list_retry(ops, 0, base, None, start_after, 1).await?;
    let Some(key) = page.keys.into_iter().next() else {
        return Ok(None);
    };
    Ok(parse_index(base, &key))
}

async fn stray_prefix(
    ops: &impl CleanupTransport,
    base: &str,
    prefix: &str,
    client_id: Option<&str>,
    object_size: u64,
    upper: u64,
) -> Result<Option<String>, IoError> {
    let start_after = if upper == 0 {
        None
    } else {
        Some(object_key(prefix, object_size, client_id, upper - 1))
    };
    let page = list_retry(ops, 0, base, None, start_after, 1).await?;
    if page.keys.is_empty() {
        Ok(None)
    } else {
        // Page the whole prefix. Numeric keys already removed come back as
        // successful no-op deletes; this only runs when something is past
        // the range we already covered, or the prefix is not our index layout.
        Ok(Some(base.to_string()))
    }
}

async fn list_retry(
    ops: &impl CleanupTransport,
    endpoint: usize,
    prefix: &str,
    token: Option<String>,
    start_after: Option<String>,
    max_keys: u32,
) -> Result<ListPage, IoError> {
    let mut attempt = 0u32;
    loop {
        match ops
            .list_page(
                endpoint,
                prefix,
                token.clone(),
                start_after.clone(),
                max_keys,
            )
            .await
        {
            Ok(page) => return Ok(page),
            Err(IoError::Fatal(err)) => return Err(IoError::Fatal(err)),
            Err(IoError::Transient(err)) => {
                if attempt + 1 >= CLEANUP_ATTEMPTS {
                    return Err(IoError::Transient(err));
                }
                tokio::time::sleep(backoff(attempt)).await;
                attempt += 1;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_pipeline<T>(
    ops: Arc<T>,
    endpoints: usize,
    concurrency: usize,
    list_prefixes: Vec<String>,
    direct: DirectKeys,
    prefix: &str,
    client_id: Option<&str>,
    object_size: u64,
) -> CleanupReport
where
    T: CleanupTransport + 'static,
{
    let concurrency = concurrency.max(1);
    let endpoints = endpoints.max(1);
    let (tx, rx) = mpsc::channel::<Vec<String>>(concurrency);
    let rx = Arc::new(AsyncMutex::new(rx));
    let sem = Arc::new(Semaphore::new(concurrency));
    let deleted = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicU64::new(0));
    let errors = Arc::new(AsyncMutex::new(Vec::<DeleteError>::new()));
    let endpoint_cursor = Arc::new(AtomicUsize::new(0));

    let mut workers = Vec::with_capacity(concurrency);
    for _ in 0..concurrency {
        let rx = Arc::clone(&rx);
        let sem = Arc::clone(&sem);
        let deleted = Arc::clone(&deleted);
        let failed = Arc::clone(&failed);
        let errors = Arc::clone(&errors);
        let endpoint_cursor = Arc::clone(&endpoint_cursor);
        let ops = Arc::clone(&ops);
        workers.push(tokio::spawn(async move {
            loop {
                let batch = {
                    let mut guard = rx.lock().await;
                    guard.recv().await
                };
                let Some(batch) = batch else { break };
                delete_with_retry(
                    ops.as_ref(),
                    &sem,
                    &endpoint_cursor,
                    endpoints,
                    batch,
                    &deleted,
                    &failed,
                    &errors,
                )
                .await;
            }
        }));
    }

    let mut producers = Vec::new();
    {
        let tx = tx.clone();
        let prefix = prefix.to_string();
        let client_id = client_id.map(str::to_string);
        let DirectKeys { indices, extra } = direct;
        producers.push(tokio::spawn(async move {
            for chunk in indices.chunks(DELETE_BATCH_MAX) {
                let batch: Vec<String> = chunk
                    .iter()
                    .copied()
                    .map(|index| object_key(&prefix, object_size, client_id.as_deref(), index))
                    .collect();
                if tx.send(batch).await.is_err() {
                    return;
                }
            }
            for chunk in extra.chunks(DELETE_BATCH_MAX) {
                if tx.send(chunk.to_vec()).await.is_err() {
                    return;
                }
            }
        }));
    }
    if !list_prefixes.is_empty() {
        let queue = Arc::new(AsyncMutex::new(list_prefixes.into_iter()));
        let listers = concurrency.min(queue.lock().await.len()).max(1);
        for _ in 0..listers {
            let queue = Arc::clone(&queue);
            let tx = tx.clone();
            let sem = Arc::clone(&sem);
            let endpoint_cursor = Arc::clone(&endpoint_cursor);
            let ops = Arc::clone(&ops);
            let errors = Arc::clone(&errors);
            let failed = Arc::clone(&failed);
            producers.push(tokio::spawn(async move {
                loop {
                    let prefix = {
                        let mut guard = queue.lock().await;
                        guard.next()
                    };
                    let Some(prefix) = prefix else { break };
                    let mut token = None;
                    loop {
                        let endpoint = endpoint_cursor.fetch_add(1, Ordering::Relaxed) % endpoints;
                        let page = {
                            let permit = sem.acquire().await;
                            let page = list_retry(
                                ops.as_ref(),
                                endpoint,
                                &prefix,
                                token.clone(),
                                None,
                                DELETE_BATCH_MAX as u32,
                            )
                            .await;
                            drop(permit);
                            page
                        };
                        let page = match page {
                            Ok(page) => page,
                            Err(err) => {
                                let mut guard = errors.lock().await;
                                push_error(
                                    &mut guard,
                                    DeleteError {
                                        key: prefix.clone(),
                                        code: "ListFailed".into(),
                                        message: err.to_string(),
                                    },
                                );
                                failed.fetch_add(1, Ordering::Relaxed);
                                break;
                            }
                        };
                        if page.truncated && page.keys.is_empty() {
                            let mut guard = errors.lock().await;
                            push_error(
                                &mut guard,
                                DeleteError {
                                    key: prefix.clone(),
                                    code: "ListFailed".into(),
                                    message: "truncated page returned no keys".into(),
                                },
                            );
                            failed.fetch_add(1, Ordering::Relaxed);
                            break;
                        }
                        for chunk in page.keys.chunks(DELETE_BATCH_MAX) {
                            if tx.send(chunk.to_vec()).await.is_err() {
                                return;
                            }
                        }
                        if !page.truncated {
                            break;
                        }
                        let Some(next) = page.continuation_token.clone() else {
                            break;
                        };
                        if token.as_ref() == Some(&next) {
                            break;
                        }
                        token = Some(next);
                    }
                }
            }));
        }
    }
    drop(tx);
    for producer in producers {
        let _ = producer.await;
    }
    for worker in workers {
        let _ = worker.await;
    }
    let errors = errors.lock().await.clone();
    CleanupReport {
        deleted: deleted.load(Ordering::Relaxed),
        failed: failed.load(Ordering::Relaxed),
        errors,
    }
}

#[allow(clippy::too_many_arguments)]
async fn delete_with_retry(
    ops: &impl CleanupTransport,
    sem: &Semaphore,
    endpoint_cursor: &AtomicUsize,
    endpoints: usize,
    keys: Vec<String>,
    deleted: &AtomicU64,
    failed: &AtomicU64,
    errors: &AsyncMutex<Vec<DeleteError>>,
) {
    let mut pending = keys;
    let mut attempt = 0u32;
    while !pending.is_empty() && attempt < CLEANUP_ATTEMPTS {
        let endpoint = endpoint_cursor.fetch_add(1, Ordering::Relaxed) % endpoints;
        let outcome = {
            let permit = sem.acquire().await;
            let outcome = ops.delete_batch(endpoint, pending.clone()).await;
            drop(permit);
            outcome
        };
        match outcome {
            Ok(split) => {
                deleted.fetch_add(split.deleted, Ordering::Relaxed);
                if !split.permanent.is_empty() {
                    failed.fetch_add(split.permanent.len() as u64, Ordering::Relaxed);
                    let mut guard = errors.lock().await;
                    for err in split.permanent {
                        push_error(&mut guard, err);
                    }
                }
                pending = split.retry;
            }
            Err(IoError::Fatal(message)) => {
                failed.fetch_add(pending.len() as u64, Ordering::Relaxed);
                let mut guard = errors.lock().await;
                push_error(
                    &mut guard,
                    DeleteError {
                        key: pending.first().cloned().unwrap_or_default(),
                        code: "DeleteFailed".into(),
                        message,
                    },
                );
                pending.clear();
            }
            Err(IoError::Transient(_)) => {}
        }
        if !pending.is_empty() {
            tokio::time::sleep(backoff(attempt)).await;
            attempt += 1;
        }
    }
    if !pending.is_empty() {
        failed.fetch_add(pending.len() as u64, Ordering::Relaxed);
        let mut guard = errors.lock().await;
        push_error(
            &mut guard,
            DeleteError {
                key: pending.first().cloned().unwrap_or_default(),
                code: "DeleteFailed".into(),
                message: format!(
                    "{} keys still failed after {CLEANUP_ATTEMPTS} attempts",
                    pending.len()
                ),
            },
        );
    }
}

fn backoff(attempt: u32) -> std::time::Duration {
    std::time::Duration::from_millis(20 * (1 << attempt.min(5)))
}

fn push_error(errors: &mut Vec<DeleteError>, err: DeleteError) {
    if errors.len() < 8 {
        errors.push(err);
    }
}

fn create_bucket_body(region: &str) -> Vec<u8> {
    // us-east-1 rejects a LocationConstraint. Every other region needs one.
    if region.is_empty() || region == "us-east-1" {
        Vec::new()
    } else {
        format!(
            "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><LocationConstraint>{}</LocationConstraint></CreateBucketConfiguration>",
            xml_escape(region)
        )
        .into_bytes()
    }
}

struct RawResponse {
    status: u16,
    body: String,
}

async fn list_page_http(
    client: &reqwest::Client,
    endpoint: &Endpoint,
    invocation: &Invocation,
    prefix: &str,
    token: Option<&str>,
    start_after: Option<&str>,
    max_keys: u32,
) -> Result<ListPage, String> {
    let max_keys = max_keys.to_string();
    let mut owned = vec![
        ("list-type".to_string(), "2".to_string()),
        ("max-keys".to_string(), max_keys),
        ("prefix".to_string(), prefix.to_string()),
    ];
    if let Some(token) = token {
        owned.push(("continuation-token".to_string(), token.to_string()));
    }
    if let Some(start_after) = start_after {
        owned.push(("start-after".to_string(), start_after.to_string()));
    }
    let query: Vec<(&str, &str)> = owned
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_str()))
        .collect();
    let uri = bucket_uri(&invocation.bucket);
    let response = send_signed(client, endpoint, invocation, "GET", &uri, &query, b"", &[])
        .await
        .map_err(|err| format!("transient {err}"))?;
    if response.status != 200 {
        let summary = format!(
            "list {}/{} on {}: {}",
            invocation.bucket,
            prefix,
            endpoint.origin(),
            s3_error_summary(response.status, &response.body)
        );
        if is_transient_status(response.status) {
            return Err(format!("transient {summary}"));
        }
        return Err(summary);
    }
    parse_list_objects_v2(&response.body)
        .map_err(|err| format!("list {}/{}: {err}", invocation.bucket, prefix))
}

#[allow(clippy::too_many_arguments)]
async fn send_signed(
    client: &reqwest::Client,
    endpoint: &Endpoint,
    invocation: &Invocation,
    method: &str,
    canonical_uri: &str,
    query: &[(&str, &str)],
    body: &[u8],
    extra_headers: &[(String, String)],
) -> Result<RawResponse, String> {
    let payload_hash = sigv4::sha256_hex(body);
    let header_refs: Vec<(&str, &str)> = extra_headers
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_str()))
        .collect();
    let host = endpoint.host_header();
    let signed = sigv4::sign(&SignInput {
        method,
        canonical_uri,
        query,
        host: &host,
        region: &invocation.region,
        access_key: &invocation.access_key,
        secret_key: &invocation.secret_key,
        headers: &header_refs,
        now: std::time::SystemTime::now(),
        payload_hash: Some(&payload_hash),
    })?;
    // The URL query is the canonical string, so the bytes on the wire match
    // the string that was signed. reqwest keeps an already-encoded query.
    let query_string = sigv4::canonical_query(query);
    let url = if query_string.is_empty() {
        format!("{}{canonical_uri}", endpoint.origin())
    } else {
        format!("{}{canonical_uri}?{query_string}", endpoint.origin())
    };
    let http_method = match method {
        "GET" => reqwest::Method::GET,
        "PUT" => reqwest::Method::PUT,
        "POST" => reqwest::Method::POST,
        "DELETE" => reqwest::Method::DELETE,
        "HEAD" => reqwest::Method::HEAD,
        other => return Err(format!("unsupported method {other}")),
    };
    let mut builder = client.request(http_method, &url);
    for (name, value) in extra_headers {
        builder = builder.header(name, value);
    }
    builder = builder
        .header("x-amz-date", &signed.amz_date)
        .header("x-amz-content-sha256", &signed.payload_hash)
        .header("authorization", &signed.authorization);
    // GET and DELETE have no body. A PUT/POST always sends one, including
    // the empty CreateBucket body, so content-length matches the signature.
    if method == "PUT" || method == "POST" {
        builder = builder.body(body.to_vec());
    }
    let response = client
        .execute(
            builder
                .build()
                .map_err(|err| format!("{method} {url}: {err}"))?,
        )
        .await
        .map_err(|err| format!("{method} {url}: {err}"))?;
    let status = response.status().as_u16();
    let bytes = response
        .bytes()
        .await
        .map_err(|err| format!("{method} {url}: {err}"))?;
    Ok(RawResponse {
        status,
        body: String::from_utf8_lossy(&bytes).into_owned(),
    })
}

fn xml_escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(ch),
        }
    }
    out
}

fn xml_unescape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(amp) = rest.find('&') {
        out.push_str(&rest[..amp]);
        let entity = &rest[amp..];
        let (ch, consumed) = if let Some(tail) = entity.strip_prefix("&amp;") {
            ('&', entity.len() - tail.len())
        } else if let Some(tail) = entity.strip_prefix("&lt;") {
            ('<', entity.len() - tail.len())
        } else if let Some(tail) = entity.strip_prefix("&gt;") {
            ('>', entity.len() - tail.len())
        } else if let Some(tail) = entity.strip_prefix("&quot;") {
            ('"', entity.len() - tail.len())
        } else if let Some(tail) = entity.strip_prefix("&apos;") {
            ('\'', entity.len() - tail.len())
        } else {
            out.push('&');
            rest = &rest[amp + 1..];
            continue;
        };
        out.push(ch);
        rest = &entity[consumed..];
    }
    out.push_str(rest);
    out
}

fn xml_text(xml: &str, tag: &str) -> Option<String> {
    element_inner(xml, tag)
        .into_iter()
        .next()
        .map(|text| xml_unescape(text.trim()))
}

/// Inner XML of each `<tag>...</tag>`. A longer name such as `KeyCount` is
/// not treated as `Key`.
fn element_inner<'a>(xml: &'a str, tag: &str) -> Vec<&'a str> {
    let mut out = Vec::new();
    let mut rest = xml;
    let open = format!("<{tag}");
    let close = format!("</{tag}>");
    while let Some(start) = rest.find(&open) {
        let after = &rest[start + open.len()..];
        let boundary = after.as_bytes().first().copied();
        let is_tag = matches!(boundary, Some(b'>' | b' ' | b'\t' | b'\n' | b'\r' | b'/'));
        if !is_tag {
            rest = &rest[start + open.len()..];
            continue;
        }
        let Some(gt) = after.find('>') else {
            break;
        };
        if after[..gt].ends_with('/') {
            rest = &after[gt + 1..];
            continue;
        }
        let content = &after[gt + 1..];
        let Some(end) = content.find(&close) else {
            break;
        };
        out.push(&content[..end]);
        rest = &content[end + close.len()..];
    }
    out
}

fn snippet(body: &str) -> String {
    let mut out = String::new();
    for ch in body.chars() {
        if ch == '\n' || ch == '\r' {
            continue;
        }
        if out.chars().count() == 180 {
            out.push_str("...");
            break;
        }
        out.push(ch);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const OWNED: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<Error>
  <Code>BucketAlreadyOwnedByYou</Code>
  <Message>Your previous request to create the named bucket succeeded and you already own it.</Message>
  <BucketName>s3wrk-rustfs-bench</BucketName>
</Error>"#;

    const EXISTS: &str = r#"<Error><Code>BucketAlreadyExists</Code><Message>The requested bucket name is not available.</Message></Error>"#;

    #[test]
    fn create_bucket_accepts_200_and_already_owned() {
        assert_eq!(
            classify_create_bucket(200, "").unwrap(),
            BucketEnsure::Created
        );
        assert_eq!(
            classify_create_bucket(200, "<CreateBucketResult></CreateBucketResult>").unwrap(),
            BucketEnsure::Created
        );
        assert_eq!(
            classify_create_bucket(204, "").unwrap(),
            BucketEnsure::Created
        );
        assert_eq!(
            classify_create_bucket(409, OWNED).unwrap(),
            BucketEnsure::AlreadyExists
        );
        assert_eq!(
            classify_create_bucket(409, EXISTS).unwrap(),
            BucketEnsure::AlreadyExists
        );
        assert_eq!(
            classify_create_bucket(409, "BucketAlreadyExists").unwrap(),
            BucketEnsure::AlreadyExists
        );
    }

    #[test]
    fn create_bucket_rejects_other_errors() {
        let invalid = r#"<Error><Code>InvalidBucketName</Code><Message>The specified bucket is not valid.</Message></Error>"#;
        let err = classify_create_bucket(409, invalid).unwrap_err();
        assert!(err.contains("InvalidBucketName"), "{err}");
        assert!(err.contains("not valid"), "{err}");

        // The message mentions an already-exists code, but the Code element
        // is a different failure and must not be treated as success.
        let aborted = r#"<Error><Code>OperationAborted</Code><Message>BucketAlreadyExists race</Message></Error>"#;
        let err = classify_create_bucket(409, aborted).unwrap_err();
        assert!(err.contains("OperationAborted"), "{err}");

        let denied = r#"<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>"#;
        let err = classify_create_bucket(403, denied).unwrap_err();
        assert!(err.contains("HTTP 403"), "{err}");
        assert!(err.contains("AccessDenied"), "{err}");
        assert!(err.contains("Access Denied"), "{err}");

        let err = classify_create_bucket(500, "").unwrap_err();
        assert!(err.contains("HTTP 500"), "{err}");
    }

    #[test]
    fn create_bucket_body_is_empty_only_for_us_east_1() {
        assert!(create_bucket_body("us-east-1").is_empty());
        assert!(create_bucket_body("").is_empty());
        let body = String::from_utf8(create_bucket_body("eu-west-1")).unwrap();
        assert!(
            body.contains("<LocationConstraint>eu-west-1</LocationConstraint>"),
            "{body}"
        );
    }

    #[test]
    fn list_objects_v2_parses_keys_truncation_and_escapes() {
        let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>s3wrk-rustfs-bench</Name>
  <Prefix>s3wrk/1048576/</Prefix>
  <KeyCount>2</KeyCount>
  <MaxKeys>1000</MaxKeys>
  <IsTruncated>true</IsTruncated>
  <Contents>
    <Key>s3wrk/1048576/0000000000000000</Key>
    <LastModified>2026-01-01T00:00:00.000Z</LastModified>
    <Size>1048576</Size>
  </Contents>
  <Contents>
    <Key>s3wrk/1048576/a&amp;b</Key>
    <Size>1048576</Size>
  </Contents>
  <NextContinuationToken>tok&amp;1</NextContinuationToken>
</ListBucketResult>"#;
        let page = parse_list_objects_v2(xml).unwrap();
        assert_eq!(
            page.keys,
            vec![
                "s3wrk/1048576/0000000000000000".to_string(),
                "s3wrk/1048576/a&b".to_string(),
            ]
        );
        assert!(page.truncated);
        assert_eq!(page.continuation_token.as_deref(), Some("tok&1"));

        let empty = r#"<ListBucketResult><IsTruncated>false</IsTruncated><KeyCount>0</KeyCount></ListBucketResult>"#;
        let page = parse_list_objects_v2(empty).unwrap();
        assert!(page.keys.is_empty());
        assert!(!page.truncated);

        let err = parse_list_objects_v2(
            "<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>",
        )
        .unwrap_err();
        assert!(err.contains("NextContinuationToken"), "{err}");
    }

    #[test]
    fn delete_objects_xml_and_response_round_trip() {
        let xml = delete_objects_xml(&["a&b", "c<d"]);
        assert_eq!(
            xml,
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Delete><Object><Key>a&amp;b</Key></Object><Object><Key>c&lt;d</Key></Object><Quiet>false</Quiet></Delete>"
        );
        assert_eq!(
            sigv4::sha256_hex(xml.as_bytes()),
            "4d47d2762942e92eb7180ea9cd2d289886d2cf03b7df15bf2b311b92cf52a64a"
        );
        assert_eq!(
            content_md5_base64(xml.as_bytes()),
            "bl+pTlGNolfZIuQj+ttCDQ=="
        );
        assert_eq!(content_md5_base64(b""), "1B2M2Y8AsgTpgAmY7PhCfg==");

        let response = r#"<?xml version="1.0" encoding="UTF-8"?>
<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Deleted><Key>s3wrk/1048576/0000000000000000</Key></Deleted>
  <Deleted><Key>s3wrk/1048576/a&amp;b</Key></Deleted>
  <Error>
    <Key>s3wrk/1048576/missing</Key>
    <Code>AccessDenied</Code>
    <Message>Access Denied</Message>
  </Error>
</DeleteResult>"#;
        let parsed = parse_delete_objects(response).unwrap();
        assert_eq!(
            parsed.deleted,
            vec![
                "s3wrk/1048576/0000000000000000".to_string(),
                "s3wrk/1048576/a&b".to_string(),
            ]
        );
        assert_eq!(
            parsed.errors,
            vec![DeleteError {
                key: "s3wrk/1048576/missing".into(),
                code: "AccessDenied".into(),
                message: "Access Denied".into(),
            }]
        );

        let keys = vec![
            "s3wrk/1048576/0000000000000000".to_string(),
            "s3wrk/1048576/a&b".to_string(),
            "s3wrk/1048576/missing".to_string(),
            "s3wrk/1048576/omitted".to_string(),
        ];
        let (deleted, retry) = interpret_delete_response(&keys, 200, response).unwrap();
        assert_eq!(deleted, 2);
        assert_eq!(
            retry,
            vec![
                "s3wrk/1048576/missing".to_string(),
                "s3wrk/1048576/omitted".to_string(),
            ]
        );

        let (deleted, retry) = interpret_delete_response(&keys, 200, "").unwrap();
        assert_eq!(deleted, 4);
        assert!(retry.is_empty());

        let err =
            interpret_delete_response(&keys, 200, "<DeleteResult></DeleteResult>").unwrap_err();
        assert!(err.contains("did not list"), "{err}");

        let err = interpret_delete_response(
            &keys,
            400,
            "<Error><Code>MissingContentMD5</Code><Message>Missing Content-MD5</Message></Error>",
        )
        .unwrap_err();
        assert!(err.contains("MissingContentMD5"), "{err}");
        assert!(parse_delete_objects(
            "<Error><Code>MissingContentMD5</Code><Message>Missing Content-MD5</Message></Error>"
        )
        .is_err());
    }

    #[test]
    fn delete_batches_hold_at_most_1000_keys() {
        let keys: Vec<String> = (0..1001).map(|index| format!("k{index}")).collect();
        let batches: Vec<_> = keys.chunks(DELETE_BATCH_MAX).collect();
        assert_eq!(DELETE_BATCH_MAX, 1000);
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].len(), 1000);
        assert_eq!(batches[1].len(), 1);
        assert_eq!(
            delete_objects_xml(batches[0]).matches("<Object>").count(),
            1000
        );
        assert_eq!(bucket_uri("s3wrk-rustfs-bench"), "/s3wrk-rustfs-bench");
    }

    #[test]
    fn written_indices_and_shards_follow_the_index_layout() {
        assert_eq!(dense_prefix_len(&normalize_indices(&[])), Some(0));
        assert_eq!(dense_prefix_len(&normalize_indices(&[0, 1, 2])), Some(3));
        assert_eq!(dense_prefix_len(&normalize_indices(&[2, 0, 1, 1])), Some(3));
        // Holes and a non-zero start are failed attempts, not a delete range.
        assert_eq!(dense_prefix_len(&normalize_indices(&[0, 1, 3])), None);
        assert_eq!(dense_prefix_len(&normalize_indices(&[1, 2, 3])), None);
        assert_eq!(shard_count(0, 2500), 3);
        assert_eq!(shard_count(100, 150), 1);
        assert_eq!(shard_count(1000, 1000), 0);
        assert_eq!(shard_count(0, 130_653_000), 130_653);

        let base = object_prefix("s3wrk", 4096, None);
        let shards = list_shard_prefixes(&base, 0, 2500);
        assert_eq!(shards.len(), shard_count(0, 2500) as usize);
        for index in 0..2500 {
            let key = object_key("s3wrk", 4096, None, index);
            let hits = shards
                .iter()
                .filter(|shard| key.starts_with(shard.as_str()))
                .count();
            assert_eq!(hits, 1, "{key} shards={shards:?}");
        }
        assert_eq!(
            parse_index(&base, &object_key("s3wrk", 4096, None, 42)),
            Some(42)
        );
        assert_eq!(parse_index(&base, "s3wrk/4096/not-an-index"), None);

        let namespaced = object_prefix("s3wrk", 4096, Some("node-a"));
        let other = object_prefix("s3wrk", 4096, Some("node-b"));
        let key = object_key("s3wrk", 4096, Some("node-a"), 42);
        assert_eq!(key, "s3wrk/4096/node-a/0000000000000042");
        assert_eq!(parse_index(&namespaced, &key), Some(42));
        assert_eq!(parse_index(&other, &key), None);
        assert_eq!(parse_index(&base, &key), None);
        assert!(list_shard_prefixes(&namespaced, 0, 1000)
            .iter()
            .all(|shard| shard.starts_with(&namespaced)));
    }

    #[test]
    fn quiet_delete_splits_success_retry_and_permanent_errors() {
        let keys = vec!["ok".to_string(), "flaky".to_string(), "denied".to_string()];
        let body = "<?xml version=\"1.0\"?><DeleteResult>\
            <Error><Key>flaky</Key><Code>InternalError</Code><Message>try again</Message></Error>\
            <Error><Key>denied</Key><Code>AccessDenied</Code><Message>no</Message></Error>\
            </DeleteResult>";
        let split = interpret_quiet_delete(&keys, 200, body).unwrap();
        assert_eq!(split.deleted, 1);
        assert_eq!(split.retry, vec!["flaky".to_string()]);
        assert_eq!(split.permanent.len(), 1);
        assert_eq!(split.permanent[0].code, "AccessDenied");

        let gone = "<DeleteResult><Error><Key>ok</Key><Code>NoSuchKey</Code><Message>missing</Message></Error></DeleteResult>";
        let split = interpret_quiet_delete(&["ok".into()], 200, gone).unwrap();
        assert_eq!(split.deleted, 1);
        assert!(split.retry.is_empty());
        assert!(split.permanent.is_empty());

        let split = interpret_quiet_delete(&keys, 200, "<DeleteResult></DeleteResult>").unwrap();
        assert_eq!(split.deleted, 3);
        assert!(interpret_quiet_delete(&keys, 200, "")
            .unwrap()
            .retry
            .is_empty());
        assert!(matches!(
            interpret_quiet_delete(
                &keys,
                503,
                "<Error><Code>SlowDown</Code><Message>slow</Message></Error>"
            ),
            Err(IoError::Transient(_))
        ));
        assert!(matches!(
            interpret_quiet_delete(
                &keys,
                403,
                "<Error><Code>AccessDenied</Code><Message>no</Message></Error>"
            ),
            Err(IoError::Fatal(_))
        ));
        assert!(delete_objects_body(&["a"], true).contains("<Quiet>true</Quiet>"));
    }

    struct IndexSet {
        prefix: String,
        size: u64,
        client_id: Option<String>,
        base: String,
        present: std::sync::Mutex<std::collections::BTreeSet<u64>>,
    }

    impl CleanupTransport for IndexSet {
        async fn list_page(
            &self,
            _endpoint: usize,
            prefix: &str,
            _token: Option<String>,
            start_after: Option<String>,
            max_keys: u32,
        ) -> Result<ListPage, IoError> {
            let after = start_after
                .as_deref()
                .and_then(|key| parse_index(&self.base, key));
            let present = self.present.lock().unwrap();
            let mut keys = Vec::new();
            for index in present.iter().copied() {
                if after.is_some_and(|after| index <= after) {
                    continue;
                }
                let key = object_key(&self.prefix, self.size, self.client_id.as_deref(), index);
                if !key.starts_with(prefix) {
                    continue;
                }
                keys.push(key);
                if keys.len() == max_keys as usize {
                    break;
                }
            }
            Ok(ListPage {
                keys,
                truncated: false,
                continuation_token: None,
            })
        }

        async fn delete_batch(
            &self,
            _endpoint: usize,
            keys: Vec<String>,
        ) -> Result<QuietSplit, IoError> {
            let mut present = self.present.lock().unwrap();
            for key in &keys {
                if let Some(index) = parse_index(&self.base, key) {
                    present.remove(&index);
                }
            }
            Ok(QuietSplit {
                deleted: keys.len() as u64,
                retry: Vec::new(),
                permanent: Vec::new(),
            })
        }
    }

    #[tokio::test]
    async fn probe_finds_the_highest_numeric_index() {
        let prefix = "s3wrk";
        let size = 4096u64;
        let base = object_prefix(prefix, size, None);
        let dense = IndexSet {
            prefix: prefix.into(),
            size,
            client_id: None,
            base: base.clone(),
            present: std::sync::Mutex::new((0..2500).collect()),
        };
        assert_eq!(
            highest_index(&dense, &base, prefix, None, size)
                .await
                .unwrap(),
            2500
        );

        let sparse = IndexSet {
            prefix: prefix.into(),
            size,
            client_id: None,
            base: base.clone(),
            present: std::sync::Mutex::new([5u64, 100, 1000].into_iter().collect()),
        };
        assert_eq!(
            highest_index(&sparse, &base, prefix, None, size)
                .await
                .unwrap(),
            1001
        );

        let empty = IndexSet {
            prefix: prefix.into(),
            size,
            client_id: None,
            base: base.clone(),
            present: std::sync::Mutex::new(std::collections::BTreeSet::new()),
        };
        assert_eq!(
            highest_index(&empty, &base, prefix, None, size)
                .await
                .unwrap(),
            0
        );
    }

    struct PageFeed {
        pages: std::sync::Mutex<std::collections::VecDeque<ListPage>>,
        deleted: std::sync::Mutex<Vec<String>>,
        in_flight: AtomicUsize,
        max_in_flight: AtomicUsize,
        delay_ms: u64,
    }

    impl CleanupTransport for PageFeed {
        async fn list_page(
            &self,
            _endpoint: usize,
            _prefix: &str,
            _token: Option<String>,
            _start_after: Option<String>,
            _max_keys: u32,
        ) -> Result<ListPage, IoError> {
            let page = self.pages.lock().unwrap().pop_front().unwrap_or(ListPage {
                keys: Vec::new(),
                truncated: false,
                continuation_token: None,
            });
            Ok(page)
        }

        async fn delete_batch(
            &self,
            _endpoint: usize,
            keys: Vec<String>,
        ) -> Result<QuietSplit, IoError> {
            let now = self.in_flight.fetch_add(1, Ordering::Relaxed) + 1;
            self.max_in_flight.fetch_max(now, Ordering::Relaxed);
            if self.delay_ms > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(self.delay_ms)).await;
            }
            let outcome = if keys.iter().any(|key| key == "denied") {
                self.deleted
                    .lock()
                    .unwrap()
                    .extend(keys.iter().filter(|key| key.as_str() == "ok").cloned());
                QuietSplit {
                    deleted: keys.iter().filter(|key| key.as_str() == "ok").count() as u64,
                    retry: keys
                        .iter()
                        .filter(|key| key.as_str() == "flaky")
                        .cloned()
                        .collect(),
                    permanent: vec![DeleteError {
                        key: "denied".into(),
                        code: "AccessDenied".into(),
                        message: "no".into(),
                    }],
                }
            } else {
                self.deleted.lock().unwrap().extend(keys.iter().cloned());
                QuietSplit {
                    deleted: keys.len() as u64,
                    retry: Vec::new(),
                    permanent: Vec::new(),
                }
            };
            self.in_flight.fetch_sub(1, Ordering::Relaxed);
            Ok(outcome)
        }
    }

    fn indexed_page(start: u64, len: u64, token: Option<&str>) -> ListPage {
        ListPage {
            keys: (start..start + len)
                .map(|index| format!("k{index:04}"))
                .collect(),
            truncated: token.is_some(),
            continuation_token: token.map(str::to_string),
        }
    }

    #[tokio::test]
    async fn pipeline_lists_every_page_and_deletes_concurrently() {
        let mut pages = std::collections::VecDeque::new();
        for page in 0..8 {
            let token = if page == 7 {
                None
            } else {
                Some(format!("{page}"))
            };
            pages.push_back(indexed_page(page * 10, 10, token.as_deref()));
        }
        let feed = Arc::new(PageFeed {
            pages: std::sync::Mutex::new(pages),
            deleted: std::sync::Mutex::new(Vec::new()),
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
            delay_ms: 30,
        });
        let report = run_pipeline(
            Arc::clone(&feed),
            3,
            4,
            vec!["s3wrk/4096/".into()],
            no_direct(),
            "s3wrk",
            None,
            4096,
        )
        .await;
        assert_eq!(report.deleted, 80);
        assert_eq!(report.failed, 0);
        assert!(feed.pages.lock().unwrap().is_empty());
        let max = feed.max_in_flight.load(Ordering::Relaxed);
        assert!(max > 1, "deletes did not overlap, max in flight {max}");
        assert!(
            max <= 4,
            "cleanup concurrency exceeded, max in flight {max}"
        );
        assert_eq!(feed.deleted.lock().unwrap().len(), 80);
    }

    #[tokio::test]
    async fn pipeline_retries_transient_keys_and_reports_permanent_errors() {
        let mut pages = std::collections::VecDeque::new();
        pages.push_back(ListPage {
            keys: vec!["ok".into(), "flaky".into(), "denied".into()],
            truncated: false,
            continuation_token: None,
        });
        let feed = Arc::new(PageFeed {
            pages: std::sync::Mutex::new(pages),
            deleted: std::sync::Mutex::new(Vec::new()),
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
            delay_ms: 0,
        });
        let report = run_pipeline(
            Arc::clone(&feed),
            2,
            2,
            vec!["s3wrk/4096/".into()],
            no_direct(),
            "s3wrk",
            None,
            4096,
        )
        .await;
        assert_eq!(report.deleted, 2);
        assert_eq!(report.failed, 1);
        assert_eq!(report.errors.len(), 1);
        assert_eq!(report.errors[0].key, "denied");
        assert_eq!(report.errors[0].code, "AccessDenied");
        let deleted = feed.deleted.lock().unwrap().clone();
        assert!(deleted.iter().any(|key| key == "ok"));
        assert!(deleted.iter().any(|key| key == "flaky"));
        assert!(!deleted.iter().any(|key| key == "denied"));
    }

    /// In-memory bucket. Panics if cleanup tries to delete more keys than the
    /// objects that were actually stored — that is the multi-hour 503 failure.
    struct Store {
        prefix: String,
        size: u64,
        client_id: Option<String>,
        base: String,
        present: std::sync::Mutex<std::collections::BTreeSet<u64>>,
        requested: std::sync::Mutex<Vec<u64>>,
        lists: AtomicUsize,
        requested_count: AtomicU64,
        max_deletes: u64,
    }

    impl CleanupTransport for Store {
        async fn list_page(
            &self,
            _endpoint: usize,
            prefix: &str,
            token: Option<String>,
            start_after: Option<String>,
            max_keys: u32,
        ) -> Result<ListPage, IoError> {
            self.lists.fetch_add(1, Ordering::Relaxed);
            let after = token.as_deref().or(start_after.as_deref());
            let after_index = after.and_then(|key| parse_index(&self.base, key));
            let present = self.present.lock().unwrap();
            let mut keys = Vec::new();
            let mut more = false;
            for index in present.iter().copied() {
                if after_index.is_some_and(|after| index <= after) {
                    continue;
                }
                let key = object_key(&self.prefix, self.size, self.client_id.as_deref(), index);
                if !key.starts_with(prefix) {
                    continue;
                }
                if keys.len() == max_keys as usize {
                    more = true;
                    break;
                }
                keys.push(key);
            }
            let continuation = if more { keys.last().cloned() } else { None };
            Ok(ListPage {
                keys,
                truncated: more,
                continuation_token: continuation,
            })
        }

        async fn delete_batch(
            &self,
            _endpoint: usize,
            keys: Vec<String>,
        ) -> Result<QuietSplit, IoError> {
            let added = keys.len() as u64;
            let total = self.requested_count.fetch_add(added, Ordering::Relaxed) + added;
            if total > self.max_deletes {
                panic!(
                    "cleanup requested {total} deletes (max {}); first key {}",
                    self.max_deletes,
                    keys.first().map(String::as_str).unwrap_or("")
                );
            }
            let mut present = self.present.lock().unwrap();
            let mut requested = self.requested.lock().unwrap();
            for key in &keys {
                let Some(index) = parse_index(&self.base, key) else {
                    panic!("cleanup deleted a non-index key {key}");
                };
                present.remove(&index);
                requested.push(index);
            }
            Ok(QuietSplit {
                deleted: keys.len() as u64,
                retry: Vec::new(),
                permanent: Vec::new(),
            })
        }
    }

    fn store_of(indices: impl IntoIterator<Item = u64>, max_deletes: u64) -> Arc<Store> {
        store_with(indices, max_deletes, None)
    }

    fn store_with(
        indices: impl IntoIterator<Item = u64>,
        max_deletes: u64,
        client_id: Option<String>,
    ) -> Arc<Store> {
        let prefix = "s3wrk".to_string();
        let size = 4096u64;
        Arc::new(Store {
            base: object_prefix(&prefix, size, client_id.as_deref()),
            prefix,
            size,
            client_id,
            present: std::sync::Mutex::new(indices.into_iter().collect()),
            requested: std::sync::Mutex::new(Vec::new()),
            lists: AtomicUsize::new(0),
            requested_count: AtomicU64::new(0),
            max_deletes,
        })
    }

    fn cleanup_job(store: Arc<Store>) -> CleanupJob<Store> {
        let client_id = store.client_id.clone();
        let base = store.base.clone();
        CleanupJob {
            http: store,
            endpoints: 2,
            concurrency: 4,
            bucket: "bench".into(),
            prefix: "s3wrk".into(),
            client_id,
            object_size: 4096,
            base,
        }
    }

    async fn assert_cleaned(present: Vec<u64>, created: &[u64], max_deletes: u64) {
        let store = store_of(present.iter().copied(), max_deletes);
        let report = cleanup_job(Arc::clone(&store))
            .run(created)
            .await
            .unwrap_or_else(|err| panic!("cleanup failed: {err}"));
        assert_eq!(report.failed, 0, "errors={:?}", report.errors);
        let mut requested = store.requested.lock().unwrap().clone();
        requested.sort_unstable();
        let mut expect = present;
        expect.sort_unstable();
        assert_eq!(
            requested, expect,
            "cleanup deleted a different set than the objects that existed"
        );
        assert!(
            store.present.lock().unwrap().is_empty(),
            "objects left behind"
        );
        let lists = store.lists.load(Ordering::Relaxed);
        assert!(
            lists < 80,
            "listing fanned out across the index span ({lists} ListObjects calls)"
        );
    }

    #[tokio::test]
    async fn cleanup_deletes_only_written_keys_when_most_indices_were_never_created() {
        // Same shape as a put that survives a 503 storm: five objects, one of
        // them at a huge index. Walking `0..attempted` would be ~130k batches.
        let written = [7u64, 100, 2_500, 8_000, 130_652_900];
        assert_cleaned(written.to_vec(), &written, 16).await;
    }

    #[tokio::test]
    async fn cleanup_still_removes_leftovers_in_the_holes_between_writes() {
        let written = [0u64, 2, 4];
        let present = vec![0, 1, 2, 3, 4];
        assert_cleaned(present, &written, 16).await;
    }

    #[tokio::test]
    async fn cleanup_lists_a_preexisting_high_index_without_inventing_keys() {
        // Nothing was written this run. One older object sits at a high index.
        let present = vec![5u64, 130_652_900];
        assert_cleaned(present, &[], 8).await;
    }

    #[tokio::test]
    async fn cleanup_shards_a_dense_prefix_above_the_keys_just_written() {
        let written: Vec<u64> = (0..100).collect();
        let present: Vec<u64> = (0..2500).collect();
        assert_cleaned(present, &written, 2600).await;
    }

    #[tokio::test]
    async fn cleanup_stays_inside_one_client_namespace() {
        let id = Some("node-a".to_string());
        let store = store_with([0u64, 1, 2], 8, id);
        let report = cleanup_job(Arc::clone(&store))
            .run(&[0, 1, 2])
            .await
            .unwrap();
        assert_eq!(report.failed, 0, "{:?}", report.errors);
        assert!(store.present.lock().unwrap().is_empty());
        assert!(store.base.contains("/node-a/"));
        // A legacy key is not an index of this namespace, so a delete aimed
        // at the old layout would panic inside delete_batch.
        assert_eq!(
            parse_index(&store.base, &object_key("s3wrk", 4096, None, 0)),
            None
        );
    }
}
