//! S3 control plane: CreateBucket, ListObjectsV2, and DeleteObjects.
//!
//! These are ordinary signed HTTP calls. They do not carry NIXL headers, and
//! they run outside the measured RDMA interval.

use crate::cli::{object_prefix, Endpoint, Invocation};
use crate::sigv4::{self, SignInput};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use md5::{Digest, Md5};
use std::collections::HashSet;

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CleanupReport {
    pub deleted: u64,
    pub failed: u64,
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
    let mut body = String::from(r#"<?xml version="1.0" encoding="UTF-8"?><Delete>"#);
    for key in keys {
        body.push_str("<Object><Key>");
        body.push_str(&xml_escape(key.as_ref()));
        body.push_str("</Key></Object>");
    }
    body.push_str("<Quiet>false</Quiet></Delete>");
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

/// List `{prefix}/{size}/` and delete every key, in batches of 1000.
pub async fn clear_run(
    client: &reqwest::Client,
    invocation: &Invocation,
) -> Result<CleanupReport, String> {
    let endpoint = invocation.endpoints.first().ok_or("no host for cleanup")?;
    let prefix = object_prefix(&invocation.prefix, invocation.object_size);
    let mut continuation: Option<String> = None;
    let mut deleted = 0u64;
    let mut failed = 0u64;
    let mut logged = 0usize;
    loop {
        let page = list_page(
            client,
            endpoint,
            invocation,
            &prefix,
            continuation.as_deref(),
        )
        .await?;
        if page.keys.is_empty() {
            if page.truncated {
                return Err(format!(
                    "list {}/{} was truncated but returned no keys",
                    invocation.bucket, prefix
                ));
            }
            break;
        }
        for batch in page.keys.chunks(DELETE_BATCH_MAX) {
            let retry = match delete_batch(client, endpoint, invocation, batch).await {
                Ok((n, retry)) => {
                    deleted += n;
                    retry
                }
                Err(err) => {
                    note_failure(&mut logged, &prefix, &err);
                    batch.to_vec()
                }
            };
            for key in &retry {
                match delete_one(client, endpoint, invocation, key).await {
                    Ok(()) => deleted += 1,
                    Err(err) => {
                        failed += 1;
                        note_failure(&mut logged, key, &err);
                    }
                }
            }
        }
        if !page.truncated {
            break;
        }
        let next = page.continuation_token.clone().ok_or_else(|| {
            format!(
                "list {}/{} was truncated without NextContinuationToken",
                invocation.bucket, prefix
            )
        })?;
        if continuation.as_deref() == Some(next.as_str()) {
            return Err(format!(
                "list {}/{} continuation token did not advance",
                invocation.bucket, prefix
            ));
        }
        continuation = Some(next);
    }
    Ok(CleanupReport { deleted, failed })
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

async fn list_page(
    client: &reqwest::Client,
    endpoint: &Endpoint,
    invocation: &Invocation,
    prefix: &str,
    token: Option<&str>,
) -> Result<ListPage, String> {
    let max_keys = DELETE_BATCH_MAX.to_string();
    let mut owned = vec![
        ("list-type".to_string(), "2".to_string()),
        ("max-keys".to_string(), max_keys),
        ("prefix".to_string(), prefix.to_string()),
    ];
    if let Some(token) = token {
        owned.push(("continuation-token".to_string(), token.to_string()));
    }
    let query: Vec<(&str, &str)> = owned
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_str()))
        .collect();
    let uri = bucket_uri(&invocation.bucket);
    let response = send_signed(client, endpoint, invocation, "GET", &uri, &query, b"", &[]).await?;
    if response.status != 200 {
        return Err(format!(
            "list {}/{} on {}: {}",
            invocation.bucket,
            prefix,
            endpoint.origin(),
            s3_error_summary(response.status, &response.body)
        ));
    }
    parse_list_objects_v2(&response.body)
        .map_err(|err| format!("list {}/{}: {err}", invocation.bucket, prefix))
}

async fn delete_batch(
    client: &reqwest::Client,
    endpoint: &Endpoint,
    invocation: &Invocation,
    keys: &[String],
) -> Result<(u64, Vec<String>), String> {
    let xml = delete_objects_xml(keys);
    let body = xml.into_bytes();
    let headers = vec![
        ("content-length".to_string(), body.len().to_string()),
        ("content-md5".to_string(), content_md5_base64(&body)),
        ("content-type".to_string(), "application/xml".to_string()),
    ];
    let query = [("delete", "")];
    let uri = bucket_uri(&invocation.bucket);
    let response = send_signed(
        client, endpoint, invocation, "POST", &uri, &query, &body, &headers,
    )
    .await?;
    interpret_delete_response(keys, response.status, &response.body)
}

async fn delete_one(
    client: &reqwest::Client,
    endpoint: &Endpoint,
    invocation: &Invocation,
    key: &str,
) -> Result<(), String> {
    let uri = sigv4::object_uri(&invocation.bucket, key);
    let response = send_signed(client, endpoint, invocation, "DELETE", &uri, &[], b"", &[]).await?;
    if (200..300).contains(&response.status) || response.status == 404 {
        Ok(())
    } else {
        Err(s3_error_summary(response.status, &response.body))
    }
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

fn note_failure(logged: &mut usize, key: &str, err: &str) {
    if *logged < 8 {
        eprintln!("s3wrk: delete {key}: {err}");
        *logged += 1;
    } else if *logged == 8 {
        eprintln!("s3wrk: further delete errors omitted");
        *logged += 1;
    }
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
}
