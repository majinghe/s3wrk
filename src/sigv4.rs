//! AWS Signature Version 4 for path-style S3 requests.
//!
//! The payload hash is `UNSIGNED-PAYLOAD`. The HTTP body of a data request
//! is empty; the bytes move through the registered NIXL buffer, so they are
//! not part of the signature.

use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

const PAYLOAD_HASH: &str = "UNSIGNED-PAYLOAD";
type HmacSha256 = Hmac<Sha256>;

pub struct SignInput<'a> {
    pub method: &'a str,
    pub canonical_uri: &'a str,
    /// Raw query parameters. Names and values are encoded and sorted.
    /// An empty slice is the data path (no query string).
    pub query: &'a [(&'a str, &'a str)],
    pub host: &'a str,
    pub region: &'a str,
    pub access_key: &'a str,
    pub secret_key: &'a str,
    /// Headers other than `host`, `x-amz-date`, and `x-amz-content-sha256`.
    /// Names are lowercased. Every one of them is signed.
    pub headers: &'a [(&'a str, &'a str)],
    pub now: SystemTime,
    /// Hex SHA-256 of the body. `None` signs `UNSIGNED-PAYLOAD`, which is
    /// what the RDMA data path uses because the bytes are not in the body.
    pub payload_hash: Option<&'a str>,
}

pub struct Signature {
    pub authorization: String,
    pub amz_date: String,
    pub payload_hash: String,
    pub canonical_request: String,
}

/// Reusable SigV4 signer for hot-path workers.
///
/// Caches the formatted UTC timestamp within the same second and caches the
/// derived signing key (`HMAC^4`) across the entire UTC day, eliminating
/// per-request key derivation on high-IOPS workloads.
pub struct Signer {
    access_key: String,
    secret_key: String,
    region: String,
    cached_sec: Option<u64>,
    amz_date: String,
    date_stamp: String,
    scope: String,
    signing_key: [u8; 32],
}

impl Signer {
    pub fn new(access_key: &str, secret_key: &str, region: &str) -> Self {
        Self {
            access_key: access_key.to_string(),
            secret_key: secret_key.to_string(),
            region: region.to_string(),
            cached_sec: None,
            amz_date: String::new(),
            date_stamp: String::new(),
            scope: String::new(),
            signing_key: [0u8; 32],
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn sign(
        &mut self,
        method: &str,
        canonical_uri: &str,
        query: &[(&str, &str)],
        host: &str,
        headers: &[(&str, &str)],
        now: SystemTime,
        payload_hash: Option<&str>,
    ) -> Result<Signature, String> {
        let secs = now
            .duration_since(UNIX_EPOCH)
            .map_err(|_| "system clock is before the Unix epoch".to_string())?
            .as_secs();
        if self.cached_sec != Some(secs) {
            let (year, month, day, hour, minute, second) = civil_utc(secs);
            let new_date = format!("{year:04}{month:02}{day:02}");
            if new_date != self.date_stamp {
                self.signing_key = derive_key(&self.secret_key, &new_date, &self.region);
                self.scope = format!("{new_date}/{}/s3/aws4_request", self.region);
                self.date_stamp = new_date;
            }
            self.amz_date = format!("{}T{hour:02}{minute:02}{second:02}Z", self.date_stamp);
            self.cached_sec = Some(secs);
        }
        sign_with_key(
            method,
            canonical_uri,
            query,
            host,
            &self.access_key,
            &self.amz_date,
            &self.scope,
            &self.signing_key,
            headers,
            payload_hash,
        )
    }
}

pub fn sign(input: &SignInput<'_>) -> Result<Signature, String> {
    let (amz_date, date_stamp) = amz_timestamps(input.now)?;
    let scope = format!("{date_stamp}/{}/s3/aws4_request", input.region);
    let signing_key = derive_key(input.secret_key, &date_stamp, input.region);
    sign_with_key(
        input.method,
        input.canonical_uri,
        input.query,
        input.host,
        input.access_key,
        &amz_date,
        &scope,
        &signing_key,
        input.headers,
        input.payload_hash,
    )
}

#[allow(clippy::too_many_arguments)]
fn sign_with_key(
    method: &str,
    canonical_uri: &str,
    query: &[(&str, &str)],
    host: &str,
    access_key: &str,
    amz_date: &str,
    scope: &str,
    signing_key: &[u8; 32],
    extra_headers: &[(&str, &str)],
    payload_hash: Option<&str>,
) -> Result<Signature, String> {
    let payload_hash = payload_hash.unwrap_or(PAYLOAD_HASH);
    let mut headers: BTreeMap<String, &str> = BTreeMap::new();
    headers.insert("host".to_string(), host);
    headers.insert("x-amz-content-sha256".to_string(), payload_hash);
    headers.insert("x-amz-date".to_string(), amz_date);
    for (name, value) in extra_headers {
        let name = name.to_ascii_lowercase();
        if name.is_empty() || value.contains('\n') || value.contains('\r') {
            return Err(format!("header {name:?} cannot be signed"));
        }
        headers.insert(name, value.trim());
    }

    let mut signed_headers = String::with_capacity(headers.len() * 16);
    let mut canonical_headers = String::with_capacity(headers.len() * 32);
    for (idx, (name, value)) in headers.iter().enumerate() {
        if idx > 0 {
            signed_headers.push(';');
        }
        signed_headers.push_str(name);
        canonical_headers.push_str(name);
        canonical_headers.push(':');
        canonical_headers.push_str(value);
        canonical_headers.push('\n');
    }

    let query = canonical_query(query);
    let canonical_request = format!(
        "{method}\n{canonical_uri}\n{query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    );
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        hex_encode(&sha256(canonical_request.as_bytes()))
    );
    let signature = hex_encode(&hmac_sha256(signing_key, string_to_sign.as_bytes()));
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={signed_headers}, Signature={signature}"
    );
    Ok(Signature {
        authorization,
        amz_date: amz_date.to_string(),
        payload_hash: payload_hash.to_string(),
        canonical_request,
    })
}

/// Percent-encode a query component. `/` is encoded; the path encoder leaves it.
pub fn uri_encode(input: &str) -> String {
    let mut out = String::new();
    for b in input.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// AWS canonical query string. Parameters are encoded, then sorted.
/// An empty value still keeps the `=`, so `delete` becomes `delete=`.
pub fn canonical_query(params: &[(&str, &str)]) -> String {
    let mut pairs: Vec<(String, String)> = params
        .iter()
        .map(|(name, value)| (uri_encode(name), uri_encode(value)))
        .collect();
    pairs.sort();
    pairs
        .into_iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect::<Vec<_>>()
        .join("&")
}

pub fn sha256_hex(data: &[u8]) -> String {
    hex_encode(&sha256(data))
}

/// Encode a path, leaving `/` so key prefixes stay path segments.
pub fn encode_path(path: &str) -> String {
    let mut out = String::new();
    for b in path.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => {
                out.push(b as char);
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

pub fn object_uri(bucket: &str, key: &str) -> String {
    let mut uri = String::from("/");
    uri.push_str(&encode_path(bucket).replace('/', "%2F"));
    uri.push('/');
    let mut first = true;
    for segment in key.split('/') {
        if !first {
            uri.push('/');
        }
        first = false;
        uri.push_str(&encode_path(segment).replace('/', "%2F"));
    }
    uri
}

fn derive_key(secret: &str, date: &str, region: &str) -> [u8; 32] {
    let k_date = hmac_sha256(format!("AWS4{secret}").as_bytes(), date.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"s3");
    hmac_sha256(&k_service, b"aws4_request")
}

fn sha256(data: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hasher.finalize().into()
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC-SHA256 accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().into()
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0xf) as usize] as char);
    }
    out
}

pub fn amz_timestamps(now: SystemTime) -> Result<(String, String), String> {
    let secs = now
        .duration_since(UNIX_EPOCH)
        .map_err(|_| "system clock is before the Unix epoch".to_string())?
        .as_secs();
    let (year, month, day, hour, minute, second) = civil_utc(secs);
    let date = format!("{year:04}{month:02}{day:02}");
    let amz = format!("{date}T{hour:02}{minute:02}{second:02}Z");
    Ok((amz, date))
}

/// Howard Hinnant's civil_from_days, UTC.
fn civil_utc(secs: u64) -> (i32, u32, u32, u32, u32, u32) {
    let days = (secs / 86_400) as i64;
    let tod = (secs % 86_400) as u32;
    let hour = tod / 3600;
    let minute = (tod % 3600) / 60;
    let second = tod % 60;
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { y + 1 } else { y };
    (year as i32, month as u32, day as u32, hour, minute, second)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn utc_timestamps_match_known_instants() {
        assert_eq!(
            amz_timestamps(UNIX_EPOCH).unwrap(),
            ("19700101T000000Z".into(), "19700101".into())
        );
        let later = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        assert_eq!(
            amz_timestamps(later).unwrap(),
            ("20231114T221320Z".into(), "20231114".into())
        );
    }

    #[test]
    fn unsigned_payload_signs_nixl_headers() {
        let when = UNIX_EPOCH + Duration::from_secs(1_369_353_600);
        let headers = [
            ("content-length", "0"),
            ("x-rustfs-nixl-agent", "s3wrk-test"),
            ("x-rustfs-nixl-buffer", "dram:0:4096:1048576"),
            ("x-rustfs-nixl-metadata", "AQID"),
        ];
        let signed = sign(&SignInput {
            method: "PUT",
            canonical_uri: "/bucket/key",
            query: &[],
            host: "10.0.0.1:9000",
            region: "us-east-1",
            access_key: "rustfsadmin",
            secret_key: "rustfsadmin",
            headers: &headers,
            now: when,
            payload_hash: None,
        })
        .unwrap();
        assert_eq!(signed.payload_hash, "UNSIGNED-PAYLOAD");
        assert!(signed.canonical_request.contains("UNSIGNED-PAYLOAD"));
        assert!(signed
            .canonical_request
            .contains("x-rustfs-nixl-buffer:dram:0:4096:1048576\n"));
        assert!(signed.canonical_request.starts_with("PUT\n/bucket/key\n\n"));
        assert_eq!(
            signed.authorization,
            "AWS4-HMAC-SHA256 Credential=rustfsadmin/20130524/us-east-1/s3/aws4_request, \
             SignedHeaders=content-length;host;x-amz-content-sha256;x-amz-date;\
             x-rustfs-nixl-agent;x-rustfs-nixl-buffer;x-rustfs-nixl-metadata, \
             Signature=01606d7dfc2f35651ceb36dc0d0bd4c4f5249d69446fc85f48f9dd0643a78802"
        );
    }

    #[test]
    fn unsigned_payload_signs_cuobject_token() {
        let when = UNIX_EPOCH + Duration::from_secs(1_369_353_600);
        let headers = [
            ("content-length", "0"),
            ("user-agent", "s3wrk"),
            ("x-amz-rdma-token", "aa:10:bb:1:2:0"),
        ];
        let signed = sign(&SignInput {
            method: "PUT",
            canonical_uri: "/bucket/key",
            query: &[],
            host: "10.0.0.1:9000",
            region: "us-east-1",
            access_key: "rustfsadmin",
            secret_key: "rustfsadmin",
            headers: &headers,
            now: when,
            payload_hash: None,
        })
        .unwrap();
        assert_eq!(signed.payload_hash, "UNSIGNED-PAYLOAD");
        assert!(signed
            .canonical_request
            .contains("x-amz-rdma-token:aa:10:bb:1:2:0\n"));
        assert!(signed.authorization.contains("x-amz-rdma-token"));
        assert!(!signed.authorization.contains("x-rustfs-nixl"));
    }

    #[test]
    fn object_uri_preserves_key_slashes_and_encodes_spaces() {
        assert_eq!(
            object_uri("bench", "s3wrk/4194304/0000000000000001"),
            "/bench/s3wrk/4194304/0000000000000001"
        );
        assert_eq!(object_uri("a b", "k y"), "/a%20b/k%20y");
    }

    #[test]
    fn canonical_query_sorts_and_encodes_slashes() {
        assert_eq!(canonical_query(&[]), "");
        assert_eq!(canonical_query(&[("delete", "")]), "delete=");
        assert_eq!(
            canonical_query(&[
                ("prefix", "s3wrk/4194304/"),
                ("list-type", "2"),
                ("max-keys", "1000"),
            ]),
            "list-type=2&max-keys=1000&prefix=s3wrk%2F4194304%2F"
        );
        assert_eq!(uri_encode("a b/c"), "a%20b%2Fc");
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }

    #[test]
    fn control_plane_signs_the_query_and_the_body_hash() {
        let when = UNIX_EPOCH + Duration::from_secs(1_369_353_600);
        let hash = sha256_hex(b"");
        let signed = sign(&SignInput {
            method: "GET",
            canonical_uri: "/s3wrk-rustfs-bench",
            query: &[
                ("list-type", "2"),
                ("max-keys", "1000"),
                ("prefix", "s3wrk/1048576/"),
            ],
            host: "10.0.0.1:9000",
            region: "us-east-1",
            access_key: "rustfsadmin",
            secret_key: "rustfsadmin",
            headers: &[],
            now: when,
            payload_hash: Some(&hash),
        })
        .unwrap();
        assert!(signed.canonical_request.starts_with(
            "GET\n/s3wrk-rustfs-bench\nlist-type=2&max-keys=1000&prefix=s3wrk%2F1048576%2F\n"
        ));
        assert!(signed
            .canonical_request
            .contains(&format!("x-amz-content-sha256:{hash}\n")));
        assert!(signed.canonical_request.ends_with(&hash));
        assert_eq!(signed.payload_hash, hash);
        assert_ne!(signed.payload_hash, "UNSIGNED-PAYLOAD");
        assert!(signed
            .authorization
            .contains("SignedHeaders=host;x-amz-content-sha256;x-amz-date"));
    }

    #[test]
    fn cached_signer_matches_oneshot_across_seconds_and_days() {
        let mut signer = Signer::new("rustfsadmin", "rustfsadmin", "us-east-1");
        let headers = [
            ("user-agent", "s3wrk"),
            ("x-rustfs-nixl-agent", "s3wrk-test"),
            ("x-rustfs-nixl-buffer", "dram:0:4096:1048576"),
            ("x-rustfs-nixl-metadata", "AQID"),
            ("content-length", "0"),
        ];
        // Same second (cache hit), next second (key cache hit), next UTC day (key refresh).
        let timestamps = [
            UNIX_EPOCH + Duration::from_secs(1_700_000_000),
            UNIX_EPOCH + Duration::from_secs(1_700_000_000) + Duration::from_millis(250),
            UNIX_EPOCH + Duration::from_secs(1_700_000_001),
            UNIX_EPOCH + Duration::from_secs(1_700_000_000 + 86_400),
        ];
        for (i, when) in timestamps.into_iter().enumerate() {
            let uri = format!("/bucket/s3wrk/4096/{i:016}");
            let cached = signer
                .sign("PUT", &uri, &[], "10.0.0.1:9000", &headers, when, None)
                .unwrap();
            let oneshot = sign(&SignInput {
                method: "PUT",
                canonical_uri: &uri,
                query: &[],
                host: "10.0.0.1:9000",
                region: "us-east-1",
                access_key: "rustfsadmin",
                secret_key: "rustfsadmin",
                headers: &headers,
                now: when,
                payload_hash: None,
            })
            .unwrap();
            assert_eq!(cached.authorization, oneshot.authorization);
            assert_eq!(cached.amz_date, oneshot.amz_date);
            assert_eq!(cached.payload_hash, oneshot.payload_hash);
            assert_eq!(cached.canonical_request, oneshot.canonical_request);
        }
    }
}
