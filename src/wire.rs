//! RustFS S3-over-NIXL request headers and the RDMA receipt.
//!
//! A 2xx response that omits `x-amz-rdma-reply` is the server's silent HTTP
//! fallback: GET returns the object in the body, and an empty-body PUT stores
//! zero bytes. Both are failures here. There is no HTTP retry.

use http::{HeaderMap, HeaderValue};

pub const NIXL_AGENT_HEADER: &str = "x-rustfs-nixl-agent";
pub const NIXL_METADATA_HEADER: &str = "x-rustfs-nixl-metadata";
pub const NIXL_BUFFER_HEADER: &str = "x-rustfs-nixl-buffer";
pub const CUOBJECT_TOKEN_HEADER: &str = "x-amz-rdma-token";
pub const RDMA_REPLY_HEADER: &str = "x-amz-rdma-reply";
pub const RDMA_BYTES_TRANSFERRED_HEADER: &str = "x-amz-rdma-bytes-transferred";
pub const UNSIGNED_PAYLOAD: &str = "UNSIGNED-PAYLOAD";

/// Host-memory descriptor. Device 0 is DRAM; length must be positive.
pub fn dram_buffer(addr: u64, len: u64) -> Result<String, String> {
    if len == 0 {
        return Err(
            "RDMA buffer length must be positive; a zero-length descriptor is malformed".into(),
        );
    }
    Ok(format!("dram:0:{addr}:{len}"))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// `x-amz-rdma-reply` matched the HTTP status and the byte count matched.
    Success { bytes: u64 },
    /// HTTP transport moved the object. This is not an RDMA receipt.
    Http { bytes: u64 },
    /// The receipt header was absent. Not a successful transfer.
    MissingReply { status: u16, body_len: u64 },
    /// The header was present (or duplicated) but the transfer is not usable.
    Rejected {
        status: u16,
        had_receipt: bool,
        reason: String,
    },
    /// The transfer completed, then `--verify` rejected the object bytes.
    /// Counted separately from a transport failure. `had_receipt` is true
    /// only when the RDMA reply itself was valid.
    VerifyMismatch { had_receipt: bool },
}

impl Outcome {
    pub fn is_success(&self) -> bool {
        matches!(self, Self::Success { .. } | Self::Http { .. })
    }

    pub fn had_receipt(&self) -> bool {
        match self {
            Self::Success { .. } => true,
            Self::Http { .. } | Self::MissingReply { .. } => false,
            Self::Rejected { had_receipt, .. } | Self::VerifyMismatch { had_receipt } => {
                *had_receipt
            }
        }
    }

    pub fn is_verify_mismatch(&self) -> bool {
        matches!(self, Self::VerifyMismatch { .. })
    }

    pub fn is_missing_reply(&self) -> bool {
        matches!(self, Self::MissingReply { .. })
    }

    pub fn is_2xx_missing_reply(&self) -> bool {
        matches!(self, Self::MissingReply { status, .. } if (200..300).contains(status))
    }
}

/// Classify one finished HTTP response. `body_len` is the body actually read.
pub fn classify(
    status: u16,
    headers: &HeaderMap,
    body_len: u64,
    expected_status: u16,
    expected_bytes: u64,
) -> Outcome {
    let reply = match single(headers, RDMA_REPLY_HEADER) {
        Ok(Some(value)) => value,
        Ok(None) => {
            return Outcome::MissingReply { status, body_len };
        }
        Err(reason) => {
            return Outcome::Rejected {
                status,
                had_receipt: true,
                reason,
            };
        }
    };

    if status != expected_status || reply != expected_status.to_string() {
        return Outcome::Rejected {
            status,
            had_receipt: true,
            reason: format!(
                "{RDMA_REPLY_HEADER}={reply} with HTTP {status}, expected {expected_status}"
            ),
        };
    }

    let moved = match single(headers, RDMA_BYTES_TRANSFERRED_HEADER) {
        Ok(Some(value)) => match value.parse::<u64>() {
            Ok(n) => n,
            Err(_) => {
                return Outcome::Rejected {
                    status,
                    had_receipt: true,
                    reason: format!("{RDMA_BYTES_TRANSFERRED_HEADER} is not an integer"),
                };
            }
        },
        Ok(None) => 0,
        Err(reason) => {
            return Outcome::Rejected {
                status,
                had_receipt: true,
                reason,
            };
        }
    };
    if moved != expected_bytes {
        return Outcome::Rejected {
            status,
            had_receipt: true,
            reason: format!("RDMA transferred {moved} of {expected_bytes} bytes"),
        };
    }

    if let Some(content_length) = single(headers, "content-length").ok().flatten() {
        if content_length != "0" {
            return Outcome::Rejected {
                status,
                had_receipt: true,
                reason: format!("RDMA response content-length is {content_length}, expected 0"),
            };
        }
    }
    if body_len != 0 {
        return Outcome::Rejected {
            status,
            had_receipt: true,
            reason: format!("RDMA response carried an HTTP body of {body_len} bytes"),
        };
    }

    Outcome::Success { bytes: moved }
}

/// Classify one HTTP-transport response. Receipt headers are ignored.
///
/// A PUT succeeds on HTTP 200; the bytes counted are the object size the
/// client sent. A GET succeeds only when the drained body has that length.
/// Neither case is an RDMA receipt, and a 2xx without `x-amz-rdma-reply` is
/// not a missing-reply failure.
pub fn classify_http(status: u16, body_len: u64, put: bool, expected_bytes: u64) -> Outcome {
    if status != 200 {
        return Outcome::Rejected {
            status,
            had_receipt: false,
            reason: format!("HTTP {status}, body {body_len} bytes"),
        };
    }
    if !put && body_len != expected_bytes {
        return Outcome::Rejected {
            status,
            had_receipt: false,
            reason: format!("HTTP body {body_len} bytes, expected {expected_bytes}"),
        };
    }
    Outcome::Http {
        bytes: if put { expected_bytes } else { body_len },
    }
}

fn single(headers: &HeaderMap, name: &str) -> Result<Option<String>, String> {
    let mut values = headers.get_all(name).iter();
    let Some(first) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(format!("duplicate {name} response header"));
    }
    header_string(first).map(Some)
}

fn header_string(value: &HeaderValue) -> Result<String, String> {
    value
        .to_str()
        .map(|text| text.to_string())
        .map_err(|_| "response header is not ASCII".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn map(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for (name, value) in pairs {
            headers.append(
                http::HeaderName::try_from(*name).unwrap(),
                http::HeaderValue::try_from(*value).unwrap(),
            );
        }
        headers
    }

    #[test]
    fn dram_descriptor_uses_host_memory() {
        assert_eq!(dram_buffer(4096, 1048576).unwrap(), "dram:0:4096:1048576");
        assert!(dram_buffer(4096, 0).is_err());
        assert_eq!(NIXL_AGENT_HEADER, "x-rustfs-nixl-agent");
        assert_eq!(NIXL_METADATA_HEADER, "x-rustfs-nixl-metadata");
        assert_eq!(NIXL_BUFFER_HEADER, "x-rustfs-nixl-buffer");
        assert_eq!(CUOBJECT_TOKEN_HEADER, "x-amz-rdma-token");
        assert_eq!(RDMA_REPLY_HEADER, "x-amz-rdma-reply");
        assert_eq!(
            RDMA_BYTES_TRANSFERRED_HEADER,
            "x-amz-rdma-bytes-transferred"
        );
    }

    #[test]
    fn success_requires_reply_matching_bytes_and_empty_body() {
        let headers = map(&[
            ("content-length", "0"),
            ("x-amz-rdma-reply", "200"),
            ("x-amz-rdma-bytes-transferred", "4194304"),
        ]);
        assert_eq!(
            classify(200, &headers, 0, 200, 4_194_304),
            Outcome::Success { bytes: 4_194_304 }
        );
    }

    #[test]
    fn ranged_get_accepts_206() {
        let headers = map(&[
            ("x-amz-rdma-reply", "206"),
            ("x-amz-rdma-bytes-transferred", "4"),
            ("content-length", "0"),
        ]);
        assert!(classify(206, &headers, 0, 206, 4).is_success());
        assert!(!classify(200, &headers, 0, 206, 4).is_success());
    }

    #[test]
    fn missing_reply_is_never_success_even_on_200() {
        let headers = map(&[("content-length", "4194304")]);
        let outcome = classify(200, &headers, 4_194_304, 200, 4_194_304);
        assert!(!outcome.is_success());
        assert!(outcome.is_missing_reply());
        assert!(outcome.is_2xx_missing_reply());
        assert!(!outcome.had_receipt());
        assert_eq!(
            outcome,
            Outcome::MissingReply {
                status: 200,
                body_len: 4_194_304
            }
        );
    }

    #[test]
    fn empty_header_map_is_not_a_receipt() {
        let outcome = classify(200, &HeaderMap::new(), 0, 200, 1024);
        assert!(outcome.is_2xx_missing_reply());
    }

    #[test]
    fn non_2xx_without_reply_is_missing_but_not_the_2xx_counter() {
        let outcome = classify(500, &HeaderMap::new(), 0, 200, 1024);
        assert!(outcome.is_missing_reply());
        assert!(!outcome.is_2xx_missing_reply());
    }

    #[test]
    fn byte_mismatch_and_http_body_keep_the_receipt_and_fail() {
        let short = map(&[
            ("x-amz-rdma-reply", "200"),
            ("x-amz-rdma-bytes-transferred", "1"),
            ("content-length", "0"),
        ]);
        let outcome = classify(200, &short, 0, 200, 4);
        assert!(!outcome.is_success());
        assert!(outcome.had_receipt());

        let body = map(&[
            ("x-amz-rdma-reply", "200"),
            ("x-amz-rdma-bytes-transferred", "4"),
            ("content-length", "4"),
        ]);
        assert!(matches!(
            classify(200, &body, 4, 200, 4),
            Outcome::Rejected {
                had_receipt: true,
                ..
            }
        ));
    }

    #[test]
    fn http_transport_ignores_receipt_headers() {
        let headers = map(&[
            ("x-amz-rdma-reply", "200"),
            ("x-amz-rdma-bytes-transferred", "4"),
        ]);
        // The HTTP classifier does not read headers. A full GET body is success
        // with or without a receipt, and it is not a missing-reply outcome.
        let _ = headers;
        let got = classify_http(200, 128, false, 128);
        assert_eq!(got, Outcome::Http { bytes: 128 });
        assert!(got.is_success());
        assert!(!got.is_missing_reply());
        assert!(!got.had_receipt());

        let put = classify_http(200, 0, true, 128);
        assert_eq!(put, Outcome::Http { bytes: 128 });
        assert!(!put.is_missing_reply());
        assert!(!put.had_receipt());

        // A PUT response body is not the object. Length is not required to match.
        assert_eq!(
            classify_http(200, 40, true, 128),
            Outcome::Http { bytes: 128 }
        );

        let short = classify_http(200, 4, false, 128);
        assert!(!short.is_success());
        assert!(!short.is_missing_reply());
        assert!(!short.is_2xx_missing_reply());
        assert!(matches!(
            short,
            Outcome::Rejected {
                had_receipt: false,
                status: 200,
                ..
            }
        ));

        let missing = classify_http(404, 0, false, 128);
        assert!(!missing.is_success());
        assert!(!missing.is_missing_reply());
        assert!(!missing.had_receipt());
    }

    #[test]
    fn duplicate_reply_header_is_rejected() {
        let headers = map(&[
            ("x-amz-rdma-reply", "200"),
            ("x-amz-rdma-reply", "200"),
            ("x-amz-rdma-bytes-transferred", "4"),
        ]);
        assert!(matches!(
            classify(200, &headers, 0, 200, 4),
            Outcome::Rejected {
                had_receipt: true,
                ..
            }
        ));
    }
}
