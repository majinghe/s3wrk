//! RustFS S3-over-NIXL request headers and the RDMA receipt.
//!
//! A 2xx response that omits `x-amz-rdma-reply` is the server's silent HTTP
//! fallback: GET returns the object in the body, and an empty-body PUT stores
//! zero bytes. Both are failures here. There is no HTTP retry.

use http::{HeaderMap, HeaderValue};

pub const NIXL_AGENT_HEADER: &str = "x-rustfs-nixl-agent";
pub const NIXL_METADATA_HEADER: &str = "x-rustfs-nixl-metadata";
pub const NIXL_BUFFER_HEADER: &str = "x-rustfs-nixl-buffer";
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
    /// The receipt header was absent. Not a successful transfer.
    MissingReply { status: u16, body_len: u64 },
    /// The header was present (or duplicated) but the transfer is not usable.
    Rejected {
        status: u16,
        had_receipt: bool,
        reason: String,
    },
}

impl Outcome {
    pub fn is_success(&self) -> bool {
        matches!(self, Self::Success { .. })
    }

    pub fn had_receipt(&self) -> bool {
        match self {
            Self::Success { .. } => true,
            Self::MissingReply { .. } => false,
            Self::Rejected { had_receipt, .. } => *had_receipt,
        }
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
