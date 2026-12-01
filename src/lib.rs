//! s3wrk benchmarks RustFS S3-over-RDMA on NIXL/UCX.
//!
//! The data path is the one documented for RustFS and implemented by `rc
//! --data-transport rdma --rdma-backend nixl`: a signed S3 request with an
//! empty body, the client's NIXL agent metadata, and a registered host
//! buffer. The server moves the bytes. A response without `x-amz-rdma-reply`
//! is a failed operation, never a successful HTTP transfer.

pub mod bench;
pub mod cli;
pub mod engine;
pub mod s3api;
pub mod sigv4;
pub mod size;
pub mod stats;
pub mod wire;

pub const NIXL_LIBRARY_VERSION: &str = "1.5.2";
