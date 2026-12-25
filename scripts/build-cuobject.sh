#!/usr/bin/env bash
# Linux build of s3wrk against the NVIDIA cuObject client SDK.
# Missing headers or libraries fail the build (no stub that pretends to do RDMA).
# CUDA headers are required to compile; a GPU is not required. Buffers are host memory.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export CUDA_HOME="${CUDA_HOME:-/usr/local/cuda}"
export CUOBJCLIENT_ROOT="${CUOBJCLIENT_ROOT:-$CUDA_HOME}"
export CUOBJECT_NO_STUBS_FALLBACK="${CUOBJECT_NO_STUBS_FALLBACK:-1}"
export CXX="${CXX:-g++}"

exec cargo build --manifest-path "$root/Cargo.toml" --features cuobject "$@"
