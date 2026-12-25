#!/usr/bin/env bash
# Linux build of s3wrk against a real NIXL 1.5.2 prefix.
# Missing headers or libraries fail the build (no dlopen stub).
# The default RDMA backend remains NIXL. For cuObject, use scripts/build-cuobject.sh.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export NIXL_PREFIX="${NIXL_PREFIX:-/opt/nvidia/nvda_nixl}"
export NIXL_NO_STUBS_FALLBACK="${NIXL_NO_STUBS_FALLBACK:-1}"
export CXX="${CXX:-g++}"

if [[ -d /opt/ucx/lib ]]; then
    export LIBRARY_PATH="/opt/ucx/lib${LIBRARY_PATH:+:$LIBRARY_PATH}"
fi

exec cargo build --manifest-path "$root/Cargo.toml" --features nixl "$@"
