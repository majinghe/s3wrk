# s3wrk

`s3wrk` is a warp-style benchmark for [RustFS](https://github.com/rustfs/rustfs) S3-over-RDMA on NIXL/UCX. It signs an ordinary S3 request (SigV4, `UNSIGNED-PAYLOAD`) with an empty HTTP body and a registered host buffer. The RustFS server moves the object with NIXL; the HTTP body of a successful transfer stays empty.

This is the RustFS NIXL path, the same one as `rc --data-transport rdma --rdma-backend nixl`. It is not MinIO AIStor. **`warp --rdma` speaks a different protocol and must not be used against this path.**

The wire contract is the one in the RustFS operations guide: [S3-over-RDMA on NIXL/UCX](https://github.com/rustfs/rustfs/blob/main/docs/operations/nixl-s3-over-rdma.md). Buffer registration follows the native client in [rustfs/cli](https://github.com/rustfs/cli) (`docs/rdma-build.md`, `nixl/`).

## What a request does

Each in-flight operation uses one registered DRAM window. Windows are sized to the next power of two that fits the object, with a 1 MiB minimum and a 64 MiB maximum, and are reused for the whole run. Payloads are generated in memory. No GPU is required.

The client sends:

| Header | Value |
|---|---|
| `x-rustfs-nixl-agent` | This process's NIXL agent name |
| `x-rustfs-nixl-metadata` | Base64 of `get_local_md`, on every request |
| `x-rustfs-nixl-buffer` | `dram:0:<address>:<length>` |

A completed transfer responds with `x-amz-rdma-reply` (`200` for a full object, `206` for a range) and `x-amz-rdma-bytes-transferred`, and an empty body. If those reply headers are missing, RustFS silently serves a normal HTTP GET, and an empty-body PUT becomes a 0-byte write. `s3wrk` counts that as a failed operation. It never treats it as success and it never falls back to HTTP.

Addressing is path-style. `--host` takes node data IPs (repeat the flag or separate them with commas), not a VIP. Requests round-robin across that list so each transfer is aimed at a node you named.

## Build on Linux

Build against NIXL 1.5.2 and UCX. You need a current stable Rust (1.88 or newer; the NIXL bindings want 1.89), `g++`, and `libclang` (bindgen). The NIXL crate is the same `nixl-sys` revision RustFS links, pinned in `Cargo.toml`.

Debian and Ubuntu install NIXL into a multiarch library directory, not `lib/` at the top of the prefix:

```text
/opt/nvidia/nvda_nixl/include
/opt/nvidia/nvda_nixl/lib/x86_64-linux-gnu/libnixl.so
/opt/nvidia/nvda_nixl/lib/x86_64-linux-gnu/plugins/libplugin_UCX.so
/opt/ucx/lib
```

`lib64` is the usual layout on RHEL. The `nixl-sys` build script picks the directory from the distro.

```bash
export NIXL_PREFIX=/opt/nvidia/nvda_nixl
export NIXL_NO_STUBS_FALLBACK=1
export LD_LIBRARY_PATH="$NIXL_PREFIX/lib/x86_64-linux-gnu:/opt/ucx/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export NIXL_PLUGIN_DIR="$NIXL_PREFIX/lib/x86_64-linux-gnu/plugins"
# nixl-sys compiles a small C++ wrapper. Point CXX at g++ if `c++` is Clang
# and cannot see the libstdc++ headers.
export CXX="${CXX:-g++}"
ulimit -l unlimited

./scripts/build.sh --release
# binary: target/release/s3wrk
```

`scripts/build.sh` defaults `NIXL_PREFIX` to `/opt/nvidia/nvda_nixl`, forces `NIXL_NO_STUBS_FALLBACK=1`, and builds with `--features nixl`. A missing header or `libnixl.so` fails compilation. `NIXL_NO_STUBS_FALLBACK=1` without `--features nixl` also fails the build, so a production environment cannot silently produce a stub.

`cargo build` without `--features nixl` compiles a stub that exits 1 before it opens a socket. The same exit is used when the feature is on but `nixl-sys` fell back to its dlopen stub, or when the agent, the UCX backend, or DRAM registration fails.

`cargo test` does not link NIXL and does not need RDMA hardware. It covers CLI parsing (including the default bucket, the 3000 `--objects` default, `--noclear`, and `--cleanup-concurrency`), size and duration parsing, the window size class, SigV4, CreateBucket response handling, ListObjectsV2 and DeleteObjects XML, concurrent cleanup, reply-header handling, and the summary.

Set `UCX_NET_DEVICES` when the client should pin a rail. `UCX_TLS=tcp,self` is the software loopback the RustFS docs use on a machine without an RDMA NIC; `s3wrk` still requires a real NIXL build for that.

## Run

Credentials may be passed as flags or as `S3WRK_ACCESS_KEY` / `AWS_ACCESS_KEY_ID` and `S3WRK_SECRET_KEY` / `AWS_SECRET_ACCESS_KEY`. `S3WRK_HOST` is the fallback for `--host`.

`--bucket` defaults to `s3wrk-rustfs-bench`. `S3WRK_BUCKET` is used when the flag is omitted. Before `put`, `get`, or `prepare`, s3wrk sends a signed path-style `PUT /<bucket>` (CreateBucket) to the first host. That call is ordinary HTTP: it does not carry NIXL headers. HTTP 200 (any 2xx) and HTTP 409 `BucketAlreadyOwnedByYou` or `BucketAlreadyExists` are success. Any other response stops the run before benchmark traffic.

After `put` or `get` finishes, s3wrk deletes the keys that run created or read, in batches of 1000 (`POST /<bucket>?delete` with `Quiet=true`, `Content-MD5`, and the SHA-256 payload hash). Those deletes run in parallel, default `--cleanup-concurrency` 32, spread across every `--host`, and reuse the HTTP connection pool. A short ListObjectsV2 probe runs at the same time and, when older keys share `{prefix}/{size}/`, lists them in 1000-key shards instead of one continuation chain. Transient HTTP statuses and per-key codes (`SlowDown`, `InternalError`, and the other 5xx/429 cases) are retried. Permanent `DeleteObjects` errors are counted and a sample is printed; they are not dropped. Cleanup still runs when some benchmark operations failed. It is not included in the measured duration, throughput, or latency.

The benchmark summary is printed and flushed **before** cleanup starts, so a long delete does not hide the result. `--json` writes only that summary to stdout (one JSON document, no cleanup fields). Cleanup lines go to stderr afterward, for example `s3wrk: cleaned N objects from s3wrk-rustfs-bench/s3wrk/4096/ in 12.4s (0 failed)`. The process exits after cleanup. `--noclear` leaves the objects in place. A cleanup failure does not change the benchmark exit code.

`prepare` never deletes the working set it writes. `get --prepare` deletes that set after the timed GET, unless `--noclear` is set. A standalone `get` also deletes the keys it read, so pass `--noclear` when a later run must see the same objects.

Objects larger than 64 MiB are rejected: one request maps to one registered window.

```bash
# 1 MiB, 4 MiB, and 64 MiB writes at 64 in flight.
# Replace the addresses with the storage nodes' data IPs.
HOSTS=10.0.1.11:9000,10.0.1.12:9000
COMMON=(
  --host "$HOSTS"
  --access-key "$AWS_ACCESS_KEY_ID"
  --secret-key "$AWS_SECRET_ACCESS_KEY"
  --bucket s3wrk-rustfs-bench
  --concurrent 64
  --duration 60s
)

./target/release/s3wrk put "${COMMON[@]}" --obj.size 1MiB
./target/release/s3wrk put "${COMMON[@]}" --obj.size 4MiB
./target/release/s3wrk put "${COMMON[@]}" --obj.size 64MiB
```

`prepare` writes a working set over RDMA. `get` reads it. `get --prepare` does both, and only the read is the measured report. Omit `--objects` to use the default working set of 3000. The examples below pass a smaller count.

```bash
./target/release/s3wrk prepare \
  --host "$HOSTS" \
  --access-key "$AWS_ACCESS_KEY_ID" \
  --secret-key "$AWS_SECRET_ACCESS_KEY" \
  --bucket s3wrk-rustfs-bench \
  --obj.size 4MiB \
  --objects 1024 \
  --concurrent 64

./target/release/s3wrk get \
  --host "$HOSTS" \
  --access-key "$AWS_ACCESS_KEY_ID" \
  --secret-key "$AWS_SECRET_ACCESS_KEY" \
  --bucket s3wrk-rustfs-bench \
  --obj.size 4MiB \
  --objects 1024 \
  --concurrent 64 \
  --duration 60s

./target/release/s3wrk get --prepare \
  --host 10.0.1.11:9000 \
  --access-key "$AWS_ACCESS_KEY_ID" \
  --secret-key "$AWS_SECRET_ACCESS_KEY" \
  --bucket s3wrk-rustfs-bench \
  --obj.size 64MiB \
  --objects 256 \
  --concurrent 64 \
  --duration 60s
```

`--objects` defaults to 3000. For `prepare`, `get`, and `get --prepare` that is the working-set size: prepare writes that many keys, and get reads that pool. With `--duration`, get cycles those keys for the full duration. Without `--duration`, get performs exactly that many reads. For `put`, `--objects` is an operation cap only when the flag is passed. A timed put runs for the whole `--duration` and is not stopped at 3000. A put with neither `--duration` nor `--objects` runs for 60 seconds, also with no object cap. A put with `--objects` and no `--duration` writes exactly that many objects.

Keys are `{prefix}/{size}/{index}` (`--prefix` defaults to `s3wrk`), so prepare and get must use the same prefix, size, and object count. Post-run cleanup deletes that `{prefix}/{size}/` prefix, not the whole bucket.

`--tls` uses HTTPS for hosts that do not already include a scheme. `--insecure` skips certificate checks. `--region` defaults to `us-east-1`. `--json` prints the summary as JSON before cleanup. `--noclear` skips the deletion after `put` and `get`. `--cleanup-concurrency` defaults to 32. `--bucket` may be omitted; it defaults to `s3wrk-rustfs-bench`.

A missing receipt on PUT may already have stored a 0-byte object. Cleanup removes keys under `{prefix}/{size}/` after `put` and `get`. Do not point s3wrk at a bucket whose other keys share that prefix, unless `--noclear` is set.

## Summary and exit codes

A finished run prints the operation, object size, concurrency, measured duration, successful operations, failed operations (including missing-reply failures), throughput in MiB/s or GiB/s, objects/s, and latency p50/p90/p99/max.

| Exit | When |
|---|---|
| 0 | At least one response carried an RDMA receipt, and no 2xx omitted `x-amz-rdma-reply`. Individual non-2xx failures are still counted in the summary. |
| 1 | Usage error, stub build, NIXL init failure, or the bucket could not be created. No benchmark traffic was sent. |
| 2 | The run finished, but no operation had an RDMA receipt, or any 2xx response omitted `x-amz-rdma-reply`. |

## Tests

```bash
cargo test
```
