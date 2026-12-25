# s3wrk

`s3wrk` is a warp-style benchmark for [RustFS](https://github.com/rustfs/rustfs). `--transport rdma` (the default) measures S3-over-RDMA. `--rdma-backend nixl` (the default) uses NIXL/UCX. `--rdma-backend cuobject` uses NVIDIA cuObject with host memory. `--transport http` runs the same client against plain HTTP S3, so HTTP, NIXL, and cuObject can be compared on the same object sizes, keys, concurrency, and duration.

`--transport rdma` signs an ordinary S3 request (SigV4, `UNSIGNED-PAYLOAD`) with an empty HTTP body and a registered host buffer. The RustFS server moves the object; the HTTP body of a successful transfer stays empty. It never falls back to HTTP. A 2xx response without `x-amz-rdma-reply` is a failed operation.

This is the RustFS RDMA path, the same one as `rc --data-transport rdma --rdma-backend nixl` or `--rdma-backend cuobject`. It is not MinIO AIStor. **`warp --rdma` speaks a different protocol and must not be used against this path.**

`--transport http` does not initialize NIXL, UCX, or cuObject, and it does not need the `nixl` or `cuobject` feature or an RDMA NIC. PUT sends the object bytes in the HTTP body from one pre-allocated buffer. GET reads the response body and counts the transfer only when the length matches the object size. Requests do not carry `x-rustfs-nixl-*` headers and do not require `x-amz-rdma-reply`. Data-path SigV4 still uses `UNSIGNED-PAYLOAD`, so HTTP mode does not add a per-request SHA-256 of the payload.

The NIXL wire contract is the one in the RustFS operations guide: [S3-over-RDMA on NIXL/UCX](https://github.com/rustfs/rustfs/blob/main/docs/operations/nixl-s3-over-rdma.md). The cuObject contract is [cuObject S3-over-RDMA](https://github.com/rustfs/rustfs/blob/main/docs/operations/cuobject-s3-over-rdma.md). Buffer registration follows the native client in [rustfs/cli](https://github.com/rustfs/cli) (`docs/rdma-build.md`, `nixl/`). Both backends transfer through SDK-managed host memory.

## What an RDMA request does

This section is `--transport rdma`. Each in-flight operation uses one registered host window. Windows are sized to the next power of two that fits the object, with a 1 MiB minimum and a 64 MiB maximum, and are reused for the whole run. Payloads are generated in memory. No GPU is required.

### NIXL (`--rdma-backend nixl`, the default)

The client sends:

| Header | Value |
|---|---|
| `x-rustfs-nixl-agent` | This process's NIXL agent name |
| `x-rustfs-nixl-metadata` | Base64 of `get_local_md`, on every request |
| `x-rustfs-nixl-buffer` | `dram:0:<address>:<length>` |

A completed transfer responds with `x-amz-rdma-reply` (`200` for a full object, `206` for a range) and `x-amz-rdma-bytes-transferred`, and an empty body. If those reply headers are missing, RustFS silently serves a normal HTTP GET, and an empty-body PUT becomes a 0-byte write. `s3wrk` counts that as a failed operation. It never treats it as success and it never falls back to HTTP.

### cuObject (`--rdma-backend cuobject`)

Each worker maps host memory with mmap and registers it with `cuMemObjGetDescriptor`. Before every PUT or GET the client mints a token with `cuMemObjGetRDMAToken` and sends it as signed `x-amz-rdma-token`. The request does not carry `x-rustfs-nixl-agent`, `x-rustfs-nixl-metadata`, or `x-rustfs-nixl-buffer`. PUT and GET use an empty HTTP body (`Content-Length: 0` on PUT). For PUT, the object length is the token buffer length.

The same receipt rule applies: success needs `x-amz-rdma-reply` and `x-amz-rdma-bytes-transferred`. A 2xx without `x-amz-rdma-reply` is a failed operation, never a successful HTTP fallback.

A token is released only after a confirmed RDMA receipt or when the request never left the client. After submission, a timeout, a body read error, a missing or inconsistent receipt, or even a 503 without proof of completion quarantines the window until process exit. A failed token release also quarantines it. NIXL likewise retires uncertain windows and retains the underlying registered slab. A local signing/build failure does not cost a worker if any acquired token is successfully released.

By default the affected worker stops. With `--rdma-backend cuobject --cuobject-spares 2`, two extra windows are registered before traffic starts. A worker takes one unused spare after quarantine and moves to the **next** operation, never retrying the failed one. The pool is shared across workers and `get --prepare` phases; it never grows. Budget `(concurrent + spares) × window size` in registered host memory. The default is zero, and other transports reject nonzero spares.

Text and JSON report `quarantined_windows`, `replacement_windows` and `active_workers_end` (worker slots still usable, not requests in flight). These are phase-wide, including warmup and late completions. For `get --prepare`, any prepare losses are logged on stderr; the final GET starts with surviving windows. A shortened run or reduced worker count is not a full-concurrency result.

Check all three counters: replacement can restore the original worker count after a disruption. Unlike earlier builds, a NIXL worker stops on the first uncertain exchange (including a 503), with no replacement. A cuObject reply header alone no longer permits reuse when the status, byte count or body contradicts it. Do not compare these runs directly with older runs that continued issuing requests.

A RustFS server built with both `nixl` and `cuobject` lets NIXL take precedence. cuObject tests need a server built with `--features cuobject` and `RUSTFS_CUOBJECT_ENABLE=true`. Do not expect a dual-feature NIXL server to honour `x-amz-rdma-token`.

Addressing is path-style. `--host` takes node data IPs (repeat the flag or separate them with commas), not a VIP. Requests round-robin across that list so each transfer is aimed at a node you named.

## HTTP transport

`--transport http` keeps the rest of the benchmark the same:

- Object sizes up to 64 MiB, one request per object.
- Keys are `{prefix}/{size}/{client-id}/{index:016}` (`--prefix` defaults to `s3wrk`). A fresh process generates the client id. `--client-id legacy` keeps the historical `s3wrk/4194304/0000000000000007` layout.
- `--concurrent`, `--duration`, `--objects`, and `--host` round-robin match the RDMA run.
- The reqwest pool uses the same settings. `pool_max_idle_per_host` is the larger of `--concurrent` and `--cleanup-concurrency`.
- Data-path SigV4 uses `UNSIGNED-PAYLOAD`.
- Bucket auto-create, `prepare`, `get --prepare`, and parallel cleanup (`--cleanup-concurrency`, `--noclear`) are unchanged. The summary is printed and flushed before cleanup.
- The text and JSON summaries gain a `transport` field (`rdma` or `http`). Receipt counters stay in the summary; they are zero for HTTP.

The [Run](#run) section has the matching commands. Add `--transport http` to any of them. `cargo build` without `--features nixl` can run that mode. `--transport rdma` on that binary still exits 1 before it opens a socket.

## Release binaries

Pushing a `v*` tag runs `.github/workflows/release.yml` when the tag matches `version` in `Cargo.toml` (`v0.0.1` for `0.0.1`). Re-running that workflow with the same tag selected publishes again. The runner is `ubuntu-24.04` and the target is `x86_64-unknown-linux-gnu`. That image ships glibc 2.39, the libc on the Ubuntu 24.04 lab hosts, and the workflow fails if the binary needs a newer glibc. NIXL and UCX are glibc shared libraries; the RDMA build uses that libc.

The job publishes three assets:

- `s3wrk-<version>-x86_64-linux.zip` — `s3wrk`, this README, and `LICENSE`, in a directory of the same name
- `s3wrk_<version>_amd64.deb` — installs the binary at `/usr/bin/s3wrk`
- `SHA256SUMS` — SHA-256 checksums of the zip and the deb

That binary is the default build, compiled without `--features nixl`. `--transport http` runs on the lab hosts. `--transport rdma` exits 1 before it opens a socket. The GitHub runner has no NIXL 1.5.2 or UCX install, and the `nixl` feature links `libnixl.so` and the UCX plugin from a local prefix. Build the RDMA binary on the machine that has those libraries. `scripts/build.sh` is that build; the next section is the environment it expects.

After this workflow is on the default branch, cut 0.0.1 with:

```bash
git tag v0.0.1
git push origin v0.0.1
```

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

`cargo build` without `--features nixl` compiles a stub that exits 1 before it opens a socket when `--transport rdma` is selected (the default). The same exit is used when the feature is on but `nixl-sys` fell back to its dlopen stub, or when the agent, the UCX backend, or DRAM registration fails. `--transport http` does not open NIXL, so that binary can still run an HTTP benchmark.

## Build cuObject on Linux

`--rdma-backend cuobject` needs the NVIDIA cuObject **client** SDK (`libcuobjclient`, not the server library `libcuobjserver`), cuFile, libibverbs headers, and CUDA headers. CUDA headers do not mean a GPU is required: this client registers host memory. Set `CUOBJCLIENT_ROOT` to the SDK prefix and `CUDA_HOME` to the CUDA toolkit. At runtime `libcuobjclient`, `libcufile`, and the RDMA plugin must be on the library path. Set `CUOBJ_ENV_PATH_JSON` to the NVIDIA client configuration that selects the application RDMA device.

```bash
export CUDA_HOME=/usr/local/cuda
export CUOBJCLIENT_ROOT=/usr/local/cuda
export CUOBJ_ENV_PATH_JSON=/etc/cufile.json
ulimit -l unlimited

./scripts/build-cuobject.sh --release
# binary: target/release/s3wrk
./target/release/s3wrk put --rdma-backend cuobject --host "$HOSTS" \
  --access-key "$AWS_ACCESS_KEY_ID" --secret-key "$AWS_SECRET_ACCESS_KEY" \
  --obj.size 4MiB --concurrent 64 --duration 60s
```

`scripts/build-cuobject.sh` sets `CUOBJECT_NO_STUBS_FALLBACK=1` and builds with `--features cuobject`. A missing `cuobjclient.h`, CUDA header, `verbs.h`, `libcuobjclient`, or `libcufile` fails compilation. The default `cargo build` and `scripts/build.sh` stay on the NIXL feature set (or the stub). A binary without `--features cuobject` exits 1 before it opens a socket when `--rdma-backend cuobject` is selected.

`cargo test` does not link NIXL or the cuObject SDK and does not need RDMA hardware. It covers CLI parsing (including `--transport`, `--rdma-backend`, the default bucket, the 3000 `--objects` default, `--noclear`, `--cleanup-concurrency`, `--verify`, `--interval`, `--client-id`, `--dedupable`, and `--compressibility`), size and duration parsing, the window size class, payload stamps, SigV4 (including a signed `x-amz-rdma-token`), CreateBucket response handling, ListObjectsV2 and DeleteObjects XML, concurrent cleanup (including a client-id namespace), reply-header handling, HdrHistogram summaries, interval CSV/JSONL, `--transport http` against a mock HTTP server (`put`, `get`, `prepare`, `get --prepare`, cleanup, verify, dedup, compressibility, and client id), and `--rdma-backend cuobject` against a mock that returns RDMA receipts. A put where almost every request is HTTP 503 checks that cleanup deletes only the objects that were stored. Those tests check that HTTP mode does not send `x-rustfs-nixl-*`, and that cuObject requests carry `x-amz-rdma-token` and omit the NIXL descriptor headers. RDMA still treats a missing `x-amz-rdma-reply` as a failure. Payload checks for RDMA use the same stamp and compare functions as HTTP; the real NIXL and cuObject registration paths are not exercised without those libraries.

Set `UCX_NET_DEVICES` when the client should pin a rail. `UCX_TLS=tcp,self` is the software loopback the RustFS docs use on a machine without an RDMA NIC; `s3wrk` still requires a real NIXL build for that.

## Run

Credentials may be passed as flags or as `S3WRK_ACCESS_KEY` / `AWS_ACCESS_KEY_ID` and `S3WRK_SECRET_KEY` / `AWS_SECRET_ACCESS_KEY`. `S3WRK_HOST` is the fallback for `--host`.

`--bucket` defaults to `s3wrk-rustfs-bench`. `S3WRK_BUCKET` is used when the flag is omitted. Before `put`, `get`, or `prepare`, s3wrk sends a signed path-style `PUT /<bucket>` (CreateBucket) to the first host. That call is ordinary HTTP: it does not carry NIXL headers. HTTP 200 (any 2xx) and HTTP 409 `BucketAlreadyOwnedByYou` or `BucketAlreadyExists` are success. Any other response stops the run before benchmark traffic.

After `put` or `get` finishes, s3wrk deletes the keys that run actually wrote, in batches of 1000 (`POST /<bucket>?delete` with `Quiet=true`, `Content-MD5`, and the SHA-256 payload hash). A failed PUT is not a key: cleanup does not walk `0..attempted`, so a run of fast HTTP 503s deletes only the objects that landed. Those deletes run in parallel, default `--cleanup-concurrency` 32, spread across every `--host`, and reuse the HTTP connection pool. A short ListObjectsV2 probe runs at the same time and removes any older objects under this run's prefix (`{prefix}/{size}/{client-id}/`, or `{prefix}/{size}/` with `--client-id legacy`). When that span is a dense block of at most a few thousand shards, the list is parallel; a huge sparse index is paged from the objects that exist, not from the holes. If nothing remains after the written keys are deleted, cleanup stops. Transient HTTP statuses and per-key codes (`SlowDown`, `InternalError`, and the other 5xx/429 cases) are retried. Permanent `DeleteObjects` errors are counted and a sample is printed; they are not dropped. Cleanup still runs when some benchmark operations failed. It is not included in the measured duration, throughput, or latency.

The benchmark summary is printed and flushed **before** cleanup starts, so a long delete does not hide the result. `--json` writes only that summary to stdout (one JSON document, no cleanup fields; an `--interval` series is a field of that document unless `--interval-file` is set). Cleanup lines go to stderr afterward, for example `s3wrk: cleaned N objects from s3wrk-rustfs-bench/s3wrk/4096/<client-id>/ in 12.4s (0 failed)`. The process exits after cleanup. `--noclear` leaves the objects in place. A cleanup failure does not change the benchmark exit code.

`prepare` never deletes the working set it writes. `get --prepare` deletes the keys prepare successfully stored after the timed GET, unless `--noclear` is set. If some of those PUTs fail, the measured get cycles only the keys that were written. A standalone `get` deletes the objects listed under the prefix (the working set a previous prepare left there), so pass `--noclear` when a later run must see the same objects. It does not submit a delete for every index in `--objects` when those objects are absent.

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

# Same client, plain HTTP, no NIXL.
./target/release/s3wrk put "${COMMON[@]}" --obj.size 4MiB --transport http
./target/release/s3wrk get --prepare "${COMMON[@]}" --obj.size 4MiB --objects 1024 --transport http
```

`prepare` writes a working set. `get` reads it. `get --prepare` does both, and only the read is the measured report. Omit `--objects` to use the default working set of 3000. The examples below pass a smaller count. They use `--transport rdma`, which is also the default when the flag is omitted. Add `--transport http` to run the same commands over plain HTTP.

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

`--objects` defaults to 3000. For `prepare`, `get`, and `get --prepare` that is the working-set size: prepare writes that many keys, and get reads that pool. With `--duration`, get cycles those keys for the full duration. Without `--duration`, get performs exactly that many reads. `get --prepare` measures reads of the keys prepare stored. If some of those PUTs fail, the timed get and the cleanup use that smaller set instead of the indexes that never landed. For `put`, `--objects` is an operation cap only when the flag is passed. A timed put runs for the whole `--duration` and is not stopped at 3000. A put with neither `--duration` nor `--objects` runs for 60 seconds, also with no object cap. A put with `--objects` and no `--duration` writes exactly that many objects, counting attempts; only the attempts that succeed are deleted afterward.

Keys are `{prefix}/{size}/{client-id}/{index:016}` (`--prefix` defaults to `s3wrk`). The client id is generated unless `--client-id` is set, so prepare and a later get must be given the same id (and the same size and prefix). `get --prepare` is one process and already shares its id. Post-run cleanup deletes that client id's prefix, not the whole bucket and not another s3wrk process's keys.

`--client-id legacy` restores `{prefix}/{size}/{index:016}`. Two processes using `legacy` (or the same explicit id) still overwrite and delete each other's objects. That layout is the one older s3wrk builds used.

`--transport` is `rdma` or `http` (default `rdma`). `--rdma-backend` is `nixl` or `cuobject` (default `nixl`). Both flags are accepted before the subcommand and on `put`, `get`, and `prepare`. `--warmup` runs unmeasured traffic before the timed/counted window starts (for example `--warmup 5s`). `--nixl-workers` (default `1`) and `--pthr-delay-us` (default `0`) tune the NIXL/UCX agent on NIXL RDMA runs. `--tls` uses HTTPS for hosts that do not already include a scheme. `--insecure` skips certificate checks. `--region` defaults to `us-east-1`. `--json` prints the summary as JSON before cleanup. `--noclear` skips the deletion after `put` and `get`. `--cleanup-concurrency` defaults to 32. `--bucket` may be omitted; it defaults to `s3wrk-rustfs-bench`.

A missing receipt on PUT may already have stored a 0-byte object. Cleanup removes keys under this run's prefix after `put` and `get`. With the generated or explicit client id that prefix is `{prefix}/{size}/{client-id}/`. With `--client-id legacy` it is still `{prefix}/{size}/`. Do not point a legacy run at a bucket whose other keys share that prefix, unless `--noclear` is set.

## Verification, latency, intervals, and payload

These flags are off, or keep today's bytes, unless you set them. The timed section is still the request itself.

`--verify` stamps each object from its key on PUT, poisons the destination before a GET (outside the timer), and compares after the GET returns. It works for RDMA and HTTP. A mismatch counts as a failed operation and as `verify failures`, and the process exits 2 even if other operations succeeded. Prepare and get must both be run with `--verify` (and the same `--dedupable` / `--compressibility`) or the comparison is against a different image. Verify rewrites the whole object before the timer, so it lowers how fast the next request can be issued. HTTP GET also copies the body into a buffer so the compare has something to read; RDMA compares the registered window in place. The default run does neither.

Latency is a per-worker HdrHistogram (1 ns to 1 hour, 3 significant figures), merged when the run ends. The summary reports min, mean, p50, p90, p99, p99.9, and max, in text and in `--json` (`p99.9_ms`). HTTP GET also records time-to-first-byte in a `ttfb` line and JSON object. RDMA does not: the object moves out of band and the HTTP body stays empty. Samples outside the histogram range are clamped.

`latency` still spans request execution through response EOF, excluding signing, token operations and verification. Successful measured requests also populate these stage histograms (2 significant figures, milliseconds in JSON; absent without samples):

* `response_headers`: execution until the response headers are available. This can include connection setup, HTTP upload, server scheduling, storage and RDMA work. It is **not** a pure control-plane RTT or DMA timer.
* `response_drain`: headers to EOF, including reading the payload for HTTP GET. It is usually small for empty RDMA responses. Individual request stages sum to latency; percentiles need not add up.
* `token_acquire` and `token_release`: cuObject only, including SDK work and any lock wait. The SDK client remains serialized; these numbers alone cannot isolate contention.

For an A/B comparison, use release builds and the same node IPs, client placement, payload flags, TLS, working set and cache state. Prepare once per size, then run GET with the same `--client-id`, `--objects` and `--noclear`. Compare PUT separately on fresh prefixes. Sweep `--obj.size` 1MiB/4MiB/64MiB and `--concurrent` 1/4/16/64 with `--warmup 10s --duration 60s --interval 1s --json`. Alternate HTTP and RDMA order and repeat each point. Compare successful MiB/s, p99, errors, receipts, worker loss and CPU per GiB. Check mlx5 RDMA byte counters and disk utilization on both sides. Less client CPU need not mean higher throughput when storage, erasure coding, inter-node traffic or the link is already saturated.

`--interval 1s` records ops, errors, verify failures, MiB/s, p50, and p99 for each interval that had a completion. Idle gaps are omitted. `--interval-format csv` (the default) or `jsonl` selects the layout. `--interval-file path` writes that file; `-` or omitting it prints the series on stdout before the text summary. With `--json` and no file, the series is the `intervals` array in the summary so stdout stays one JSON document. `--interval-trim N` adds a `steady_state` object that drops N intervals from each end and merges the histograms of what remains, so the first and last buckets (warmup and tail) are not the whole story. The interval histogram is coarser (2 significant figures, up to 60 s) so a long series stays small.

`--dedupable=false` writes the object index and the block offset into the first 16 bytes of each 4 KiB block. The rest of the block stays the template filled at startup, and the stamp runs before the timer. HTTP then copies that buffer into the request body, because one refcounted `Bytes` cannot hold a different object per request. RDMA stamps the registered window in place and does not copy. The default `--dedupable=true` is still one shared buffer, identical for every object.

`--compressibility 50` zeros the first 50% of each 4 KiB block once, when the template is built. Omit the flag to keep the historical incompressible paint. `0` is that same paint. The template is shared across objects unless `--verify` or `--dedupable=false` also rewrites per object. `--verify` implies unique bytes, so that run is not dedupable even when `--dedupable` stays true.

```bash
./target/release/s3wrk put "${COMMON[@]}" --obj.size 4MiB \
  --client-id node-a --interval 1s --interval-file put.csv --interval-trim 1

./target/release/s3wrk get --prepare "${COMMON[@]}" --obj.size 4MiB \
  --objects 1024 --client-id node-a --verify --dedupable=false --transport http
```

## Summary and exit codes

A finished run prints the transport (`rdma` or `http`), the RDMA backend (`nixl` or `cuobject`, or `-` for HTTP), client id, operation, object size, concurrency, measured duration, successful operations, failed operations (including missing-reply failures on RDMA), verify failures, throughput in MiB/s or GiB/s, objects/s, and latency min/mean/p50/p90/p99/p99.9/max. JSON includes `"transport"`, `"client_id"`, and `"rdma_backend"` on RDMA runs. RDMA receipt counters are still printed; they stay at zero for HTTP. HTTP GET adds a `ttfb` block when any response carried a body byte.

The stage histograms in text and JSON cover **successful measured requests only** (`successful_ops`). They cannot show time spent in failed requests. Check `failed_ops` and window losses alongside percentiles. A worker join failure adds one error; the lost worker's local samples cannot be recovered.

`duration_secs` ends at the last worker finish or the measurement deadline, whichever comes first. Unlike earlier builds, count-limited runs exclude final aggregation after workers finish, so short runs can show slightly higher throughput. Per-request `latency` is unchanged.

| Exit | When |
|---|---|
| 0 | RDMA: at least one operation succeeded with an RDMA receipt, no 2xx omitted `x-amz-rdma-reply`, and no payload verification failed. HTTP: at least one transfer succeeded and no payload verification failed. Individual transport failures are still counted in the summary. |
| 1 | Usage error, stub build or NIXL/cuObject init failure (`--transport rdma` only), or the bucket could not be created. No benchmark traffic was sent. |
| 2 | RDMA: the run finished with no successful operation, no RDMA receipt, any 2xx response omitted `x-amz-rdma-reply`, or any `--verify` mismatch. HTTP: the run finished with no successful transfer, or any `--verify` mismatch. HTTP does not use the receipt rule. |

## Tests

```bash
cargo test
```
