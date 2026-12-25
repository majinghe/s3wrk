fn main() {
    let code = match run() {
        Ok(code) => code,
        Err(err) => {
            eprintln!("s3wrk: {err}");
            1
        }
    };
    std::process::exit(code);
}

fn run() -> Result<i32, String> {
    let invocation = s3wrk::cli::from_env()?;
    // HTTP must not touch NIXL. RDMA still brings the agent up before any
    // socket is opened, and a stub build or a failed registration exits here.
    match invocation.transport {
        s3wrk::cli::Transport::Rdma => run_rdma(invocation),
        s3wrk::cli::Transport::Http => {
            let runtime = tokio_runtime()?;
            Ok(runtime.block_on(s3wrk::bench::run_http(invocation)))
        }
    }
}

fn run_rdma(invocation: s3wrk::cli::Invocation) -> Result<i32, String> {
    match invocation.rdma_backend {
        s3wrk::cli::RdmaBackend::Nixl => run_nixl(invocation),
        s3wrk::cli::RdmaBackend::Cuobject => run_cuobject(invocation),
    }
}

fn run_nixl(invocation: s3wrk::cli::Invocation) -> Result<i32, String> {
    let nixl_config = s3wrk::engine::NixlConfig {
        num_workers: invocation.nixl_workers,
        pthr_delay_us: invocation.pthr_delay_us,
    };
    let mut engine = s3wrk::engine::open(invocation.concurrent, invocation.window, nixl_config)
        .map_err(|err| err.to_string())?;
    let parts = engine.runtime();
    let runtime = tokio_runtime()?;
    let code = runtime.block_on(s3wrk::bench::run(parts, invocation));
    drop(engine);
    Ok(code)
}

fn run_cuobject(invocation: s3wrk::cli::Invocation) -> Result<i32, String> {
    let mut engine = s3wrk::engine::open_cuobject(
        invocation.concurrent + invocation.cuobject_spares,
        invocation.window,
    )
    .map_err(|err| err.to_string())?;
    let parts = engine.runtime();
    let runtime = tokio_runtime()?;
    let code = runtime.block_on(s3wrk::bench::run(parts, invocation));
    drop(engine);
    Ok(code)
}

fn tokio_runtime() -> Result<tokio::runtime::Runtime, String> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_io()
        .enable_time()
        .build()
        .map_err(|err| format!("tokio runtime: {err}"))
}
