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
    // NIXL comes up before any socket is opened. A stub build or an agent
    // that cannot register host memory exits here.
    let mut engine = s3wrk::engine::open(invocation.concurrent, invocation.window)
        .map_err(|err| err.to_string())?;
    let parts = engine.runtime();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_io()
        .enable_time()
        .build()
        .map_err(|err| format!("tokio runtime: {err}"))?;
    let code = runtime.block_on(s3wrk::bench::run(parts, invocation));
    drop(engine);
    Ok(code)
}
