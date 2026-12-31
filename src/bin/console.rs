//! The console binary: the browser-facing BFF and web UI for a running
//! cluster. Everything lives in `pipestream_search::console`; this is the
//! entry point.

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Before anything is bound or spawned: a panic under the console's
    // channel or health-cache lock would leave it poisoned, and every route
    // that takes it failing while the console still listens.
    pipestream_search::fail_stop::install();
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|a| a == "--help" || a == "-h") {
        eprintln!(
            "console --coordinator=host:port [--nodes=host:port,...] [--analysis=host:port] \
             [--listen=127.0.0.1:8600] [--allow-remote] [--enable-raw-explorer] [--ui-dir=<dir>] \
             [--tls-ca=... --tls-client-cert=... --tls-client-key=...] [--bearer-token-file=...]"
        );
        return Ok(());
    }
    pipestream_search::open_files::raise_and_report(0);
    let raw_explorer = pipestream_search::console::raw_explorer_arg(&args)?;
    let config = pipestream_search::console::ConsoleConfig::from_args(&args)?;
    let mut console = pipestream_search::console::Console::bind(config).await?;
    if raw_explorer {
        console = console.with_raw_explorer()?;
    }
    if let Some(dir) = pipestream_search::console::ui_dir_arg(&args) {
        console = console.with_ui_dir(&dir)?;
    }
    // An embedder whose model or width is not the cluster's would have
    // every dense query refused: refuse to start instead, naming both.
    if let Some(embedder) = console.check_embedder().await? {
        eprintln!(
            "embedder model {:?} ({} dimensions) matches every answering shard",
            embedder.model, embedder.dims
        );
    }
    eprintln!("{}", console.describe());
    console.serve().await?;
    Ok(())
}
