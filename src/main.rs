use std::process::ExitCode;

use solana_events_api::config::Config;
use tracing_subscriber::EnvFilter;

fn main() -> ExitCode {
    let config = match Config::from_env() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("configuration error: {e}");
            return ExitCode::from(2);
        }
    };

    // Transport crates log full URLs (with API keys) at debug level; cap them at info (R23).
    let mut filter = EnvFilter::try_new(&config.rust_log).unwrap_or_else(|e| {
        eprintln!("invalid RUST_LOG ({e}); falling back to \"info\"");
        EnvFilter::new("info")
    });
    for directive in [
        "tungstenite=info",
        "tokio_tungstenite=info",
        "reqwest=info",
        "hyper=info",
        "hyper_util=info",
        "rustls=info",
    ] {
        if let Ok(d) = directive.parse() {
            filter = filter.add_directive(d);
        }
    }
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .init();
    solana_events_api::listener::install_crypto_provider();

    let runtime = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("cannot start runtime: {e}");
            return ExitCode::from(1);
        }
    };
    let code = runtime.block_on(solana_events_api::app::run(config));
    ExitCode::from(u8::try_from(code).unwrap_or(1))
}
