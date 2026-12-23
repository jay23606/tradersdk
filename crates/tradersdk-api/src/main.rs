//! Binary entry point for the TraderSDK API server.
//!
//! Environment: `TRADERSDK_API_TOKEN` (required), `HOST` (default `127.0.0.1`),
//! `PORT` (default `8085`), `CONFIG_PATH` (default `config.json`).

use tradersdk_api::ApiServer;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,tradersdk=debug".into()),
        )
        .init();

    let token = std::env::var("TRADERSDK_API_TOKEN").map_err(|_| {
        anyhow::anyhow!("set TRADERSDK_API_TOKEN: every request must carry it as a bearer token")
    })?;
    let host = std::env::var("HOST").unwrap_or_else(|_| "127.0.0.1".into());
    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(8085);
    let config_path = std::env::var("CONFIG_PATH").unwrap_or_else(|_| "config.json".into());

    let server = ApiServer::new(host, port, config_path, token)?;
    server.start().await
}
