use std::error::Error;

use tokio::net::TcpListener;

use tracing_subscriber::EnvFilter;

const METRICS_ADDRESS: &str = "0.0.0.0:9091";

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    dotenvy::dotenv().ok();

    let config = sheriff::Config::from_env()?;
    let bind_address = config.server.bind_address.clone();
    let app = sheriff::App::connect(config).await?;
    let api = TcpListener::bind(bind_address).await?;
    let metrics = TcpListener::bind(METRICS_ADDRESS).await?;
    tracing::info!("listening on {}", api.local_addr()?);
    tracing::info!("metrics on {}", metrics.local_addr()?);
    let metrics_router = sheriff::metrics_router(&app);
    tokio::select! {
        result = axum::serve(api, sheriff::router(app)) => result?,
        result = axum::serve(metrics, metrics_router) => result?,
    }
    Ok(())
}
