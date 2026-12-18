mod api;
mod app;
mod config;
mod core;
mod error;
mod metrics;

pub use app::App;
pub use config::Config;

pub fn router(app: App) -> axum::Router {
    api::router(app)
}

pub fn metrics_router(app: &App) -> axum::Router {
    api::metrics_router(app.metrics.clone())
}
