mod messages;
mod rooms;
mod score;
mod tenant;
mod tenants;
mod webhooks;
mod ws;

use axum::extract::State;
use axum::http::StatusCode;
use axum::middleware;
use axum::routing::get;

use crate::app::App;
use crate::metrics::{self, Metrics};

pub(crate) fn router(app: App) -> axum::Router {
    axum::Router::new()
        .merge(messages::routes())
        .merge(score::routes())
        .merge(rooms::routes())
        .merge(webhooks::routes())
        .merge(tenants::routes())
        .merge(ws::routes())
        .route("/health", get(health))
        .route_layer(middleware::from_fn_with_state(
            app.metrics.clone(),
            metrics::http::record,
        ))
        .with_state(app)
}

pub(crate) fn metrics_router(metrics: Metrics) -> axum::Router {
    axum::Router::new().route_service("/metrics", metrics::http::endpoint(metrics))
}

async fn health(State(app): State<App>) -> StatusCode {
    let (postgres_ok, redis_ok) = app.engine.probe().await;
    health_status(postgres_ok, redis_ok)
}

fn health_status(postgres_ok: bool, redis_ok: bool) -> StatusCode {
    if postgres_ok && redis_ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn health_is_ok_only_when_postgres_and_redis_both_answer() {
        assert_eq!(health_status(true, true), StatusCode::OK);
        assert_eq!(health_status(true, false), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(health_status(false, true), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(health_status(false, false), StatusCode::SERVICE_UNAVAILABLE);
    }
}
