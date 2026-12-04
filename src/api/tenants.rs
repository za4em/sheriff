use axum::{Json, Router, extract::State, http::StatusCode, routing::post};
use serde::{Deserialize, Serialize};

use super::tenant::Tenant;
use crate::app::App;
use crate::core::tenants::LOCAL_ID;
use crate::error::AppError;

pub(crate) fn routes() -> Router<App> {
    Router::new().route("/v1/tenants", post(create))
}

#[derive(Deserialize)]
struct NewTenant {
    id: String,
    api_key: String,
}

#[derive(Serialize)]
struct CreatedTenant {
    id: String,
}

async fn create(
    tenant: Tenant,
    State(app): State<App>,
    Json(body): Json<NewTenant>,
) -> Result<(StatusCode, Json<CreatedTenant>), AppError> {
    permit_local(&tenant.id)?;
    app.tenants.register(&body.id, &body.api_key).await?;
    Ok((StatusCode::CREATED, Json(CreatedTenant { id: body.id })))
}

fn permit_local(tenant_id: &str) -> Result<(), AppError> {
    if tenant_id == LOCAL_ID {
        Ok(())
    } else {
        Err(AppError::Forbidden)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_local_may_add_a_tenant() {
        assert_eq!(permit_local("acme"), Err(AppError::Forbidden));
        assert_eq!(permit_local("Local"), Err(AppError::Forbidden));
        assert_eq!(permit_local("local"), Ok(()));
    }
}
