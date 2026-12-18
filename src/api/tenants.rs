use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    routing::{delete, post},
};
use serde::{Deserialize, Serialize};

use super::tenant::Tenant;
use crate::app::App;
use crate::core::tenants::LOCAL_ID;
use crate::error::AppError;

pub(crate) fn routes() -> Router<App> {
    Router::new()
        .route("/v1/tenants", post(create))
        .route("/v1/tenants/{id}", delete(remove))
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

async fn remove(
    tenant: Tenant,
    State(app): State<App>,
    Path(id): Path<String>,
) -> Result<StatusCode, AppError> {
    permit_delete(&tenant.id, &id)?;
    app.tenants.remove(&id).await?;
    Ok(StatusCode::NO_CONTENT)
}

fn permit_local(tenant_id: &str) -> Result<(), AppError> {
    if tenant_id == LOCAL_ID {
        Ok(())
    } else {
        Err(AppError::Forbidden)
    }
}

fn permit_delete(caller: &str, id: &str) -> Result<(), AppError> {
    permit_local(caller)?;
    if id == LOCAL_ID {
        Err(AppError::Forbidden)
    } else {
        Ok(())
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

    #[test]
    fn only_local_may_delete_another_tenant() {
        assert_eq!(permit_delete("acme", "other"), Err(AppError::Forbidden));
        assert_eq!(permit_delete("local", "local"), Err(AppError::Forbidden));
        assert_eq!(permit_delete("local", "acme"), Ok(()));
    }
}
