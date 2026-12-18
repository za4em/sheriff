use axum::extract::FromRequestParts;
use axum::http::{header::AUTHORIZATION, request::Parts};

use crate::{app::App, core::tenants::Tenants, error::AppError};

#[derive(Debug)]
pub(crate) struct Tenant {
    pub(crate) id: String,
}

impl FromRequestParts<App> for Tenant {
    type Rejection = AppError;

    async fn from_request_parts(parts: &mut Parts, state: &App) -> Result<Self, Self::Rejection> {
        tenant_from_parts(parts, &state.tenants).await
    }
}

async fn tenant_from_parts(parts: &Parts, tenants: &Tenants) -> Result<Tenant, AppError> {
    let presented = presented_key(parts).ok_or(AppError::Unauthorized)?;
    let id = tenants
        .id_for_key(presented)
        .await?
        .ok_or(AppError::Unauthorized)?;
    Ok(Tenant { id })
}

fn presented_key(parts: &Parts) -> Option<&str> {
    let value = parts.headers.get(AUTHORIZATION)?.to_str().ok()?.trim();
    value.strip_prefix("Bearer ")
}

#[cfg(test)]
mod tests {
    use axum::http::Request;
    use sqlx::postgres::PgPoolOptions;

    use super::*;

    fn parts(header: Option<&str>) -> Parts {
        let mut builder = Request::builder();
        if let Some(value) = header {
            builder = builder.header(AUTHORIZATION, value);
        }
        builder.body(()).unwrap().into_parts().0
    }

    fn lazy_pool() -> sqlx::PgPool {
        PgPoolOptions::new()
            .acquire_timeout(std::time::Duration::from_millis(200))
            .connect_lazy("postgres://127.0.0.1:1/none")
            .unwrap()
    }

    #[test]
    fn presented_key_reads_only_a_bearer_token() {
        assert_eq!(presented_key(&parts(None)), None);
        assert_eq!(presented_key(&parts(Some("bearer local-key"))), None);
        assert_eq!(presented_key(&parts(Some("Basic local-key"))), None);
        assert_eq!(presented_key(&parts(Some("Bearer"))), None);
        assert_eq!(
            presented_key(&parts(Some("Bearer local-key"))),
            Some("local-key")
        );
    }

    #[tokio::test]
    async fn a_missing_or_non_bearer_token_is_unauthorized() {
        let tenants = Tenants::new(lazy_pool(), "dev-pepper");
        for header in [
            None,
            Some("bearer local-key"),
            Some("Basic local-key"),
            Some("Bearer"),
        ] {
            let err = tenant_from_parts(&parts(header), &tenants)
                .await
                .unwrap_err();
            assert_eq!(err, AppError::Unauthorized);
        }
    }
}
