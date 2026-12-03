use axum::extract::FromRequestParts;
use axum::http::{header::AUTHORIZATION, request::Parts};

use crate::{app::App, error::AppError, tenants::Tenants};

#[derive(Debug)]
pub(crate) struct Tenant {
    pub(crate) id: String,
}

impl FromRequestParts<App> for Tenant {
    type Rejection = AppError;

    async fn from_request_parts(parts: &mut Parts, state: &App) -> Result<Self, Self::Rejection> {
        tenant_from_parts(parts, &state.tenants)
    }
}

fn tenant_from_parts(parts: &Parts, tenants: &Tenants) -> Result<Tenant, AppError> {
    let presented = presented_key(parts).ok_or(AppError::Unauthorized)?;
    let id = tenants
        .authenticate(presented)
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

    use super::*;

    fn tenants() -> Tenants {
        Tenants::parse("local-key".to_owned(), Some(r#"{"acme":"acme-key"}"#)).unwrap()
    }

    fn parts(header: Option<&str>) -> Parts {
        let mut builder = Request::builder();
        if let Some(value) = header {
            builder = builder.header(AUTHORIZATION, value);
        }
        builder.body(()).unwrap().into_parts().0
    }

    #[test]
    fn sheriff_api_key_authenticates_as_local() {
        let tenant = tenant_from_parts(&parts(Some("Bearer local-key")), &tenants()).unwrap();
        assert_eq!(tenant.id, "local");
    }

    #[test]
    fn a_second_tenant_authenticates_as_its_own_id() {
        let tenant = tenant_from_parts(&parts(Some("Bearer acme-key")), &tenants()).unwrap();
        assert_eq!(tenant.id, "acme");
    }

    #[test]
    fn a_missing_or_wrong_key_is_unauthorized() {
        let tenants = tenants();
        assert_eq!(
            tenant_from_parts(&parts(None), &tenants).unwrap_err(),
            AppError::Unauthorized
        );
        assert_eq!(
            tenant_from_parts(&parts(Some("Bearer nope")), &tenants).unwrap_err(),
            AppError::Unauthorized
        );
        assert_eq!(
            tenant_from_parts(&parts(Some("bearer local-key")), &tenants).unwrap_err(),
            AppError::Unauthorized
        );
        assert_eq!(
            tenant_from_parts(&parts(Some("Basic local-key")), &tenants).unwrap_err(),
            AppError::Unauthorized
        );
    }
}
