use std::error::Error;
use std::fmt::{self, Display};

use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
};

use crate::core::provider::Fault;

#[derive(Debug, PartialEq)]
pub(crate) enum AppError {
    Unauthorized,
    Forbidden,
    InvalidMessage,
    MessageIncomplete { field: &'static str },
    UnknownCategory,
    WebhookUrlRequired,
    WebhookUrlInvalid,
    WebhookEncode,
    InvalidLimit,
    InvalidTenantId,
    TenantKeyRequired,
    TenantConflict,
    ScoreTimeout,
    TooManyMessages,
    MessageTooLong,
    TimestampOutOfRange,
    MessageConflict,
    TenantKeyTooShort,
    TenantNotFound,
    WebhookLimit,
    Database { action: &'static str },
    Queue { action: &'static str },
    Cache { action: &'static str },
    Provider(Fault),
}

pub(crate) fn database(action: &'static str, err: impl Display) -> AppError {
    tracing::error!(error = %err, "database failed while {action}");
    AppError::Database { action }
}

pub(crate) fn queue(action: &'static str, err: impl Display) -> AppError {
    tracing::error!(error = %err, "queue failed while {action}");
    AppError::Queue { action }
}

pub(crate) fn cache(action: &'static str, err: impl Display) -> AppError {
    tracing::error!(error = %err, "cache failed while {action}");
    AppError::Cache { action }
}

impl Display for AppError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&client_message(self))
    }
}

impl Error for AppError {}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        (status(&self), client_message(&self)).into_response()
    }
}

fn status(err: &AppError) -> StatusCode {
    match err {
        AppError::Unauthorized => StatusCode::UNAUTHORIZED,
        AppError::Forbidden => StatusCode::FORBIDDEN,
        AppError::TenantConflict => StatusCode::CONFLICT,
        AppError::InvalidMessage
        | AppError::MessageIncomplete { .. }
        | AppError::UnknownCategory
        | AppError::WebhookUrlRequired
        | AppError::WebhookUrlInvalid
        | AppError::InvalidLimit
        | AppError::InvalidTenantId
        | AppError::TenantKeyRequired => StatusCode::BAD_REQUEST,
        AppError::ScoreTimeout => StatusCode::GATEWAY_TIMEOUT,
        AppError::TooManyMessages => StatusCode::BAD_REQUEST,
        AppError::MessageTooLong => StatusCode::BAD_REQUEST,
        AppError::TimestampOutOfRange => StatusCode::BAD_REQUEST,
        AppError::MessageConflict => StatusCode::CONFLICT,
        AppError::TenantKeyTooShort => StatusCode::BAD_REQUEST,
        AppError::TenantNotFound => StatusCode::NOT_FOUND,
        AppError::WebhookLimit => StatusCode::BAD_REQUEST,
        AppError::WebhookEncode
        | AppError::Database { .. }
        | AppError::Queue { .. }
        | AppError::Cache { .. } => StatusCode::INTERNAL_SERVER_ERROR,
        AppError::Provider(_) => StatusCode::BAD_GATEWAY,
    }
}

fn client_message(err: &AppError) -> String {
    match err {
        AppError::Unauthorized => {
            "The API key is missing or wrong. Send Authorization: Bearer <key>.".to_owned()
        }
        AppError::Forbidden => "Only tenant local can add a tenant.".to_owned(),
        AppError::InvalidMessage => "Send a JSON array of messages.".to_owned(),
        AppError::MessageIncomplete { field } => {
            format!("A message needs a non-empty {field}.")
        }
        AppError::UnknownCategory => {
            "A category must be insult, bullying, grooming, hate, threat, scam, illegal_activity, doxxing, or spam.".to_owned()
        }
        AppError::WebhookUrlRequired => "A webhook URL is required.".to_owned(),
        AppError::WebhookUrlInvalid => {
            "A webhook URL must be https and a public host.".to_owned()
        }
        AppError::WebhookEncode => "A webhook body could not be encoded.".to_owned(),
        AppError::InvalidLimit => "A limit must be from 1 to 100.".to_owned(),
        AppError::InvalidTenantId => {
            "A tenant id starts with a letter or a digit. The rest is letters, digits, _, or -."
                .to_owned()
        }
        AppError::TenantKeyRequired => "A tenant needs an API key.".to_owned(),
        AppError::TenantConflict => "That tenant id or API key is already in use.".to_owned(),
        AppError::ScoreTimeout => "Scoring did not finish in time.".to_owned(),
        AppError::TooManyMessages => "A request can contain at most 100 messages.".to_owned(),
        AppError::MessageTooLong => "A message can contain at most 4000 characters.".to_owned(),
        AppError::TimestampOutOfRange => {
            "A message timestamp must be within 86400 seconds of now.".to_owned()
        }
        AppError::MessageConflict => {
            "That message_id is already stored with a different room_id, user_id, or text."
                .to_owned()
        }
        AppError::TenantKeyTooShort => {
            "A tenant API key must be at least 32 characters.".to_owned()
        }
        AppError::TenantNotFound => "No tenant has that id.".to_owned(),
        AppError::WebhookLimit => "A tenant can store 10 webhook URLs.".to_owned(),
        AppError::Database { action } => format!("The database failed while {action}."),
        AppError::Queue { action } => format!("The queue failed while {action}."),
        AppError::Cache { action } => format!("The cache failed while {action}."),
        AppError::Provider(fault) => {
            format!(
                "Could not decide on the message. {}",
                provider_reason(fault)
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use axum::http::StatusCode;
    use axum::response::IntoResponse;

    use super::AppError;

    #[test]
    fn tenant_registration_errors_use_client_statuses() {
        assert_eq!(status(AppError::Forbidden), StatusCode::FORBIDDEN);
        assert_eq!(status(AppError::InvalidTenantId), StatusCode::BAD_REQUEST);
        assert_eq!(status(AppError::TenantKeyRequired), StatusCode::BAD_REQUEST);
        assert_eq!(status(AppError::TenantKeyTooShort), StatusCode::BAD_REQUEST);
        assert_eq!(
            AppError::TenantKeyTooShort.to_string(),
            "A tenant API key must be at least 32 characters."
        );
        assert_eq!(status(AppError::TenantConflict), StatusCode::CONFLICT);
        assert_eq!(status(AppError::TenantNotFound), StatusCode::NOT_FOUND);
        assert_eq!(status(AppError::WebhookLimit), StatusCode::BAD_REQUEST);
    }

    #[test]
    fn message_limits_are_bad_requests_and_a_conflict_is_409() {
        assert_eq!(status(AppError::TooManyMessages), StatusCode::BAD_REQUEST);
        assert_eq!(status(AppError::MessageTooLong), StatusCode::BAD_REQUEST);
        assert_eq!(
            status(AppError::TimestampOutOfRange),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(status(AppError::MessageConflict), StatusCode::CONFLICT);
    }

    fn status(err: AppError) -> StatusCode {
        err.into_response().status()
    }
}

fn provider_reason(fault: &Fault) -> &'static str {
    match fault {
        Fault::RequestRejected => "The decision service did not accept the request.",
        Fault::BodyUnreadable => "The decision service response could not be read.",
        Fault::Upstream => "The decision service returned an error.",
        Fault::InvalidResponse => "The decision service response was not a set of probabilities.",
    }
}
