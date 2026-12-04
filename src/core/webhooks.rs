mod repository;

use std::time::Duration;

use hmac::{Hmac, Mac};
use reqwest::header::CONTENT_TYPE;
use serde::Serialize;
use sha2::Sha256;
use sqlx::PgPool;
use uuid::Uuid;

use super::decisions::Decision;
use crate::error::AppError;
use crate::metrics::Metrics;

const SIGNATURE: &str = "X-Sheriff-Signature";
const TIMEOUT: Duration = Duration::from_secs(5);

type Signer = Hmac<Sha256>;

#[derive(Debug, Serialize)]
pub(crate) struct RegisteredEndpoint {
    pub(crate) id: i64,
    pub(crate) url: String,
    pub(crate) secret: String,
}

#[derive(Clone)]
pub(crate) struct Webhooks {
    pool: PgPool,
    http: reqwest::Client,
    metrics: Metrics,
}

impl Webhooks {
    pub(crate) fn new(pool: PgPool, metrics: Metrics) -> Result<Self, reqwest::Error> {
        let http = reqwest::Client::builder().timeout(TIMEOUT).build()?;
        Ok(Self {
            pool,
            http,
            metrics,
        })
    }

    pub(crate) async fn register(
        &self,
        tenant: &str,
        url: &str,
    ) -> Result<RegisteredEndpoint, AppError> {
        let url = require_url(url)?;
        let secret = Uuid::new_v4().simple().to_string();
        let id = repository::insert(&self.pool, tenant, &url, &secret).await?;
        Ok(RegisteredEndpoint { id, url, secret })
    }

    pub(crate) async fn deliver_decision(
        &self,
        tenant: &str,
        decision: &Decision,
    ) -> Result<(), AppError> {
        let endpoints = repository::endpoints(&self.pool, tenant).await?;
        let body = serde_json::to_vec(decision).map_err(|err| {
            tracing::error!(error = %err, "webhook body could not be encoded");
            AppError::WebhookEncode
        })?;
        for endpoint in endpoints {
            self.post(&endpoint, &body).await;
        }
        Ok(())
    }

    async fn post(&self, endpoint: &repository::Endpoint, body: &[u8]) {
        let Some(signature) = sign(&endpoint.secret, body) else {
            tracing::error!(url = %endpoint.url, "webhook body could not be signed");
            self.metrics.webhook_failed();
            return;
        };
        match self
            .http
            .post(&endpoint.url)
            .header(SIGNATURE, signature)
            .header(CONTENT_TYPE, "application/json")
            .body(body.to_vec())
            .send()
            .await
        {
            Ok(response) if response.status().is_success() => {}
            Ok(response) => {
                tracing::error!(
                    url = %endpoint.url,
                    status = %response.status(),
                    "webhook delivery failed"
                );
                self.metrics.webhook_failed();
            }
            Err(err) => {
                tracing::error!(url = %endpoint.url, error = %err, "webhook delivery failed");
                self.metrics.webhook_failed();
            }
        }
    }
}

fn require_url(url: &str) -> Result<String, AppError> {
    let url = url.trim();
    if url.is_empty() {
        return Err(AppError::WebhookUrlRequired);
    }
    if !(url.starts_with("https://") || url.starts_with("http://")) {
        return Err(AppError::WebhookUrlInvalid);
    }
    Ok(url.to_owned())
}

fn sign(secret: &str, body: &[u8]) -> Option<String> {
    let mut mac = Signer::new_from_slice(secret.as_bytes()).ok()?;
    mac.update(body);
    let digest = mac.finalize().into_bytes();
    Some(hex_encode(&digest))
}

fn hex_encode(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(DIGITS[(byte >> 4) as usize] as char);
        out.push(DIGITS[(byte & 0x0f) as usize] as char);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn url_must_be_present_and_absolute() {
        assert!(matches!(
            require_url("  "),
            Err(AppError::WebhookUrlRequired)
        ));
        assert!(matches!(
            require_url("example.com/hook"),
            Err(AppError::WebhookUrlInvalid)
        ));
        assert_eq!(
            require_url("  https://example.com/hook  ").unwrap(),
            "https://example.com/hook"
        );
        assert_eq!(
            require_url("http://example.com/hook").unwrap(),
            "http://example.com/hook"
        );
    }

    #[tokio::test]
    #[ignore = "needs a disposable database at DATABASE_URL"]
    async fn a_second_tenant_cannot_read_or_write_the_other_tenants_rows() {
        let pool = crate::core::local_db::pool().await;
        let left = unique_id("left");
        let right = unique_id("right");
        let room = unique_id("room");
        let outcome = isolate(&pool, &left, &right, &room).await;
        crate::core::local_db::clear(&pool, &left).await;
        crate::core::local_db::clear(&pool, &right).await;
        outcome.unwrap();
    }

    #[test]
    fn signature_is_hex_hmac_sha256() {
        let signature = sign("secret", b"body").unwrap();
        assert_eq!(
            signature,
            "dc46983557fea127b43af721467eb9b3fde2338fe3e14f51952aa8478c13d355"
        );
        assert_ne!(sign("other", b"body").unwrap(), signature);
    }

    fn unique_id(prefix: &str) -> String {
        format!("{prefix}-{}", uuid::Uuid::new_v4().simple())
    }

    fn incoming(room: &str, body: &str) -> crate::core::messages::IncomingMessage {
        crate::core::messages::IncomingMessage {
            client_message_id: body.to_owned(),
            room_id: room.to_owned(),
            user_id: "u".to_owned(),
            text: body.to_owned(),
            timestamp: 1,
            reply_to: None,
            meta: serde_json::json!({}),
        }
    }

    fn hook_url(tenant: &str) -> String {
        format!("https://hooks.example/{tenant}")
    }

    async fn isolate(
        pool: &sqlx::PgPool,
        left: &str,
        right: &str,
        room: &str,
    ) -> Result<(), AppError> {
        write_both(pool, left, right, room).await?;
        read_messages(pool, left, right, room).await?;
        read_decisions(pool, left, right, room).await?;
        read_webhooks(pool, left, right).await?;
        Ok(())
    }

    async fn write_both(
        pool: &sqlx::PgPool,
        left: &str,
        right: &str,
        room: &str,
    ) -> Result<(), AppError> {
        let mut connection = pool
            .acquire()
            .await
            .map_err(|err| crate::error::database("saving a message", err))?;
        let left_message = crate::core::messages::insert(
            &mut connection,
            left,
            &incoming(room, "left-body"),
            true,
        )
        .await?;
        let crossed = crate::core::decisions::insert_pending(
            &mut connection,
            right,
            left,
            &[left_message.row_id],
        )
        .await;
        assert!(matches!(crossed, Err(AppError::Database { .. })));
        let right_message = crate::core::messages::insert(
            &mut connection,
            right,
            &incoming(room, "right-body"),
            true,
        )
        .await?;
        crate::core::decisions::insert_pending(&mut connection, left, left, &[left_message.row_id])
            .await?;
        crate::core::decisions::insert_pending(
            &mut connection,
            right,
            right,
            &[right_message.row_id],
        )
        .await?;
        drop(connection);
        let webhooks =
            Webhooks::new(pool.clone(), crate::metrics::Metrics::new().unwrap()).unwrap();
        webhooks.register(left, &hook_url(left)).await?;
        webhooks.register(right, &hook_url(right)).await?;
        Ok(())
    }

    async fn read_messages(
        pool: &sqlx::PgPool,
        left: &str,
        right: &str,
        room: &str,
    ) -> Result<(), AppError> {
        let messages = crate::core::messages::Messages::new(pool.clone(), 30);
        let left_room = messages.room(left, room).await?;
        let right_room = messages.room(right, room).await?;
        assert_eq!(left_room.len(), 1);
        assert_eq!(left_room[0].text, "left-body");
        assert_eq!(right_room.len(), 1);
        assert_eq!(right_room[0].text, "right-body");
        let hidden = messages.get_many(left, &[right_room[0].row_id]).await?;
        assert!(hidden.is_empty());
        let own = messages.get_many(right, &[right_room[0].row_id]).await?;
        assert_eq!(own.len(), 1);
        assert_eq!(own[0].text, "right-body");
        Ok(())
    }

    async fn read_decisions(
        pool: &sqlx::PgPool,
        left: &str,
        right: &str,
        room: &str,
    ) -> Result<(), AppError> {
        let metrics = crate::metrics::Metrics::new().unwrap();
        let provider = crate::core::provider::Provider::from_config(
            crate::core::provider::ProviderConfig::Mock {
                latency: std::time::Duration::ZERO,
            },
        )
        .unwrap();
        let decisions =
            crate::core::decisions::Decisions::new(pool.clone(), provider, 0.8, metrics);
        let left_rows = decisions
            .list(left, room, &[], None, None, None, 50)
            .await?;
        let right_rows = decisions
            .list(right, room, &[], None, None, None, 50)
            .await?;
        assert_eq!(left_rows.len(), 1);
        assert_eq!(left_rows[0].client_message_id, "left-body");
        assert_eq!(right_rows.len(), 1);
        assert_eq!(right_rows[0].client_message_id, "right-body");
        let crossed = decisions
            .list(left, room, &["right-body".to_owned()], None, None, None, 50)
            .await?;
        assert!(crossed.is_empty());
        Ok(())
    }

    async fn read_webhooks(pool: &sqlx::PgPool, left: &str, right: &str) -> Result<(), AppError> {
        let left_hooks = super::repository::endpoints(pool, left).await?;
        let right_hooks = super::repository::endpoints(pool, right).await?;
        assert_eq!(left_hooks.len(), 1);
        assert_eq!(left_hooks[0].url, hook_url(left));
        assert_eq!(right_hooks.len(), 1);
        assert_eq!(right_hooks[0].url, hook_url(right));
        Ok(())
    }
}
