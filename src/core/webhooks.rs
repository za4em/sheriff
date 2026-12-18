mod repository;

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::time::Duration;

use hmac::{Hmac, Mac};
use reqwest::Url;
use reqwest::header::CONTENT_TYPE;
use reqwest::redirect::Policy;
use serde::Serialize;
use sha2::Sha256;
use sqlx::PgPool;
use tokio::net::lookup_host;
use uuid::Uuid;

use super::decisions::Decision;
use super::hex;
use crate::error::AppError;
use crate::metrics::Metrics;

const SIGNATURE: &str = "X-Sheriff-Signature";
const TIMEOUT: Duration = Duration::from_secs(5);
const MAX_ENDPOINTS: i64 = 10;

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
        let http = reqwest::Client::builder()
            .redirect(Policy::none())
            .timeout(TIMEOUT)
            .build()?;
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
        let parsed = require_url(url)?;
        if repository::count(&self.pool, tenant).await? >= MAX_ENDPOINTS {
            return Err(AppError::WebhookLimit);
        }
        public_addresses(&parsed).await?;
        let secret = Uuid::new_v4().simple().to_string();
        let id = repository::insert(&self.pool, tenant, &parsed.url, &secret).await?;
        Ok(RegisteredEndpoint {
            id,
            url: parsed.url,
            secret,
        })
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
        if guard_stored(&endpoint.url).await.is_err() {
            tracing::error!(url = %endpoint.url, "webhook url was refused");
            self.metrics.webhook_failed();
            return;
        }
        let Some(signature) = sign(&endpoint.secret, body) else {
            tracing::error!(url = %endpoint.url, "webhook body could not be signed");
            self.metrics.webhook_failed();
            return;
        };
        self.send_signed(&endpoint.url, &signature, body).await;
    }

    async fn send_signed(&self, url: &str, signature: &str, body: &[u8]) {
        match self
            .http
            .post(url)
            .header(SIGNATURE, signature)
            .header(CONTENT_TYPE, "application/json")
            .body(body.to_vec())
            .send()
            .await
        {
            Ok(response) if response.status().is_success() => {}
            Ok(response) => {
                tracing::error!(
                    url = %url,
                    status = %response.status(),
                    "webhook delivery failed"
                );
                self.metrics.webhook_failed();
            }
            Err(err) => {
                tracing::error!(url = %url, error = %err, "webhook delivery failed");
                self.metrics.webhook_failed();
            }
        }
    }
}

struct ParsedWebhook {
    url: String,
    host: String,
    port: u16,
}

fn require_url(raw: &str) -> Result<ParsedWebhook, AppError> {
    let url = raw.trim();
    if url.is_empty() {
        return Err(AppError::WebhookUrlRequired);
    }
    let parsed = Url::parse(url).map_err(|_| AppError::WebhookUrlInvalid)?;
    let host = webhook_host(&parsed, url)?;
    let port = parsed
        .port_or_known_default()
        .ok_or(AppError::WebhookUrlInvalid)?;
    Ok(ParsedWebhook {
        url: url.to_owned(),
        host,
        port,
    })
}

fn webhook_host(url: &Url, raw: &str) -> Result<String, AppError> {
    if url.scheme() != "https" || has_userinfo(raw) {
        return Err(AppError::WebhookUrlInvalid);
    }
    let host = url.host_str().ok_or(AppError::WebhookUrlInvalid)?;
    if !host.contains('.') {
        return Err(AppError::WebhookUrlInvalid);
    }
    Ok(host.to_owned())
}

fn has_userinfo(raw: &str) -> bool {
    let Some((_, rest)) = raw.split_once("://") else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or(rest);
    authority.contains('@')
}

async fn guard_stored(url: &str) -> Result<(), AppError> {
    let parsed = require_url(url)?;
    public_addresses(&parsed).await
}

async fn public_addresses(parsed: &ParsedWebhook) -> Result<(), AppError> {
    let looked_up = lookup_host((parsed.host.as_str(), parsed.port)).await;
    let Ok(addresses) = looked_up else {
        return Err(AppError::WebhookUrlInvalid);
    };
    let mut found = false;
    for address in addresses {
        found = true;
        if refused_ip(address.ip()) {
            return Err(AppError::WebhookUrlInvalid);
        }
    }
    if found {
        Ok(())
    } else {
        Err(AppError::WebhookUrlInvalid)
    }
}

fn refused_ip(ip: IpAddr) -> bool {
    match plain_ip(ip) {
        IpAddr::V4(addr) => v4_refused(addr),
        IpAddr::V6(addr) => v6_refused(addr),
    }
}

fn plain_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(addr) => addr.to_ipv4_mapped().map(IpAddr::V4).unwrap_or(ip),
        IpAddr::V4(_) => ip,
    }
}

fn v4_refused(addr: Ipv4Addr) -> bool {
    addr.is_loopback()
        || addr.is_unspecified()
        || addr.is_link_local()
        || addr.is_private()
        || addr.is_multicast()
}

fn v6_refused(addr: Ipv6Addr) -> bool {
    addr.is_loopback()
        || addr.is_unspecified()
        || addr.is_unicast_link_local()
        || addr.is_unique_local()
        || addr.is_multicast()
}

fn sign(secret: &str, body: &[u8]) -> Option<String> {
    let mut mac = Signer::new_from_slice(secret.as_bytes()).ok()?;
    mac.update(body);
    let digest = mac.finalize().into_bytes();
    Some(hex::encode(&digest))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn url_must_be_https_on_a_dotted_host_without_userinfo() {
        assert!(matches!(
            require_url("  "),
            Err(AppError::WebhookUrlRequired)
        ));
        assert!(matches!(
            require_url("example.com/hook"),
            Err(AppError::WebhookUrlInvalid)
        ));
        assert!(matches!(
            require_url("http://example.com/hook"),
            Err(AppError::WebhookUrlInvalid)
        ));
        assert!(matches!(
            require_url("https://user:pass@example.com/hook"),
            Err(AppError::WebhookUrlInvalid)
        ));
        assert!(matches!(
            require_url("https://user@example.com/hook"),
            Err(AppError::WebhookUrlInvalid)
        ));
        assert!(matches!(
            require_url("https://@example.com/hook"),
            Err(AppError::WebhookUrlInvalid)
        ));
        assert!(matches!(
            require_url("https://postgres/hook"),
            Err(AppError::WebhookUrlInvalid)
        ));
        assert!(matches!(
            require_url("https://localhost/hook"),
            Err(AppError::WebhookUrlInvalid)
        ));
        let parsed = require_url("  https://example.com/hook  ").unwrap();
        assert_eq!(parsed.url, "https://example.com/hook");
        assert_eq!(parsed.host, "example.com");
        assert_eq!(parsed.port, 443);
        assert_eq!(
            require_url("https://example.com/hook?to=a@b").unwrap().host,
            "example.com"
        );
    }

    #[test]
    fn refused_addresses_cover_each_private_range() {
        for ip in [
            "127.0.0.1",
            "0.0.0.0",
            "169.254.1.1",
            "10.1.2.3",
            "172.16.0.1",
            "192.168.0.1",
            "224.0.0.1",
            "::1",
            "::",
            "fe80::1",
            "fc00::1",
            "ff02::1",
            "::ffff:127.0.0.1",
            "::ffff:10.0.0.1",
        ] {
            assert!(refused_ip(ip.parse().unwrap()), "{ip}");
        }
        assert!(!refused_ip("1.1.1.1".parse().unwrap()));
        assert!(!refused_ip("2606:4700:4700::1111".parse().unwrap()));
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
        format!("https://1.1.1.1/{tenant}")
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
