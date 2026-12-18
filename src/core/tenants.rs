use std::error::Error;

use hmac::{Hmac, Mac};
use sha2::Sha256;
use sqlx::PgPool;

use super::hex;
use crate::error::{AppError, database};

type Signer = Hmac<Sha256>;

pub(crate) const LOCAL_ID: &str = "local";

#[derive(Clone)]
pub(crate) struct Tenants {
    pool: PgPool,
    pepper: String,
}

#[derive(sqlx::FromRow)]
struct StoredTenant {
    id: String,
    key_hash: String,
}

enum Registration {
    Ready,
    Stored,
    Conflict,
}

impl Tenants {
    pub(crate) fn new(pool: PgPool, pepper: &str) -> Self {
        Self {
            pool,
            pepper: pepper.to_owned(),
        }
    }

    pub(crate) async fn ensure_local(&self, api_key: &str) -> Result<(), Box<dyn Error>> {
        if api_key.trim().is_empty() {
            return Err("SHERIFF_API_KEY is required".into());
        }
        let hash = key_hash(api_key, &self.pepper);
        if self.insert_local(&hash).await? {
            return Ok(());
        }
        self.warn_when_local_differs(&hash).await
    }

    pub(crate) async fn id_for_key(&self, api_key: &str) -> Result<Option<String>, AppError> {
        if api_key.is_empty() {
            return Ok(None);
        }
        let hash = key_hash(api_key, &self.pepper);
        sqlx::query_scalar("SELECT id FROM tenants WHERE key_hash = $1")
            .bind(hash)
            .fetch_optional(&self.pool)
            .await
            .map_err(|err| database("looking up a tenant", err))
    }

    pub(crate) async fn register(&self, id: &str, api_key: &str) -> Result<(), AppError> {
        checked_id(id)?;
        checked_key(api_key)?;
        let hash = key_hash(api_key, &self.pepper);
        match self.registration(id, &hash).await? {
            Registration::Stored => Ok(()),
            Registration::Conflict => Err(AppError::TenantConflict),
            Registration::Ready => self.insert_row(id, &hash).await,
        }
    }

    pub(crate) async fn remove(&self, id: &str) -> Result<(), AppError> {
        let removed = sqlx::query("DELETE FROM tenants WHERE id = $1")
            .bind(id)
            .execute(&self.pool)
            .await
            .map_err(|err| database("deleting a tenant", err))?;
        if removed.rows_affected() == 0 {
            Err(AppError::TenantNotFound)
        } else {
            Ok(())
        }
    }
}

fn checked_id(id: &str) -> Result<(), AppError> {
    if id != LOCAL_ID && id_chars(id) {
        Ok(())
    } else {
        Err(AppError::InvalidTenantId)
    }
}

fn id_chars(id: &str) -> bool {
    let mut chars = id.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    first.is_ascii_alphanumeric() && chars.all(id_char)
}

fn id_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || ch == '_' || ch == '-'
}

fn checked_key(api_key: &str) -> Result<(), AppError> {
    if api_key.trim().is_empty() {
        Err(AppError::TenantKeyRequired)
    } else if api_key.chars().count() < 32 {
        Err(AppError::TenantKeyTooShort)
    } else {
        Ok(())
    }
}

fn key_hash(api_key: &str, pepper: &str) -> String {
    let mut mac = Signer::new_from_slice(pepper.as_bytes()).expect("pepper");
    mac.update(api_key.as_bytes());
    hex::encode(&mac.finalize().into_bytes())
}

fn classify(rows: &[StoredTenant], id: &str, hash: &str) -> Registration {
    match rows {
        [row] if row.id == id && row.key_hash == hash => Registration::Stored,
        [] => Registration::Ready,
        _ => Registration::Conflict,
    }
}

impl Tenants {
    async fn insert_local(&self, hash: &str) -> Result<bool, Box<dyn Error>> {
        let inserted = sqlx::query(
            "INSERT INTO tenants (id, key_hash)
             VALUES ($1, $2)
             ON CONFLICT (id) DO NOTHING",
        )
        .bind(LOCAL_ID)
        .bind(hash)
        .execute(&self.pool)
        .await
        .map_err(store_local_error)?;
        Ok(inserted.rows_affected() > 0)
    }

    async fn warn_when_local_differs(&self, hash: &str) -> Result<(), Box<dyn Error>> {
        let stored: Option<String> =
            sqlx::query_scalar("SELECT key_hash FROM tenants WHERE id = $1")
                .bind(LOCAL_ID)
                .fetch_optional(&self.pool)
                .await?;
        if stored.as_deref() != Some(hash) {
            tracing::warn!(
                "leaving the stored local key because it does not match SHERIFF_API_KEY"
            );
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn rotate_local_key(&self, api_key: &str) -> Result<(), Box<dyn Error>> {
        let hash = key_hash(api_key, &self.pepper);
        sqlx::query("UPDATE tenants SET key_hash = $2 WHERE id = $1")
            .bind(LOCAL_ID)
            .bind(hash)
            .execute(&self.pool)
            .await
            .map_err(store_local_error)?;
        Ok(())
    }

    async fn registration(&self, id: &str, hash: &str) -> Result<Registration, AppError> {
        let rows: Vec<StoredTenant> =
            sqlx::query_as("SELECT id, key_hash FROM tenants WHERE id = $1 OR key_hash = $2")
                .bind(id)
                .bind(hash)
                .fetch_all(&self.pool)
                .await
                .map_err(|err| database("reading a tenant", err))?;
        Ok(classify(&rows, id, hash))
    }

    async fn insert_row(&self, id: &str, hash: &str) -> Result<(), AppError> {
        let inserted = sqlx::query("INSERT INTO tenants (id, key_hash) VALUES ($1, $2)")
            .bind(id)
            .bind(hash)
            .execute(&self.pool)
            .await;
        match inserted {
            Ok(_) => Ok(()),
            Err(err) if unique_violation(&err) => self.confirm_same(id, hash).await,
            Err(err) => Err(database("adding a tenant", err)),
        }
    }

    async fn confirm_same(&self, id: &str, hash: &str) -> Result<(), AppError> {
        match self.registration(id, hash).await? {
            Registration::Stored => Ok(()),
            Registration::Ready | Registration::Conflict => Err(AppError::TenantConflict),
        }
    }
}

fn unique_violation(err: &sqlx::Error) -> bool {
    err.as_database_error()
        .is_some_and(|db| db.is_unique_violation())
}

fn store_local_error(err: sqlx::Error) -> Box<dyn Error> {
    if unique_violation(&err) {
        return "SHERIFF_API_KEY is already used by another tenant".into();
    }
    err.into()
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use sqlx::PgPool;
    use sqlx::postgres::PgPoolOptions;

    use super::*;

    const PEPPER: &str = "dev-pepper";

    #[test]
    fn key_hash_is_hmac_sha256_with_the_pepper() {
        assert_eq!(
            key_hash("abc", PEPPER),
            "54faa9b248d29bdf3334f39febeb1e085cc11a7ef6a24c60489d7e794d4a76b3"
        );
        assert_ne!(key_hash("abc", PEPPER), key_hash("abc", "other-pepper"));
    }

    #[test]
    fn a_tenant_id_uses_letters_digits_underscore_or_dash() {
        for id in ["", "local", "-a", "_a", "a b", "a!", "a.b", "ü"] {
            assert_eq!(checked_id(id), Err(AppError::InvalidTenantId));
        }
        for id in ["a", "A", "9", "Acme_1", "a-b", "9a"] {
            assert_eq!(checked_id(id), Ok(()));
        }
    }

    #[test]
    fn a_key_keeps_spaces_when_it_has_other_characters() {
        assert_eq!(checked_key(""), Err(AppError::TenantKeyRequired));
        assert_eq!(checked_key(" \n\t "), Err(AppError::TenantKeyRequired));
        assert_eq!(checked_key(" a "), Err(AppError::TenantKeyTooShort));
        assert_eq!(
            checked_key(&"k".repeat(31)),
            Err(AppError::TenantKeyTooShort)
        );
        assert_eq!(checked_key(&"k".repeat(32)), Ok(()));
        assert_eq!(
            checked_key(&"é".repeat(31)),
            Err(AppError::TenantKeyTooShort)
        );
        assert_eq!(checked_key(&"é".repeat(32)), Ok(()));
        let spaced = format!(" {} ", "k".repeat(32));
        assert_eq!(checked_key(&spaced), Ok(()));
        assert_ne!(key_hash(&spaced, PEPPER), key_hash(spaced.trim(), PEPPER));
    }

    #[tokio::test]
    async fn a_bad_id_or_blank_key_fails_before_the_database() {
        let tenants = Tenants::new(lazy_pool(), PEPPER);
        assert_eq!(
            tenants.register("local", "key").await.unwrap_err(),
            AppError::InvalidTenantId
        );
        assert_eq!(
            tenants.register("", "key").await.unwrap_err(),
            AppError::InvalidTenantId
        );
        assert_eq!(
            tenants.register("acme!", "key").await.unwrap_err(),
            AppError::InvalidTenantId
        );
        assert_eq!(
            tenants.register("acme", " ").await.unwrap_err(),
            AppError::TenantKeyRequired
        );
        assert_eq!(
            tenants.register("acme", &"k".repeat(31)).await.unwrap_err(),
            AppError::TenantKeyTooShort
        );
        assert_eq!(tenants.id_for_key("").await.unwrap(), None);
        let err = tenants.ensure_local("  ").await.unwrap_err();
        assert!(err.to_string().contains("SHERIFF_API_KEY"));
    }

    #[tokio::test]
    #[ignore = "needs a disposable database at DATABASE_URL"]
    async fn a_registered_key_reads_and_writes_only_that_tenant() {
        let pool = crate::core::local_db::pool().await;
        let url = std::env::var("DATABASE_URL").unwrap();
        let prior = local_hash(&pool).await.unwrap();
        let nonce = uuid::Uuid::new_v4().simple().to_string();
        let names = Names::new(&nonce);
        let _restore = RestoreLocal {
            url,
            prior,
            ours: key_hash(&names.local_key, PEPPER),
            ids: vec![
                names.second.clone(),
                names.spaced.clone(),
                names.other.clone(),
            ],
            marker: names.marker.clone(),
            hook: names.hook.clone(),
        };
        exercise(&pool, &names).await.unwrap();
    }

    struct Names {
        local_key: String,
        second: String,
        second_key: String,
        spaced: String,
        spaced_key: String,
        other: String,
        other_key: String,
        marker: String,
        hook: String,
    }

    impl Names {
        fn new(nonce: &str) -> Self {
            Self {
                local_key: format!("local-{nonce}"),
                second: format!("t{nonce}"),
                second_key: format!("second-{nonce}"),
                spaced: format!("s{nonce}"),
                spaced_key: format!(" {nonce} "),
                other: format!("u{nonce}"),
                other_key: format!("other-{nonce}"),
                marker: format!("m{nonce}"),
                hook: format!("https://1.1.1.1/{nonce}"),
            }
        }
    }

    struct RestoreLocal {
        url: String,
        prior: Option<String>,
        ours: String,
        ids: Vec<String>,
        marker: String,
        hook: String,
    }

    impl Drop for RestoreLocal {
        fn drop(&mut self) {
            let url = self.url.clone();
            let prior = self.prior.clone();
            let ours = self.ours.clone();
            let ids = self.ids.clone();
            let marker = self.marker.clone();
            let hook = self.hook.clone();
            let handle = std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("cleanup runtime");
                runtime.block_on(cleanup_url(&url, prior, &ours, &ids, &marker, &hook));
            });
            if handle.join().is_err() && !std::thread::panicking() {
                panic!("tenant cleanup failed");
            }
        }
    }

    async fn cleanup_url(
        url: &str,
        prior: Option<String>,
        ours: &str,
        ids: &[String],
        marker: &str,
        hook: &str,
    ) {
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(url)
            .await
            .expect("cleanup pool");
        cleanup(&pool, prior, ours, ids, marker, hook).await;
    }

    async fn cleanup(
        pool: &PgPool,
        prior: Option<String>,
        ours: &str,
        ids: &[String],
        marker: &str,
        hook: &str,
    ) {
        for id in ids {
            crate::core::local_db::clear(pool, id).await;
            sqlx::query("DELETE FROM tenants WHERE id = $1")
                .bind(id)
                .execute(pool)
                .await
                .unwrap();
        }
        sqlx::query(
            "DELETE FROM decisions WHERE message_id IN (
                SELECT id FROM messages WHERE tenant_id = 'local' AND client_message_id = $1
            )",
        )
        .bind(marker)
        .execute(pool)
        .await
        .unwrap();
        sqlx::query("DELETE FROM messages WHERE tenant_id = 'local' AND client_message_id = $1")
            .bind(marker)
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM webhook_endpoints WHERE tenant_id = 'local' AND url = $1")
            .bind(hook)
            .execute(pool)
            .await
            .unwrap();
        match prior {
            Some(hash) => {
                sqlx::query("UPDATE tenants SET key_hash = $1 WHERE id = 'local'")
                    .bind(hash)
                    .execute(pool)
                    .await
                    .unwrap();
            }
            None => {
                sqlx::query("DELETE FROM tenants WHERE id = 'local' AND key_hash = $1")
                    .bind(ours)
                    .execute(pool)
                    .await
                    .unwrap();
            }
        }
    }

    fn lazy_pool() -> PgPool {
        PgPoolOptions::new()
            .acquire_timeout(std::time::Duration::from_millis(200))
            .connect_lazy("postgres://127.0.0.1:1/none")
            .unwrap()
    }

    async fn local_hash(pool: &PgPool) -> Result<Option<String>, sqlx::Error> {
        sqlx::query_scalar("SELECT key_hash FROM tenants WHERE id = 'local'")
            .fetch_optional(pool)
            .await
    }

    async fn local_row(pool: &PgPool) -> Result<Option<(String, String)>, sqlx::Error> {
        sqlx::query_as("SELECT key_hash, xmin::text FROM tenants WHERE id = 'local'")
            .fetch_optional(pool)
            .await
    }

    async fn local_version(pool: &PgPool) -> Result<(String, String), sqlx::Error> {
        sqlx::query_as("SELECT key_hash, xmin::text FROM tenants WHERE id = 'local'")
            .fetch_one(pool)
            .await
    }

    async fn stored_hash(pool: &PgPool, id: &str) -> Result<Option<String>, sqlx::Error> {
        sqlx::query_scalar("SELECT key_hash FROM tenants WHERE id = $1")
            .bind(id)
            .fetch_optional(pool)
            .await
    }

    async fn exercise(pool: &PgPool, names: &Names) -> Result<(), Box<dyn Error>> {
        let tenants = Tenants::new(pool.clone(), PEPPER);
        let existing = local_row(pool).await?;
        tenants
            .ensure_local(&names.local_key)
            .await
            .map_err(|err| err.to_string())?;
        if let Some(version) = existing {
            assert_eq!(local_version(pool).await?, version);
        }
        tenants
            .rotate_local_key(&names.local_key)
            .await
            .map_err(|err| err.to_string())?;
        let hash = key_hash(&names.local_key, PEPPER);
        let version = local_version(pool).await?;
        assert_eq!(version.0, hash);
        tenants
            .ensure_local(&names.local_key)
            .await
            .map_err(|err| err.to_string())?;
        assert_eq!(local_version(pool).await?, version);
        tenants.register(&names.second, &names.second_key).await?;
        tenants.register(&names.second, &names.second_key).await?;
        assert_eq!(tenant_count(pool, &names.second).await?, 1);
        assert_eq!(
            stored_hash(pool, &names.second).await?.as_deref(),
            Some(key_hash(&names.second_key, PEPPER).as_str())
        );
        assert_eq!(
            tenants.id_for_key(&names.local_key).await?.as_deref(),
            Some(LOCAL_ID)
        );
        assert_eq!(
            tenants.id_for_key(&names.second_key).await?.as_deref(),
            Some(names.second.as_str())
        );
        assert_eq!(tenants.id_for_key("wrong-key").await?, None);
        assert_eq!(
            tenants
                .register(&names.second, &names.other_key)
                .await
                .unwrap_err(),
            AppError::TenantConflict
        );
        assert_eq!(
            tenants
                .register(&names.other, &names.second_key)
                .await
                .unwrap_err(),
            AppError::TenantConflict
        );
        assert_eq!(tenant_count(pool, &names.other).await?, 0);
        assert_eq!(
            stored_hash(pool, &names.second).await?.as_deref(),
            Some(key_hash(&names.second_key, PEPPER).as_str())
        );
        tenants
            .ensure_local(&names.second_key)
            .await
            .map_err(|err| err.to_string())?;
        assert_eq!(local_version(pool).await?, version);
        tenants.register(&names.spaced, &names.spaced_key).await?;
        assert_eq!(
            tenants.id_for_key(&names.spaced_key).await?.as_deref(),
            Some(names.spaced.as_str())
        );
        assert_eq!(tenants.id_for_key(names.spaced_key.trim()).await?, None);
        isolate(pool, &names.second, &names.marker, &names.hook).await?;
        Ok(())
    }

    async fn tenant_count(pool: &PgPool, id: &str) -> Result<i64, sqlx::Error> {
        sqlx::query_scalar("SELECT COUNT(*) FROM tenants WHERE id = $1")
            .bind(id)
            .fetch_one(pool)
            .await
    }

    async fn isolate(
        pool: &PgPool,
        right: &str,
        marker: &str,
        local_hook: &str,
    ) -> Result<(), AppError> {
        let room = format!("room-{marker}");
        let right_body = format!("{marker}-right");
        let right_hook = format!("https://1.1.1.1/{right}");
        let mut connection = pool
            .acquire()
            .await
            .map_err(|err| database("saving a message", err))?;
        let left_message = crate::core::messages::insert(
            &mut connection,
            LOCAL_ID,
            &incoming(&room, marker),
            true,
        )
        .await?;
        let crossed = crate::core::decisions::insert_pending(
            &mut connection,
            right,
            LOCAL_ID,
            &[left_message.row_id],
        )
        .await;
        assert!(matches!(crossed, Err(AppError::Database { .. })));
        let right_message = crate::core::messages::insert(
            &mut connection,
            right,
            &incoming(&room, &right_body),
            true,
        )
        .await?;
        crate::core::decisions::insert_pending(
            &mut connection,
            LOCAL_ID,
            LOCAL_ID,
            &[left_message.row_id],
        )
        .await?;
        crate::core::decisions::insert_pending(
            &mut connection,
            right,
            right,
            &[right_message.row_id],
        )
        .await?;
        drop(connection);
        let metrics = crate::metrics::Metrics::new().unwrap();
        let webhooks = crate::core::webhooks::Webhooks::new(pool.clone(), metrics).unwrap();
        webhooks.register(LOCAL_ID, local_hook).await?;
        webhooks.register(right, &right_hook).await?;
        read_messages(
            pool,
            right,
            &room,
            marker,
            &right_body,
            right_message.row_id,
        )
        .await?;
        read_decisions(pool, right, &room, marker, &right_body).await?;
        read_webhooks(pool, right, local_hook, &right_hook)
            .await
            .map_err(|err| database("loading webhook endpoints", err))?;
        Ok(())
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

    async fn read_messages(
        pool: &PgPool,
        right: &str,
        room: &str,
        marker: &str,
        right_body: &str,
        right_row: i64,
    ) -> Result<(), AppError> {
        let messages = crate::core::messages::Messages::new(pool.clone(), 30);
        let left_room = messages.room(LOCAL_ID, room).await?;
        let right_room = messages.room(right, room).await?;
        assert_eq!(left_room.len(), 1);
        assert_eq!(left_room[0].text, marker);
        assert_eq!(right_room.len(), 1);
        assert_eq!(right_room[0].text, right_body);
        assert!(messages.get_many(LOCAL_ID, &[right_row]).await?.is_empty());
        let own = messages.get_many(right, &[right_row]).await?;
        assert_eq!(own.len(), 1);
        assert_eq!(own[0].text, right_body);
        Ok(())
    }

    async fn read_decisions(
        pool: &PgPool,
        right: &str,
        room: &str,
        marker: &str,
        right_body: &str,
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
            .list(LOCAL_ID, room, &[], None, None, None, 50)
            .await?;
        let right_rows = decisions
            .list(right, room, &[], None, None, None, 50)
            .await?;
        assert_eq!(left_rows.len(), 1);
        assert_eq!(left_rows[0].client_message_id, marker);
        assert_eq!(right_rows.len(), 1);
        assert_eq!(right_rows[0].client_message_id, right_body);
        let crossed = decisions
            .list(
                LOCAL_ID,
                room,
                &[right_body.to_owned()],
                None,
                None,
                None,
                50,
            )
            .await?;
        assert!(crossed.is_empty());
        Ok(())
    }

    async fn read_webhooks(
        pool: &PgPool,
        right: &str,
        local_hook: &str,
        right_hook: &str,
    ) -> Result<(), sqlx::Error> {
        let left_urls = webhook_urls(pool, LOCAL_ID).await?;
        let right_urls = webhook_urls(pool, right).await?;
        assert!(left_urls.iter().any(|url| url == local_hook));
        assert_eq!(right_urls, vec![right_hook.to_owned()]);
        assert!(!right_urls.iter().any(|url| url == local_hook));
        Ok(())
    }

    async fn webhook_urls(pool: &PgPool, tenant: &str) -> Result<Vec<String>, sqlx::Error> {
        sqlx::query_scalar("SELECT url FROM webhook_endpoints WHERE tenant_id = $1 ORDER BY id")
            .bind(tenant)
            .fetch_all(pool)
            .await
    }
}
