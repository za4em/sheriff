pub(crate) mod cache;
pub(crate) mod category;
pub(crate) mod decisions;
pub(crate) mod engine;
pub(crate) mod hex;
pub(crate) mod messages;
pub(crate) mod provider;
pub(crate) mod queue;
pub(crate) mod tenants;
pub(crate) mod webhooks;

pub(crate) use engine::Engine;

#[cfg(test)]
mod local_db {
    use sqlx::PgPool;
    use sqlx::postgres::PgPoolOptions;

    pub(crate) async fn pool() -> PgPool {
        let url = std::env::var("DATABASE_URL").unwrap();
        assert!(
            url.contains("localhost") || url.contains("127.0.0.1"),
            "refusing to write on a non-local database"
        );
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await
            .unwrap();
        sqlx::migrate!("./migrations").run(&pool).await.unwrap();
        pool
    }

    pub(crate) async fn clear(pool: &PgPool, tenant: &str) {
        sqlx::query("DELETE FROM decisions WHERE tenant_id = $1")
            .bind(tenant)
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM messages WHERE tenant_id = $1")
            .bind(tenant)
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM webhook_endpoints WHERE tenant_id = $1")
            .bind(tenant)
            .execute(pool)
            .await
            .unwrap();
    }
}
