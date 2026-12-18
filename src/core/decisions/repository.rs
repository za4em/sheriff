use sqlx::PgPool;

use super::{CategoryScores, Decision, Status};
use crate::core::category::Action;
use crate::error::{AppError, database};

pub(crate) async fn insert_pending(
    connection: &mut sqlx::PgConnection,
    tenant: &str,
    group_id: &str,
    message_row_ids: &[i64],
) -> Result<Vec<i64>, AppError> {
    let mut ids = Vec::with_capacity(message_row_ids.len());
    for message_row_id in message_row_ids {
        let id: i64 = sqlx::query_scalar(
            r#"
            INSERT INTO decisions (tenant_id, message_id, status, group_id)
            VALUES ($1, $2, $3, $4)
            RETURNING id
            "#,
        )
        .bind(tenant)
        .bind(message_row_id)
        .bind(Status::Pending)
        .bind(group_id)
        .fetch_one(&mut *connection)
        .await
        .map_err(|err| database("opening a decision", err))?;
        ids.push(id);
    }
    Ok(ids)
}

pub(crate) async fn insert_windows(
    connection: &mut sqlx::PgConnection,
    group_id: &str,
    windows: &[Vec<i64>],
) -> Result<(), AppError> {
    for (position, message_ids) in windows.iter().enumerate() {
        sqlx::query(
            r#"
            INSERT INTO score_windows (group_id, position, message_ids)
            VALUES ($1, $2, $3)
            "#,
        )
        .bind(group_id)
        .bind(position as i32)
        .bind(message_ids)
        .execute(&mut *connection)
        .await
        .map_err(|err| database("saving a score window", err))?;
    }
    Ok(())
}

pub(super) async fn mark_ready(
    pool: &PgPool,
    decision_id: i64,
    chosen: Action,
    categories: &CategoryScores,
) -> Result<bool, AppError> {
    let mut tx = pool
        .begin()
        .await
        .map_err(|err| database("saving a decision (begin)", err))?;
    let saved = sqlx::query(
        r#"
        UPDATE decisions
        SET status = $2,
            action = $3,
            error = NULL,
            updated_at = now()
        WHERE id = $1
          AND status = $4
        "#,
    )
    .bind(decision_id)
    .bind(Status::Ready)
    .bind(chosen)
    .bind(Status::Pending)
    .execute(&mut *tx)
    .await
    .map_err(|err| database("saving a decision (update)", err))?;
    if saved.rows_affected() == 0 {
        return Ok(false);
    }
    insert_scores(&mut tx, decision_id, categories).await?;
    tx.commit()
        .await
        .map_err(|err| database("saving a decision (commit)", err))?;
    Ok(true)
}

pub(super) async fn mark_failed(
    pool: &PgPool,
    decision_id: i64,
    error: &str,
) -> Result<bool, AppError> {
    let saved = sqlx::query(
        r#"
        UPDATE decisions
        SET status = $2,
            action = NULL,
            error = $3,
            updated_at = now()
        WHERE id = $1
          AND status = $4
        "#,
    )
    .bind(decision_id)
    .bind(Status::Failed)
    .bind(error)
    .bind(Status::Pending)
    .execute(pool)
    .await
    .map_err(|err| database("marking a decision failed", err))?;
    Ok(saved.rows_affected() > 0)
}

pub(super) async fn list(
    pool: &PgPool,
    tenant: &str,
    room: &str,
    ids: &[String],
    user_id: Option<&str>,
    after: Option<i64>,
    category: Option<String>,
    threshold: f64,
    categories: &[String],
    limit: i64,
) -> Result<Vec<Decision>, AppError> {
    sqlx::query_as(
        r#"
        SELECT d.id,
               d.group_id,
               m.tenant_id,
               d.message_id,
               m.client_message_id,
               d.status,
               d.action,
               scores.categories,
               d.error
        FROM messages m
        JOIN decisions d ON d.message_id = m.id
        LEFT JOIN LATERAL (
            SELECT jsonb_object_agg(s.category, s.score) AS categories
            FROM decision_scores s
            WHERE s.decision_id = d.id
              AND s.category = ANY($8::text[])
        ) scores ON true
        WHERE m.tenant_id = $1
          AND m.room_id = $2
          AND m.retained
          AND (cardinality($3::text[]) = 0 OR m.client_message_id = ANY($3::text[]))
          AND ($4::text IS NULL OR m.user_id = $4)
          AND ($5::bigint IS NULL OR m.timestamp > $5)
          AND (
            $6::text IS NULL
            OR EXISTS (
                SELECT 1
                FROM decision_scores hit
                WHERE hit.decision_id = d.id
                  AND hit.category = $6
                  AND hit.score >= $7
            )
          )
        ORDER BY m.timestamp ASC, m.client_message_id ASC
        LIMIT $9
        "#,
    )
    .bind(tenant)
    .bind(room)
    .bind(ids)
    .bind(user_id)
    .bind(after)
    .bind(category)
    .bind(threshold)
    .bind(categories)
    .bind(limit)
    .fetch_all(pool)
    .await
    .map_err(|err| database("listing decisions", err))
}

pub(super) async fn get(pool: &PgPool, ids: &[i64]) -> Result<Vec<Decision>, AppError> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    sqlx::query_as(
        r#"
        SELECT d.id,
               d.group_id,
               d.tenant_id,
               d.message_id,
               m.client_message_id,
               d.status,
               d.action,
               scores.categories,
               d.error
        FROM unnest($1::bigint[]) WITH ORDINALITY AS wanted(id, ord)
        JOIN decisions d ON d.id = wanted.id
        JOIN messages m ON m.id = d.message_id
        LEFT JOIN LATERAL (
            SELECT jsonb_object_agg(category, score) AS categories
            FROM decision_scores
            WHERE decision_id = d.id
        ) scores ON true
        ORDER BY wanted.ord
        "#,
    )
    .bind(ids)
    .fetch_all(pool)
    .await
    .map_err(|err| database("reading decisions", err))
}

pub(super) async fn group(pool: &PgPool, group_id: &str) -> Result<Vec<Decision>, AppError> {
    sqlx::query_as(
        r#"
        SELECT d.id,
               d.group_id,
               d.tenant_id,
               d.message_id,
               m.client_message_id,
               d.status,
               d.action,
               scores.categories,
               d.error
        FROM decisions d
        JOIN messages m ON m.id = d.message_id
        LEFT JOIN LATERAL (
            SELECT jsonb_object_agg(category, score) AS categories
            FROM decision_scores
            WHERE decision_id = d.id
        ) scores ON true
        WHERE d.group_id = $1
        ORDER BY d.id
        "#,
    )
    .bind(group_id)
    .fetch_all(pool)
    .await
    .map_err(|err| database("reading decisions", err))
}

pub(super) async fn windows(pool: &PgPool, group_id: &str) -> Result<Vec<Vec<i64>>, AppError> {
    sqlx::query_scalar(
        r#"
        SELECT message_ids
        FROM score_windows
        WHERE group_id = $1
        ORDER BY position
        "#,
    )
    .bind(group_id)
    .fetch_all(pool)
    .await
    .map_err(|err| database("reading score windows", err))
}

pub(super) async fn refresh_pending(pool: &PgPool, group_id: &str) -> Result<(), AppError> {
    sqlx::query(
        r#"
        UPDATE decisions
        SET updated_at = now()
        WHERE group_id = $1
          AND status = $2
        "#,
    )
    .bind(group_id)
    .bind(Status::Pending)
    .execute(pool)
    .await
    .map_err(|err| database("refreshing a pending decision", err))?;
    Ok(())
}

pub(super) async fn claim_stale(
    pool: &PgPool,
    seconds: i64,
    limit: i64,
) -> Result<Vec<i64>, AppError> {
    sqlx::query_scalar(
        r#"
        WITH picked AS (
            SELECT group_id
            FROM decisions
            WHERE status = 'pending'
              AND updated_at < now() - make_interval(secs => $1)
            GROUP BY group_id
            ORDER BY MIN(updated_at)
            LIMIT $2
        ),
        claimed AS (
            UPDATE decisions AS d
            SET updated_at = now()
            WHERE d.status = 'pending'
              AND d.updated_at < now() - make_interval(secs => $1)
              AND d.group_id IN (SELECT group_id FROM picked)
            RETURNING d.id, d.group_id
        )
        SELECT MIN(id)
        FROM claimed
        GROUP BY group_id
        "#,
    )
    .bind(seconds as f64)
    .bind(limit)
    .fetch_all(pool)
    .await
    .map_err(|err| database("claiming stale decisions", err))
}

const EXPIRED_MESSAGES: &str = r#"
    SELECT m.id
    FROM messages m
    WHERE m.retained
      AND m.timestamp < CAST(EXTRACT(EPOCH FROM now()) AS bigint) - (CAST($1 AS bigint) * 86400)
      AND NOT EXISTS (
          SELECT 1
          FROM decisions pending_row
          WHERE pending_row.message_id = m.id
            AND pending_row.status = 'pending'
      )
      AND NOT EXISTS (
          SELECT 1
          FROM score_windows w
          JOIN decisions pending_row ON pending_row.group_id = w.group_id
          WHERE pending_row.status = 'pending'
            AND m.id = ANY (w.message_ids)
      )
"#;

pub(super) async fn purge_retained(pool: &PgPool, days: i64) -> Result<(), AppError> {
    if days <= 0 {
        return Ok(());
    }
    let mut tx = pool
        .begin()
        .await
        .map_err(|err| database("deleting expired messages", err))?;
    let delete_decisions =
        format!("DELETE FROM decisions WHERE message_id IN ({EXPIRED_MESSAGES})");
    sqlx::query(&delete_decisions)
        .bind(days)
        .execute(&mut *tx)
        .await
        .map_err(|err| database("deleting expired decisions", err))?;
    let delete_messages = format!("DELETE FROM messages WHERE id IN ({EXPIRED_MESSAGES})");
    sqlx::query(&delete_messages)
        .bind(days)
        .execute(&mut *tx)
        .await
        .map_err(|err| database("deleting expired messages", err))?;
    sqlx::query(
        r#"
        DELETE FROM score_windows AS w
        WHERE NOT EXISTS (
            SELECT 1
            FROM decisions d
            WHERE d.group_id = w.group_id
        )
        "#,
    )
    .execute(&mut *tx)
    .await
    .map_err(|err| database("deleting empty score windows", err))?;
    tx.commit()
        .await
        .map_err(|err| database("deleting expired messages", err))?;
    Ok(())
}

pub(super) async fn delete(pool: &PgPool, ids: &[i64]) -> Result<(), AppError> {
    if ids.is_empty() {
        return Ok(());
    }
    sqlx::query(
        r#"
        WITH doomed AS (
            SELECT id, message_id, group_id
            FROM decisions
            WHERE id = ANY($1)
        ),
        refs AS (
            SELECT message_id AS id FROM doomed
            UNION
            SELECT unnest(w.message_ids)
            FROM score_windows w
            WHERE w.group_id IN (SELECT group_id FROM doomed)
        ),
        drop_windows AS (
            DELETE FROM score_windows AS w
            WHERE w.group_id IN (SELECT group_id FROM doomed)
              AND NOT EXISTS (
                  SELECT 1
                  FROM decisions d
                  WHERE d.group_id = w.group_id
                    AND d.id <> ALL($1)
              )
        ),
        drop_decisions AS (
            DELETE FROM decisions
            WHERE id IN (SELECT id FROM doomed)
        )
        DELETE FROM messages m
        USING refs
        WHERE m.id = refs.id
          AND NOT m.retained
          AND NOT EXISTS (
              SELECT 1
              FROM decisions d
              WHERE d.id <> ALL($1)
                AND d.message_id = m.id
          )
          AND NOT EXISTS (
              SELECT 1
              FROM score_windows w
              JOIN decisions d ON d.group_id = w.group_id
              WHERE m.id = ANY(w.message_ids)
                AND d.id <> ALL($1)
          )
        "#,
    )
    .bind(ids)
    .execute(pool)
    .await
    .map_err(|err| database("deleting decisions", err))?;
    Ok(())
}

async fn insert_scores(
    tx: &mut sqlx::PgConnection,
    decision_id: i64,
    categories: &CategoryScores,
) -> Result<(), AppError> {
    let mut names = Vec::with_capacity(categories.len());
    let mut scores = Vec::with_capacity(categories.len());
    for (category, score) in categories {
        names.push(category.key());
        scores.push(*score);
    }
    sqlx::query(
        r#"
        INSERT INTO decision_scores (decision_id, category, score)
        SELECT $1, category, score
        FROM unnest($2::text[], $3::float8[]) AS score_row(category, score)
        "#,
    )
    .bind(decision_id)
    .bind(&names)
    .bind(&scores)
    .execute(tx)
    .await
    .map_err(|err| database("saving decision scores", err))?;
    Ok(())
}
