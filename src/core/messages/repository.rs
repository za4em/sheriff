use super::{IncomingMessage, Message, MessageIdentity, identity};
use crate::error::{AppError, database};

#[cfg(test)]
pub(crate) async fn insert(
    connection: &mut sqlx::PgConnection,
    tenant: &str,
    message: &IncomingMessage,
    retained: bool,
) -> Result<Message, AppError> {
    match write_new_row(connection, tenant, message, retained).await {
        Ok(Some(row)) => Ok(row),
        Ok(None) => Err(database(
            "saving a message",
            "the message id was not stored",
        )),
        Err(err) => Err(database("saving a message", err)),
    }
}

pub(crate) async fn insert_new(
    connection: &mut sqlx::PgConnection,
    tenant: &str,
    messages: &[IncomingMessage],
    retained: bool,
) -> Result<Vec<Message>, AppError> {
    let mut stored = Vec::with_capacity(messages.len());
    for message in messages {
        if let Some(row) = insert_one(connection, tenant, message, retained).await? {
            stored.push(row);
        }
    }
    Ok(stored)
}

async fn insert_one(
    connection: &mut sqlx::PgConnection,
    tenant: &str,
    message: &IncomingMessage,
    retained: bool,
) -> Result<Option<Message>, AppError> {
    let found = find(connection, tenant, &message.client_message_id).await?;
    match identity(found.as_ref(), message) {
        MessageIdentity::Same => Ok(None),
        MessageIdentity::Conflict => Err(AppError::MessageConflict),
        MessageIdentity::New => insert_or_reread(connection, tenant, message, retained).await,
    }
}

async fn insert_or_reread(
    connection: &mut sqlx::PgConnection,
    tenant: &str,
    message: &IncomingMessage,
    retained: bool,
) -> Result<Option<Message>, AppError> {
    let inserted = write_new_row(connection, tenant, message, retained)
        .await
        .map_err(|err| database("saving a message", err))?;
    if let Some(row) = inserted {
        return Ok(Some(row));
    }
    let Some(row) = find(connection, tenant, &message.client_message_id).await? else {
        return Err(database(
            "saving a message",
            "the message id was not stored",
        ));
    };
    match identity(Some(&row), message) {
        MessageIdentity::Same => Ok(None),
        MessageIdentity::Conflict => Err(AppError::MessageConflict),
        MessageIdentity::New => Err(database(
            "saving a message",
            "the message id was not stored",
        )),
    }
}

async fn find(
    connection: &mut sqlx::PgConnection,
    tenant: &str,
    client_message_id: &str,
) -> Result<Option<Message>, AppError> {
    sqlx::query_as(
        r#"
        SELECT id, room_id, user_id, text
        FROM messages
        WHERE tenant_id = $1
          AND client_message_id = $2
        "#,
    )
    .bind(tenant)
    .bind(client_message_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(|err| database("reading a message", err))
}

async fn write_new_row(
    connection: &mut sqlx::PgConnection,
    tenant: &str,
    message: &IncomingMessage,
    retained: bool,
) -> Result<Option<Message>, sqlx::Error> {
    sqlx::query_as(
        r#"
        INSERT INTO messages (
            tenant_id, client_message_id, room_id, user_id, text, timestamp, retained
        ) VALUES (
            $1, $2, $3, $4, $5, $6, $7
        )
        ON CONFLICT (tenant_id, client_message_id) DO NOTHING
        RETURNING id, room_id, user_id, text
        "#,
    )
    .bind(tenant)
    .bind(&message.client_message_id)
    .bind(&message.room_id)
    .bind(&message.user_id)
    .bind(&message.text)
    .bind(message.timestamp)
    .bind(retained)
    .fetch_optional(&mut *connection)
    .await
}

pub(super) async fn room(
    pool: &sqlx::PgPool,
    tenant: &str,
    room: &str,
    limit: i64,
) -> Result<Vec<Message>, AppError> {
    sqlx::query_as(
        r#"
        SELECT id, room_id, user_id, text
        FROM (
            SELECT *
            FROM messages
            WHERE tenant_id = $1
              AND room_id = $2
              AND retained
            ORDER BY timestamp DESC
            LIMIT $3
        ) recent
        ORDER BY timestamp ASC
        "#,
    )
    .bind(tenant)
    .bind(room)
    .bind(limit)
    .fetch_all(pool)
    .await
    .map_err(|err| database("loading a message window", err))
}

pub(super) async fn get_many(
    pool: &sqlx::PgPool,
    tenant: &str,
    ids: &[i64],
) -> Result<Vec<Message>, AppError> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    sqlx::query_as(
        r#"
        SELECT m.id, m.room_id, m.user_id, m.text
        FROM unnest($2::bigint[]) WITH ORDINALITY AS wanted(id, ord)
        JOIN messages m
          ON m.tenant_id = $1
         AND m.id = wanted.id
        ORDER BY wanted.ord
        "#,
    )
    .bind(tenant)
    .bind(ids)
    .fetch_all(pool)
    .await
    .map_err(|err| database("loading messages", err))
}

pub(super) async fn is_retained(pool: &sqlx::PgPool, id: i64) -> Result<bool, AppError> {
    let retained = sqlx::query_scalar(
        r#"
        SELECT retained
        FROM messages
        WHERE id = $1
        "#,
    )
    .bind(id)
    .fetch_optional(pool)
    .await
    .map_err(|err| database("reading a message", err))?;
    Ok(retained.unwrap_or(false))
}
