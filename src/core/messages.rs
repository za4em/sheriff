mod repository;

use serde::{Deserialize, Serialize};
use sqlx::PgPool;

use crate::error::AppError;

/// A message from a client. The row id is assigned by the database.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct IncomingMessage {
    #[serde(rename = "message_id")]
    pub(crate) client_message_id: String,
    pub(crate) room_id: String,
    pub(crate) user_id: String,
    pub(crate) text: String,
    pub(crate) timestamp: i64,
}

/// A message row. `row_id` is `messages.id`.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub(crate) struct Message {
    #[sqlx(rename = "id")]
    pub(crate) row_id: i64,
    pub(crate) room_id: String,
    pub(crate) user_id: String,
    pub(crate) text: String,
}

#[derive(Clone)]
pub(crate) struct Messages {
    pool: PgPool,
    window: i64,
}

#[cfg(test)]
pub(crate) use repository::insert;
pub(crate) use repository::insert_new;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MessageIdentity {
    New,
    Same,
    Conflict,
}

pub(crate) fn identity(stored: Option<&Message>, incoming: &IncomingMessage) -> MessageIdentity {
    let Some(stored) = stored else {
        return MessageIdentity::New;
    };
    if stored.room_id == incoming.room_id
        && stored.user_id == incoming.user_id
        && stored.text == incoming.text
    {
        return MessageIdentity::Same;
    }
    MessageIdentity::Conflict
}

impl Messages {
    pub(crate) fn new(pool: PgPool, window: i64) -> Self {
        Self { pool, window }
    }

    pub(crate) async fn room(&self, tenant: &str, room: &str) -> Result<Vec<Message>, AppError> {
        repository::room(&self.pool, tenant, room, self.window).await
    }

    pub(crate) async fn get_many(
        &self,
        tenant: &str,
        ids: &[i64],
    ) -> Result<Vec<Message>, AppError> {
        repository::get_many(&self.pool, tenant, ids).await
    }

    pub(crate) async fn is_retained(&self, id: i64) -> Result<bool, AppError> {
        repository::is_retained(&self.pool, id).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_body_without_reply_or_meta_parses() {
        let messages: Vec<IncomingMessage> = serde_json::from_str(
            r#"[{"message_id":"m1","room_id":"r","user_id":"u","text":"hi","timestamp":1}]"#,
        )
        .unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].client_message_id, "m1");
    }

    #[test]
    fn reply_to_and_meta_are_rejected() {
        let reply_to = r#"{"message_id":"m1","room_id":"r","user_id":"u","text":"hi","timestamp":1,"reply_to":"m0"}"#;
        let meta = r#"{"message_id":"m1","room_id":"r","user_id":"u","text":"hi","timestamp":1,"meta":{}}"#;
        assert!(serde_json::from_str::<IncomingMessage>(reply_to).is_err());
        assert!(serde_json::from_str::<IncomingMessage>(meta).is_err());
    }

    #[test]
    fn a_client_supplied_row_id_is_not_part_of_the_message() {
        let message: IncomingMessage = serde_json::from_str(
            r#"{"message_id":"m1","room_id":"r","user_id":"u","text":"hi","timestamp":1}"#,
        )
        .unwrap();
        let stored = serde_json::to_value(&message).unwrap();
        assert!(stored.get("id").is_none());
        assert!(stored.get("row_id").is_none());
        assert_eq!(stored["message_id"], "m1");
        let with_id = r#"{"id":42,"row_id":42,"message_id":"m1","room_id":"r","user_id":"u","text":"hi","timestamp":1}"#;
        assert!(serde_json::from_str::<IncomingMessage>(with_id).is_err());
    }

    fn sample() -> IncomingMessage {
        IncomingMessage {
            client_message_id: "m1".to_owned(),
            room_id: "r".to_owned(),
            user_id: "u".to_owned(),
            text: "hi".to_owned(),
            timestamp: 10,
        }
    }

    fn row_for(message: &IncomingMessage) -> Message {
        Message {
            row_id: 1,
            room_id: message.room_id.clone(),
            user_id: message.user_id.clone(),
            text: message.text.clone(),
        }
    }

    #[test]
    fn identity_is_new_same_or_conflict() {
        let message = sample();
        assert_eq!(identity(None, &message), MessageIdentity::New);
        let mut shifted = message.clone();
        shifted.timestamp = 99;
        assert_eq!(
            identity(Some(&row_for(&message)), &shifted),
            MessageIdentity::Same
        );
        let mut other_text = message.clone();
        other_text.text = "other".to_owned();
        assert_eq!(
            identity(Some(&row_for(&message)), &other_text),
            MessageIdentity::Conflict
        );
        let mut other_room = message.clone();
        other_room.room_id = "other".to_owned();
        assert_eq!(
            identity(Some(&row_for(&message)), &other_room),
            MessageIdentity::Conflict
        );
        let mut other_user = message.clone();
        other_user.user_id = "other".to_owned();
        assert_eq!(
            identity(Some(&row_for(&message)), &other_user),
            MessageIdentity::Conflict
        );
    }
}
