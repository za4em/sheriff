ALTER TABLE messages
    DROP COLUMN reply_to,
    DROP COLUMN meta;

CREATE UNIQUE INDEX messages_client_message_idx
    ON messages (tenant_id, client_message_id);
