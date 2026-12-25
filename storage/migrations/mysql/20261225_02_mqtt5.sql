-- MQTT 5: session expiry, subscription options, message properties and expiry, delayed wills.
-- Undo: 20261225_02_mqtt5.undo.txt
-- MySQL commits after every statement, so each one must be safe to run again. An ALTER adds all its
-- columns or none, and the broker takes "duplicate column" as already done.

-- How long the client wants the session to outlive its connection. Null: only the setting limits it.
ALTER TABLE gomqtt_sessions
    ADD COLUMN expiry_seconds BIGINT NULL CHECK (expiry_seconds BETWEEN 0 AND 4294967295);

-- subscription_id is null when the client gave none.
ALTER TABLE gomqtt_session_subscriptions
    ADD COLUMN no_local            BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN retain_as_published BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN subscription_id     INT     NULL CHECK (subscription_id BETWEEN 1 AND 268435455);

-- properties are the forwarded MQTT 5 properties in their encoded form. valid_until is null for a
-- message that does not expire.
ALTER TABLE gomqtt_session_messages
    ADD COLUMN properties  LONGBLOB    NOT NULL DEFAULT (''),
    ADD COLUMN valid_until DATETIME(6) NULL;

ALTER TABLE gomqtt_retained
    ADD COLUMN properties  LONGBLOB    NOT NULL DEFAULT (''),
    ADD COLUMN valid_until DATETIME(6) NULL;

-- The will of a client that is away, until due_at or the end of the session. Its expiry counts from
-- the moment it is published, and is null when it does not expire.
CREATE TABLE IF NOT EXISTS gomqtt_session_wills (
    client_id              VARCHAR(255) NOT NULL PRIMARY KEY,
    due_at                 DATETIME(6)  NOT NULL,
    topic                  MEDIUMTEXT   NOT NULL,
    payload                LONGBLOB     NOT NULL,
    qos                    TINYINT      NOT NULL CHECK (qos BETWEEN 0 AND 2),
    retained               BOOLEAN      NOT NULL,
    properties             LONGBLOB     NOT NULL,
    message_expiry_seconds BIGINT       NULL CHECK (message_expiry_seconds BETWEEN 0 AND 4294967295),
    FOREIGN KEY (client_id) REFERENCES gomqtt_sessions (client_id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
