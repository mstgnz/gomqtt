-- MQTT 5: session expiry, subscription options, message properties and expiry, delayed wills.
-- Undo: 20261225_02_mqtt5.undo.txt

-- How long the client wants the session to outlive its connection. Null: only the setting limits it.
ALTER TABLE gomqtt_sessions
    ADD COLUMN expiry_seconds bigint CHECK (expiry_seconds BETWEEN 0 AND 4294967295);

-- subscription_id is null when the client gave none.
ALTER TABLE gomqtt_session_subscriptions
    ADD COLUMN no_local            boolean NOT NULL DEFAULT false,
    ADD COLUMN retain_as_published boolean NOT NULL DEFAULT false,
    ADD COLUMN subscription_id     integer CHECK (subscription_id BETWEEN 1 AND 268435455);

-- properties are the forwarded MQTT 5 properties in their encoded form. valid_until is null for a
-- message that does not expire.
ALTER TABLE gomqtt_session_messages
    ADD COLUMN properties  bytea NOT NULL DEFAULT '',
    ADD COLUMN valid_until timestamptz;

ALTER TABLE gomqtt_retained
    ADD COLUMN properties  bytea NOT NULL DEFAULT '',
    ADD COLUMN valid_until timestamptz;

-- The will of a client that is away, until due_at or the end of the session. Its expiry counts from
-- the moment it is published, and is null when it does not expire.
CREATE TABLE gomqtt_session_wills (
    client_id              text        PRIMARY KEY REFERENCES gomqtt_sessions (client_id) ON DELETE CASCADE,
    due_at                 timestamptz NOT NULL,
    topic                  text        NOT NULL,
    payload                bytea       NOT NULL,
    qos                    smallint    NOT NULL CHECK (qos BETWEEN 0 AND 2),
    retained               boolean     NOT NULL,
    properties             bytea       NOT NULL,
    message_expiry_seconds bigint      CHECK (message_expiry_seconds BETWEEN 0 AND 4294967295)
);
