-- Persistent MQTT sessions: they survive a restart of the broker.
-- Undo: 20261225_01_sessions.undo.txt

-- username is null for an anonymous client. disconnected_at is null while the client is connected.
CREATE TABLE gomqtt_sessions (
    client_id       text        PRIMARY KEY,
    username        text        REFERENCES gomqtt_users (username) ON DELETE CASCADE,
    created_at      timestamptz NOT NULL,
    disconnected_at timestamptz
);

-- Serves the cascade when a user is deleted.
CREATE INDEX gomqtt_sessions_username_idx ON gomqtt_sessions (username);

-- The key has the SHA-256 of the filter, because a filter can be 64 KB long.
CREATE TABLE gomqtt_session_subscriptions (
    client_id   text     NOT NULL REFERENCES gomqtt_sessions (client_id) ON DELETE CASCADE,
    filter_hash bytea    NOT NULL,
    filter      text     NOT NULL,
    qos         smallint NOT NULL CHECK (qos BETWEEN 0 AND 2),
    PRIMARY KEY (client_id, filter_hash)
);

-- seq is the order inside the session. packet_id is null until the message was sent once. A
-- released message (QoS 2 after PUBREC) has no topic and payload any more, only its packet ID.
CREATE TABLE gomqtt_session_messages (
    client_id    text        NOT NULL REFERENCES gomqtt_sessions (client_id) ON DELETE CASCADE,
    seq          bigint      NOT NULL,
    state        text        NOT NULL CHECK (state IN ('queued', 'sent', 'released', 'incoming')),
    packet_id    integer     CHECK (packet_id BETWEEN 1 AND 65535),
    topic        text        NOT NULL,
    payload      bytea       NOT NULL,
    qos          smallint    NOT NULL CHECK (qos IN (1, 2)),
    retained     boolean     NOT NULL,
    publisher    text        NOT NULL,
    published_at timestamptz NOT NULL,
    PRIMARY KEY (client_id, seq),
    CHECK ((state = 'queued') = (packet_id IS NULL))
);
