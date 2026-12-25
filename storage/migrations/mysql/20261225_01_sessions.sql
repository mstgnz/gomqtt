-- Persistent MQTT sessions: they survive a restart of the broker.
-- Undo: 20261225_01_sessions.undo.txt
-- MySQL commits after every CREATE, so each statement must be safe to run again.

-- username is null for an anonymous client. disconnected_at is null while the client is connected.
-- The index serves the cascade when a user is deleted.
CREATE TABLE IF NOT EXISTS gomqtt_sessions (
    client_id       VARCHAR(255) NOT NULL PRIMARY KEY,
    username        VARCHAR(255) NULL,
    created_at      DATETIME(6)  NOT NULL,
    disconnected_at DATETIME(6)  NULL,
    INDEX gomqtt_sessions_username_idx (username),
    FOREIGN KEY (username) REFERENCES gomqtt_users (username) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

-- The key has the SHA-256 of the filter, because a filter can be 64 KB long.
CREATE TABLE IF NOT EXISTS gomqtt_session_subscriptions (
    client_id   VARCHAR(255) NOT NULL,
    filter_hash BINARY(32)   NOT NULL,
    filter      MEDIUMTEXT   NOT NULL,
    qos         TINYINT      NOT NULL CHECK (qos BETWEEN 0 AND 2),
    PRIMARY KEY (client_id, filter_hash),
    FOREIGN KEY (client_id) REFERENCES gomqtt_sessions (client_id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

-- seq is the order inside the session. packet_id is null until the message was sent once. A
-- released message (QoS 2 after PUBREC) has no topic and payload any more, only its packet ID.
CREATE TABLE IF NOT EXISTS gomqtt_session_messages (
    client_id    VARCHAR(255) NOT NULL,
    seq          BIGINT       NOT NULL,
    state        VARCHAR(16)  NOT NULL CHECK (state IN ('queued', 'sent', 'released', 'incoming')),
    packet_id    INT          NULL CHECK (packet_id BETWEEN 1 AND 65535),
    topic        MEDIUMTEXT   NOT NULL,
    payload      LONGBLOB     NOT NULL,
    qos          TINYINT      NOT NULL CHECK (qos IN (1, 2)),
    retained     BOOLEAN      NOT NULL,
    publisher    VARCHAR(255) NOT NULL,
    published_at DATETIME(6)  NOT NULL,
    PRIMARY KEY (client_id, seq),
    CHECK ((state = 'queued') = (packet_id IS NULL)),
    FOREIGN KEY (client_id) REFERENCES gomqtt_sessions (client_id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
