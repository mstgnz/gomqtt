-- First v2 schema for MySQL 8.0.19 or newer. The tables of v1 have no prefix and stay untouched.
-- Undo: 20261224_01_init.undo.txt
-- MySQL commits after every CREATE, so each statement must be safe to run again.
-- utf8mb4_0900_bin compares topics by case and by trailing space, as MQTT requires.
-- All DATETIME values are UTC.

-- A username never changes, so it is the key. password_hash is null for OAuth2 users.
CREATE TABLE IF NOT EXISTS gomqtt_users (
    username      VARCHAR(255) NOT NULL PRIMARY KEY,
    password_hash VARCHAR(255) NULL,
    token_epoch   VARCHAR(64)  NOT NULL,
    is_admin      BOOLEAN      NOT NULL DEFAULT FALSE,
    created_at    DATETIME(6)  NOT NULL,
    last_login    DATETIME(6)  NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS gomqtt_permissions (
    username      VARCHAR(255) NOT NULL,
    topic_pattern VARCHAR(500) NOT NULL,
    access_level  VARCHAR(16)  NOT NULL CHECK (access_level IN ('read', 'write', 'readwrite')),
    PRIMARY KEY (username, topic_pattern),
    FOREIGN KEY (username) REFERENCES gomqtt_users (username) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS gomqtt_roles (
    name        VARCHAR(255) NOT NULL PRIMARY KEY,
    description TEXT         NOT NULL,
    created_at  DATETIME(6)  NOT NULL,
    updated_at  DATETIME(6)  NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS gomqtt_role_permissions (
    role_name     VARCHAR(255) NOT NULL,
    topic_pattern VARCHAR(500) NOT NULL,
    access_level  VARCHAR(16)  NOT NULL CHECK (access_level IN ('read', 'write', 'readwrite')),
    PRIMARY KEY (role_name, topic_pattern),
    FOREIGN KEY (role_name) REFERENCES gomqtt_roles (name) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

-- The index serves the cascade when a role is deleted.
CREATE TABLE IF NOT EXISTS gomqtt_user_roles (
    username  VARCHAR(255) NOT NULL,
    role_name VARCHAR(255) NOT NULL,
    PRIMARY KEY (username, role_name),
    INDEX gomqtt_user_roles_role_idx (role_name),
    FOREIGN KEY (username) REFERENCES gomqtt_users (username) ON DELETE CASCADE,
    FOREIGN KEY (role_name) REFERENCES gomqtt_roles (name) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

-- The index serves the cascade when a user is deleted.
CREATE TABLE IF NOT EXISTS gomqtt_api_keys (
    id          VARCHAR(64)  NOT NULL PRIMARY KEY,
    key_hash    CHAR(64)     NOT NULL UNIQUE,
    username    VARCHAR(255) NOT NULL,
    description TEXT         NOT NULL,
    created_at  DATETIME(6)  NOT NULL,
    expires_at  DATETIME(6)  NULL,
    INDEX gomqtt_api_keys_username_idx (username),
    FOREIGN KEY (username) REFERENCES gomqtt_users (username) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

-- Indexes: history of one topic, of one client, by time range, cleanup of expired messages.
CREATE TABLE IF NOT EXISTS gomqtt_messages (
    id           BIGINT      NOT NULL AUTO_INCREMENT PRIMARY KEY,
    topic        MEDIUMTEXT  NOT NULL,
    payload      LONGBLOB    NOT NULL,
    qos          TINYINT     NOT NULL CHECK (qos BETWEEN 0 AND 2),
    retained     BOOLEAN     NOT NULL,
    client_id    VARCHAR(255) NOT NULL,
    published_at DATETIME(6) NOT NULL,
    expires_at   DATETIME(6) NULL,
    INDEX gomqtt_messages_topic_idx (topic(191)),
    INDEX gomqtt_messages_client_idx (client_id, id),
    INDEX gomqtt_messages_published_idx (published_at),
    INDEX gomqtt_messages_expires_idx (expires_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

-- One row per topic. The key is the SHA-256 of the topic, because a topic can be 64 KB long.
CREATE TABLE IF NOT EXISTS gomqtt_retained (
    topic_hash   BINARY(32)   NOT NULL PRIMARY KEY,
    topic        MEDIUMTEXT   NOT NULL,
    payload      LONGBLOB     NOT NULL,
    qos          TINYINT      NOT NULL CHECK (qos BETWEEN 0 AND 2),
    client_id    VARCHAR(255) NOT NULL,
    published_at DATETIME(6)  NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

-- username is a plain copy: a client may be anonymous, and its row outlives the user.
CREATE TABLE IF NOT EXISTS gomqtt_clients (
    client_id    VARCHAR(255) NOT NULL PRIMARY KEY,
    username     VARCHAR(255) NOT NULL,
    connected    BOOLEAN      NOT NULL,
    connected_at DATETIME(6)  NOT NULL,
    last_seen    DATETIME(6)  NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

-- No foreign key to users: the log has to outlive a deleted user.
-- Indexes: the filters of the audit page by time, by user and by action.
CREATE TABLE IF NOT EXISTS gomqtt_audit_logs (
    id          BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
    action_type VARCHAR(255) NOT NULL,
    username    VARCHAR(255) NOT NULL,
    client_id   VARCHAR(255) NOT NULL,
    entity_type VARCHAR(255) NOT NULL,
    entity_id   TEXT         NOT NULL,
    details     JSON         NOT NULL,
    ip_address  VARCHAR(64)  NOT NULL,
    created_at  DATETIME(6)  NOT NULL,
    INDEX gomqtt_audit_logs_created_idx (created_at),
    INDEX gomqtt_audit_logs_username_idx (username, id),
    INDEX gomqtt_audit_logs_action_idx (action_type, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
