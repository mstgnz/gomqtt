-- First v2 schema. The tables of v1 have no prefix and stay untouched.
-- Undo: 20261224_01_init.undo.txt

-- A username never changes, so it is the key. password_hash is null for OAuth2 users.
CREATE TABLE gomqtt_users (
    username      text        PRIMARY KEY,
    password_hash text,
    token_epoch   text        NOT NULL,
    is_admin      boolean     NOT NULL DEFAULT false,
    created_at    timestamptz NOT NULL DEFAULT now(),
    last_login    timestamptz
);

CREATE TABLE gomqtt_permissions (
    username      text NOT NULL REFERENCES gomqtt_users (username) ON DELETE CASCADE,
    topic_pattern text NOT NULL,
    access_level  text NOT NULL CHECK (access_level IN ('read', 'write', 'readwrite')),
    PRIMARY KEY (username, topic_pattern)
);

CREATE TABLE gomqtt_roles (
    name        text        PRIMARY KEY,
    description text        NOT NULL DEFAULT '',
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE gomqtt_role_permissions (
    role_name     text NOT NULL REFERENCES gomqtt_roles (name) ON DELETE CASCADE,
    topic_pattern text NOT NULL,
    access_level  text NOT NULL CHECK (access_level IN ('read', 'write', 'readwrite')),
    PRIMARY KEY (role_name, topic_pattern)
);

CREATE TABLE gomqtt_user_roles (
    username  text NOT NULL REFERENCES gomqtt_users (username) ON DELETE CASCADE,
    role_name text NOT NULL REFERENCES gomqtt_roles (name) ON DELETE CASCADE,
    PRIMARY KEY (username, role_name)
);

-- Serves the cascade when a role is deleted.
CREATE INDEX gomqtt_user_roles_role_idx ON gomqtt_user_roles (role_name);

CREATE TABLE gomqtt_api_keys (
    id          text        PRIMARY KEY,
    key_hash    text        NOT NULL UNIQUE,
    username    text        NOT NULL REFERENCES gomqtt_users (username) ON DELETE CASCADE,
    description text        NOT NULL DEFAULT '',
    created_at  timestamptz NOT NULL DEFAULT now(),
    expires_at  timestamptz
);

-- Serves the cascade when a user is deleted.
CREATE INDEX gomqtt_api_keys_username_idx ON gomqtt_api_keys (username);

CREATE TABLE gomqtt_messages (
    id           bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic        text        NOT NULL,
    payload      bytea       NOT NULL,
    qos          smallint    NOT NULL CHECK (qos BETWEEN 0 AND 2),
    retained     boolean     NOT NULL,
    client_id    text        NOT NULL,
    published_at timestamptz NOT NULL,
    expires_at   timestamptz
);

-- History of one topic. A hash index has no length limit, a btree entry stops at 2704 bytes.
CREATE INDEX gomqtt_messages_topic_idx ON gomqtt_messages USING hash (topic);

-- History of one client, newest first.
CREATE INDEX gomqtt_messages_client_idx ON gomqtt_messages (client_id, id);

-- History by time range.
CREATE INDEX gomqtt_messages_published_idx ON gomqtt_messages (published_at);

-- Cleanup of expired messages.
CREATE INDEX gomqtt_messages_expires_idx ON gomqtt_messages (expires_at) WHERE expires_at IS NOT NULL;

-- One row per topic. The key is the SHA-256 of the topic, because a topic can be 64 KB long.
CREATE TABLE gomqtt_retained (
    topic_hash   bytea       PRIMARY KEY,
    topic        text        NOT NULL,
    payload      bytea       NOT NULL,
    qos          smallint    NOT NULL CHECK (qos BETWEEN 0 AND 2),
    client_id    text        NOT NULL,
    published_at timestamptz NOT NULL
);

-- username is a plain copy: a client may be anonymous, and its row outlives the user.
CREATE TABLE gomqtt_clients (
    client_id    text        PRIMARY KEY,
    username     text        NOT NULL,
    connected    boolean     NOT NULL,
    connected_at timestamptz NOT NULL,
    last_seen    timestamptz NOT NULL
);

-- No foreign key to users: the log has to outlive a deleted user.
CREATE TABLE gomqtt_audit_logs (
    id          bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    action_type text        NOT NULL,
    username    text        NOT NULL,
    client_id   text        NOT NULL,
    entity_type text        NOT NULL,
    entity_id   text        NOT NULL,
    details     jsonb       NOT NULL,
    ip_address  text        NOT NULL,
    created_at  timestamptz NOT NULL
);

-- Audit page filters: by time, by user, by action.
CREATE INDEX gomqtt_audit_logs_created_idx ON gomqtt_audit_logs (created_at);

CREATE INDEX gomqtt_audit_logs_username_idx ON gomqtt_audit_logs (username, id);

CREATE INDEX gomqtt_audit_logs_action_idx ON gomqtt_audit_logs (action_type, id);
