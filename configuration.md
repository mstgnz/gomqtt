# GoMQTT Configuration Guide

GoMQTT reads its settings in this order. A later step wins.

1. Built-in defaults
2. A JSON file: `config/default.json`, or the file given with `-config`
3. Environment variables with the names in the table below

`-config` is the only flag of the broker. JSON has no comments, so the explanations here are in
tables. The broker checks all settings at start and refuses to run with an unsafe, impossible or
unknown one. A file from version 1 needs an update when it has settings that are gone.

## The minimum

```bash
export GOMQTT_AUTH_JWT_SECRET="$(openssl rand -base64 32)"
export GOMQTT_DATABASE_PASSWORD=...   # of the PostgreSQL user "gomqtt"
./gomqtt user create -admin NAME      # asks for the password
./gomqtt
```

There is no default secret and no default user. Keep the JWT secret: a new one ends all API tokens.

## Environment variables

Secrets belong here and not in the JSON file.

| Variable | Setting |
| --- | --- |
| `GOMQTT_AUTH_JWT_SECRET` | `auth.jwt_secret`, at least 32 characters, required |
| `GOMQTT_DATABASE_PASSWORD` | `database.password` |
| `GOMQTT_OAUTH2_CLIENT_ID`, `GOMQTT_OAUTH2_CLIENT_SECRET` | `auth.oauth2.client_id`, `client_secret` |
| `GOMQTT_DATABASE_HOST`, `_PORT`, `_USER`, `_NAME`, `_SSL_MODE` | `database.host`, `port`, `user`, `db_name`, `ssl_mode` |
| `GOMQTT_STORAGE_TYPE` | `storage.type` |
| `GOMQTT_MQTT_HOST`, `GOMQTT_API_HOST`, `GOMQTT_ADMIN_HOST`, `GOMQTT_METRICS_HOST` | `host` of that listener |
| `GOMQTT_CLUSTER_NODE_ID`, `GOMQTT_CLUSTER_NODE_HOST` | `cluster.node_id`, `cluster.node_host` |

## mqtt

| Setting | Default | Meaning |
| --- | --- | --- |
| `host`, `port` | `0.0.0.0`, `1883` | MQTT over TCP |
| `max_connections` | `1000` | open network connections over all listeners, also before the login |
| `max_message_size` | `16384` | bytes of a packet after its fixed header |
| `allow_anonymous` | `false` | accept clients without a username, see below |
| `max_queue_size` | `100` | messages that wait for one slow client. When it is full, QoS 0 is dropped and QoS 1 and 2 close the connection |
| `retain_available` | `true` | store retained messages. When it is off, an MQTT 5 client that sends one is disconnected, and a login with a retained will is refused with `0x9A` |
| `rate_limiting.enabled` | `true` | |
| `rate_limiting.connect_limit` | `5` | new connections per second and IP address, 0 = no limit |
| `rate_limiting.publish_limit` | `100` | messages per second and client |
| `rate_limiting.subscribe_limit` | `20` | topic filters per second and client |
| `rate_limiting.burst_multiplier` | `2` | burst size as a multiple of the limit |

### mqtt.sessions

An MQTT 3.1.1 client that connects with clean session off has a persistent session, and so has an
MQTT 5 client with a session expiry above 0. The broker keeps its
subscriptions and its unfinished messages while it is away, and collects new QoS 1 and 2 messages
for it. QoS 0 messages are not kept for a client that is away.

| Setting | Default | Meaning |
| --- | --- | --- |
| `expiry` | `168` | hours after the disconnect until a session ends, 0 = never. An MQTT 5 client can ask for less. If it asks for more, it gets this value and the login answer says so |
| `max_sessions` | `10000` | persistent sessions. A client that needs one more is refused with return code 3, or `0x88` with MQTT 5 |
| `max_messages` | `1000` | waiting messages per session. A new one replaces the oldest |
| `max_memory_mb` | `256` | memory for the unfinished QoS 1 and 2 messages of all sessions. One user can fill a quarter of it |

When the memory or the quarter of a user is full, a session drops its oldest waiting messages. A
session whose client is away also drops messages that were sent but not acknowledged, and the record
of QoS 2 messages that the client has not finished, so such a message can arrive more than once. Raise
`max_memory_mb` when all your devices use one username. A connected client can hold up to 100 sent
messages above the limit. That costs no other user messages, but it needs memory: `max_connections`
and `max_message_size` limit it.

A QoS 2 message from a client goes to the subscribers at once. The broker keeps 256 bytes for it
until the client finishes it. When the memory is full, a client with more than 100 unfinished QoS 2
messages is disconnected. An MQTT 5 client can never have more than 100 of them on one connection.

The will of an MQTT 5 client can have a delay. It waits in the session and counts in its memory. It
goes out when the delay is over or the session ends, and not at all when the client is back before.

A client can have at most 1000 subscriptions. More get the return code `0x80`, or `0x97` with MQTT 5.

With storage on, sessions survive a restart. A normal stop writes everything. The broker writes
messages about once per second, so after a crash or a kill the messages of the last second can be
missing or arrive twice, also with QoS 2. With storage off or in a cluster, sessions are only in
memory and end when the broker stops.

A session belongs to the user who created it. Another user with the same client ID is refused with
return code 2, or `0x85` with MQTT 5. Clients without a username count as one user, so each of them can take over the
session of another one by its client ID. When a user loses a right, the subscriptions and waiting
messages that need it are removed. When a user is deleted, the sessions are deleted too.

### mqtt.tls

| Setting | Default | Meaning |
| --- | --- | --- |
| `enabled`, `port` | `false`, `8883` | MQTT over TLS |
| `cert_file`, `key_file` | `certs/server.crt`, `certs/server.key` | server certificate |
| `require_client_cert` | `false` | accept only clients with a certificate from `ca_cert_file` |
| `ca_cert_file` | `certs/ca.crt` | |

### mqtt.websocket

| Setting | Default | Meaning |
| --- | --- | --- |
| `enabled`, `host`, `port`, `path` | `true`, `0.0.0.0`, `9001`, `/mqtt` | MQTT over WebSocket |
| `allowed_origins` | `[]` | web pages that may connect, such as `https://app.example.com`. Empty allows only pages from the same host and port, `*` allows every page |
| `tls.enabled`, `tls.port`, `tls.cert_file`, `tls.key_file` | `false`, `9443` | WebSocket over TLS |

### Clients without a username

With `allow_anonymous: true` a client without a username connects. When storage is on, it gets the
rights of the role named `anonymous`, which needs `auth.rbac.enabled`. Create that role to give it
topics; without the role it may use none. With `storage.enabled: false` there are no users at all, and the REST API and the admin
panel stay off.

## api, admin, metrics

| Setting | `api` | `admin` | `metrics` |
| --- | --- | --- | --- |
| `enabled` | `true` | `true` | `false` |
| `host` | `0.0.0.0` | `127.0.0.1` | `127.0.0.1` |
| `port` | `8080` | `8081` | `9090` |

`metrics` also has `path` (`/metrics`) and `system_metrics_interval` (`15` seconds). [Metrics](metrics/README.md)
lists what it serves.

All three speak plain HTTP. Put a TLS proxy in front before you open one to a network. The session
cookie of the admin panel is `Secure`, so the login works over HTTPS or on localhost only. Each
server handles at most 200 connections at a time.

## trusted_proxies

Behind a reverse proxy the broker sees the address of the proxy and not of the visitor. All
visitors then share one limit for login attempts, and the audit log shows the proxy. List your
proxies to change that:

```json
{ "trusted_proxies": ["127.0.0.1", "10.0.0.0/24"] }
```

The list is empty by default. It takes IP addresses and networks up to the size of a `/8`, no host
names. The broker reads `X-Forwarded-For` only on connections from these addresses, for the API, the
admin panel and MQTT over WebSocket. The proxy must append the visitor's address to that header or
replace it. In nginx: `proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;`, in HAProxy:
`option forwardfor`. Do not list a proxy that only passes the TCP stream on: the visitor's own
header would reach the broker.

Every program that connects from a listed address can choose the address that the broker sees, so
list your proxies only and not a whole network of clients.

A proxy in front of plain MQTT (ports 1883 and 8883) has no such header. Its clients share
`connect_limit`. Raise the limit there, or let the clients connect to the broker directly.

## auth

| Setting | Default | Meaning |
| --- | --- | --- |
| `jwt_secret` | none | see the environment variables |
| `jwt_expires` | `24` | lifetime of an API token in hours |
| `rbac.enabled` | `false` | give rights through roles too. When it is off, only the permissions of the user count |
| `rbac.default_role` | `user` | role of a new user, must exist |
| `rbac.predefined_roles_file` | `config/roles.json` | roles that the broker creates at start when they do not exist |
| `oauth2.*` | off | see [OAuth2 authentication](auth/oauth2-authentication.md) |

A right has a `topic_pattern` and an `access_level`: `read` (subscribe), `write` (publish) or
`readwrite`. `{username}` and `{client_id}` in a pattern stand for the connected client. An admin
has all rights.

What a client without the right gets, and the broker logs:

| | MQTT 3.1.1 | MQTT 5 |
| --- | --- | --- |
| subscribe | code `0x80` | code `0x87` |
| publish with QoS 1 or 2 | a normal acknowledgement, because there is no error answer | code `0x87` |
| publish with QoS 0 | nothing | nothing |

An MQTT 5 client that sends a password without a username is refused with code `0x86`, also when
`mqtt.allow_anonymous` is on.

## database and storage

| Setting | Default | Meaning |
| --- | --- | --- |
| `database.host`, `port` | `localhost`, usual port of the database | |
| `database.user`, `db_name` | `gomqtt`, `gomqtt` | |
| `database.ssl_mode` | `prefer` | PostgreSQL only |
| `storage.enabled` | `true` | |
| `storage.type` | `postgres` | `postgres` or `mysql` |
| `storage.message_retention` | `24` | hours to keep the message history, 0 = forever |
| `storage.cleanup_interval` | `6` | hours between clean-ups |
| `storage.batch_size` | `100` | messages per write, 1 to 1000 |

The broker creates and updates its tables at start. Their names begin with `gomqtt_`. When storage
is on and the database does not answer, the broker does not start.

## plugins.webhook

Off by default. It sends published messages to the URLs that you list.

```json
{
  "plugins": {
    "webhook": {
      "enabled": true,
      "timeout": 5,
      "retry_count": 3,
      "retry_interval": 10,
      "endpoints": [
        {
          "enabled": true,
          "url": "https://hooks.example.com/mqtt",
          "topic_filter": "sensors/#",
          "method": "POST"
        }
      ]
    }
  }
}
```

An endpoint can also have `headers` and `qos`. `max_concurrent` and `queue_size` limit the work in
parallel. A full queue drops the delivery and logs it; it never slows the broker down.

## plugins.dos_protection

Off by default. It limits connections, messages and subscriptions per address or client, and bans
repeat offenders for a while. Its settings are on [its own page](plugins/dos_protection/README.md).

## logging

| Setting | Default | Meaning |
| --- | --- | --- |
| `level` | `info` | `debug`, `info`, `warn` or `error` |
| `format` | `text` | `text` or `json` |
| `file` | empty | empty = standard error |

## cluster

Experimental and off by default. See [the cluster guide](cluster/cluster-setup.md).
