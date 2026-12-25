# 🛰️ GoMQTT

[![GoMqtt](assets/logo.svg)](#)
[![Go Version](https://img.shields.io/badge/Go-1.27.5+-00ADD8.svg)](https://go.dev/)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)

> **Experimental: do not use this in production.** The broker is being stabilised for version 2.
> Settings and APIs can still change.

GoMQTT is a single-node MQTT 3.1.1 broker in Go with logins, topic rights, PostgreSQL or MySQL
storage, a REST API and an admin panel.

## What works

**MQTT 3.1.1**

- QoS 0, 1 and 2, retained messages, last will, keep alive
- Persistent sessions: a client without a clean session keeps its subscriptions and gets the QoS 1
  and 2 messages that it missed, also after a restart of the broker when storage is on
- Wildcard filters and shared subscriptions (`$share/group/filter`)
- TCP, TLS with optional client certificates, WebSocket and WebSocket over TLS
- Limits for connections, packet size, the queue of a slow client, and requests per second

**Security**

- Users in the database with bcrypt passwords, or an OAuth2 access token as the password
- Rights per topic for users and roles, also with `{username}` and `{client_id}` in the pattern
- No default password and no default secret: the broker refuses to start without a strong one
- Audit log of every change through the API

**Operation**

- Sessions, retained messages and a message history in PostgreSQL or MySQL
- REST API with documentation at its root address
- Admin panel, read-only: clients, messages, audit log and settings
- Webhooks for published messages, off by default

## What does not work yet

| Part | State |
| --- | --- |
| MQTT 5 | planned. Such clients are refused with return code 1 |
| Cluster | experimental. A message does not reach subscribers on another node. Run one node |
| Prometheus broker counters | the endpoint works, most `gomqtt_*` values stay at 0 |
| CLI | only `config show` works |
| Plugins `dos_protection`, `ratelimit`, `auth_http`, `transform` and the bridges in `plugins/` | not connected to the broker |

## Start

```bash
echo "GOMQTT_AUTH_JWT_SECRET=$(openssl rand -hex 32)" > .env
echo "GOMQTT_DATABASE_PASSWORD=$(openssl rand -hex 32)" >> .env
docker compose up -d --build
docker compose exec gomqtt /app/gomqtt user create -admin NAME
```

MQTT is on port 1883, the API on <http://localhost:8080>, the admin panel on
<http://localhost:8081>.

## Documentation

- [Installation](installation.md)
- [Configuration](configuration.md)
- [REST API](api/api-docs.md)
- [OAuth2 authentication](auth/oauth2-authentication.md)
- [Client examples](examples.md)
- [CLI](cmd/cli/README.md)
- [Plugins](plugins/plugins.md)
- [Metrics](metrics/README.md)
- [Cluster](cluster/cluster-setup.md)

## License

Apache License 2.0, see [LICENSE](LICENSE).
