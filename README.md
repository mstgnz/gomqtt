# 🛰️ GoMQTT

[![GoMqtt](assets/logo.svg)](#)
[![Go Version](https://img.shields.io/badge/Go-1.27.5+-00ADD8.svg)](https://go.dev/)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)

> **Experimental: do not use this in production.** The broker is being stabilised for version 2.
> Settings and APIs can still change.

GoMQTT is a single-node broker for MQTT 3.1.1 and MQTT 5 in Go with logins, topic rights, PostgreSQL
or MySQL storage, a REST API and an admin panel.

## What works

**MQTT 3.1.1 and MQTT 5, side by side**

- QoS 0, 1 and 2, retained messages, last will, keep alive
- Persistent sessions: a client without a clean session keeps its subscriptions and gets the QoS 1
  and 2 messages that it missed, also after a restart of the broker when storage is on
- Wildcard filters and shared subscriptions (`$share/group/filter`)
- TCP, TLS with optional client certificates, WebSocket and WebSocket over TLS
- Limits for connections, packet size, the queue of a slow client, and requests per second

**MQTT 5 only**

- Session expiry, message expiry and delayed wills, also across a restart when storage is on
- Reason codes: a client learns why a login, a publish or a subscribe is refused, and why the broker
  ends its connection
- User properties, content type, response topic and correlation data go on to the subscribers
- No Local, Retain As Published, retain handling and subscription identifiers
- Topic aliases from the client, and flow control in both directions

**Security**

- Users in the database with bcrypt passwords, or an OAuth2 access token as the password
- Rights per topic for users and roles, also with `{username}` and `{client_id}` in the pattern
- No default password and no default secret: the broker refuses to start without a strong one
- Audit log of every change through the API

**Operation**

- Sessions, retained messages and a message history in PostgreSQL or MySQL
- REST API with documentation at its root address
- Admin panel, read-only: clients, messages, audit log and settings
- Command line client for publishing, users and connected clients
- Prometheus metrics, with a Grafana dashboard, off by default
- Webhooks for published messages, off by default
- Bans for addresses and clients that go over a limit, off by default

## What does not work yet

| Part | State |
| --- | --- |
| Enhanced authentication of MQTT 5 | such a login is refused with reason code `0x8C`. Use a username and password |
| Properties of MQTT 5 in the REST API | a message from the API has none, and the history does not show them |
| Cluster | experimental. A message does not reach subscribers on another node. Run one node |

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
- [Plugins](plugins/README.md)
- [Metrics](metrics/README.md)
- [Cluster](cluster/cluster-setup.md)

## License

Apache License 2.0, see [LICENSE](LICENSE).
