# Metrics

With `metrics.enabled` the broker serves Prometheus metrics at `http://127.0.0.1:9090/metrics`. The
endpoint has no login. Keep it on a private address.

| Metric | Meaning |
| --- | --- |
| `gomqtt_connected_clients` | connected clients |
| `gomqtt_active_subscriptions` | subscriptions of all sessions, also of clients that are away |
| `gomqtt_retained_messages` | retained messages |
| `gomqtt_connections_total` | accepted MQTT connections |
| `gomqtt_auth_success_total`, `gomqtt_auth_failure_total` | MQTT logins with a correct or a wrong password |
| `gomqtt_messages_received_total`, `gomqtt_messages_sent_total` | PUBLISH packets from and to clients, repeated ones included |
| `gomqtt_qos_messages_received_total`, `gomqtt_qos_messages_sent_total` | the same with a `qos` label |
| `gomqtt_subscribe_operations_total`, `gomqtt_unsubscribe_operations_total` | SUBSCRIBE and UNSUBSCRIBE packets |
| `gomqtt_message_size_bytes` | histogram of the payload size of accepted messages |
| `gomqtt_message_processing_seconds` | histogram of the time to route an accepted message |
| `gomqtt_system_memory_bytes` | memory in use, updated every `system_metrics_interval` seconds |

The standard `go_*` and `process_*` metrics are there too. For CPU usage take
`rate(process_cpu_seconds_total[5m])`.

## Prometheus and Grafana for a test

`docker-compose.yml` in this directory starts both with the dashboards of `dashboards/` and the rules
of `alerts.yml`:

```bash
cd metrics
echo "GRAFANA_ADMIN_PASSWORD=$(openssl rand -hex 16)" > .env
docker compose up -d
```

Grafana is on <http://localhost:3000> with the user `admin`, Prometheus on <http://localhost:9091>.
Both ports are open on your own machine only.

Prometheus reads the broker on port 9090 of the host. With Docker Desktop the default
`metrics.host` works. On Linux a container cannot reach `127.0.0.1` of the host: set `metrics.host` to
the address of the Docker bridge, usually `172.17.0.1`. For other addresses change `prometheus.yml`.

A broker from the `docker-compose.yml` of the repository does not publish port 9090. Set
`metrics.enabled` to `true` in `config/default.json` before the build. In the compose file set
`GOMQTT_METRICS_HOST` to `0.0.0.0` and add the port `127.0.0.1:9090:9090`, on Linux with the address of
the Docker bridge in place of `127.0.0.1`.
