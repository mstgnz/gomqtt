# Metrics

With `metrics.enabled` the broker serves Prometheus metrics at `http://127.0.0.1:9090/metrics`. The
endpoint has no login. Keep it on a private address.

Today the broker fills `gomqtt_system_memory_bytes` and the standard Go and process metrics. The
other `gomqtt_*` metrics exist but stay at 0 until the counters are connected. The dashboards in
`dashboards/` and the rules in `alerts.yml` that use them show nothing useful before that.

For CPU usage take `rate(process_cpu_seconds_total[5m])`. The old `gomqtt_system_cpu_percent` was an
invented value and is gone.

```yaml
scrape_configs:
  - job_name: gomqtt
    static_configs:
      - targets: ["localhost:9090"]
```
