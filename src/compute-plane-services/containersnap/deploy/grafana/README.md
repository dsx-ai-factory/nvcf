# Containersnap Grafana Dashboard

A starter dashboard for operators running containersnapd.

## Contents

`containersnap-dashboard.json` — importable Grafana dashboard with 14 panels
across four sections:

1. **P2P efficacy** — adoption rate, cluster-aggregate unpack work,
   attempts/adopted/failed, bytes received, erofs build rate.
2. **Stampede coordination** — decision histogram, wait outcomes,
   engagement-fraction and pending-effectiveness stats.
3. **Mesh discovery** — per-node membership state, gossip activity.
   Useful only when running the mesh discovery backend.
4. **Resilience** — reconcile-heals rate, on-disk erofs cache size.

The panels and queries mirror the metric groups documented in
[OPERATIONAL.md](../../OPERATIONAL.md) §9. If you change one, update the other.

## Import

In Grafana:

```text
Dashboards → New → Import → Upload JSON file
```

Select `containersnap-dashboard.json`. When prompted, pick your Prometheus
datasource (the dashboard uses a `DS_PROMETHEUS` variable so it
works against any Prometheus instance, named or default).

Or via the API:

```bash
curl -X POST \
  -H "Authorization: Bearer $GRAFANA_TOKEN" \
  -H "Content-Type: application/json" \
  -d "{\"dashboard\": $(cat containersnap-dashboard.json), \"overwrite\": false}" \
  https://grafana.example.com/api/dashboards/db
```

## Prometheus scrape

The dashboard expects containersnap metrics scraped from each containersnapd
instance at `<node>:9880/metrics`. A minimal scrape config:

```yaml
scrape_configs:
  - job_name: containersnap
    scrape_interval: 30s
    kubernetes_sd_configs:
      - role: pod
    relabel_configs:
      - source_labels: [__meta_kubernetes_pod_label_app]
        action: keep
        regex: containersnap
      - source_labels: [__address__]
        action: replace
        regex: '(.+):.*'
        replacement: '$1:9880'
        target_label: __address__
```

## Alerts

[OPERATIONAL.md](../../OPERATIONAL.md) §9.6 has four conservative alert rules
(p2p-failure-rate, gossip-supervisor-restart, no-p2p-on-follower,
wait-timeouts-high). They're separate from the dashboard so you can
put them through your usual review process; copy them into your
Prometheus rules or Alertmanager config.
