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
[docs/operate/observe.md](../../docs/operate/observe.md). If you change one, update the other.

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

containersnapd runs on the host and serves `/metrics` on each node at port
9880 (`httpPort`). The scrape configuration is in
[docs/operate/observe.md](../../docs/operate/observe.md#scrape).

No alert rules ship with containersnap.
