---
id: rb-stale-missing-telemetry
title: Stale or Missing Telemetry (>90s Scrape Gap) Diagnostics
scenarios: [stale_telemetry, missing_data, availability_gap, scrape_failure]
symptoms: [stale telemetry, staleness > 90s, missing_data, scrape gap, otel collector unreachable, node exporter down, no recent samples]
asset_types: [NODE, WORKLOAD, PDU]
steps:
  - step_id: verify-host-and-agent-reachability
    title: Check whether the target host or telemetry-agent process is online via Fleet Manager heartbeat
    risk: LOW
  - step_id: inspect-otel-gateway-pipeline
    title: Verify OTel gateway receiver/exporter queues and Prometheus scrape targets for drops
    risk: LOW
  - step_id: restore-telemetry-collection-service
    title: Restart the host telemetry agent or collector sidecar after confirming network connectivity
    risk: MEDIUM
  - step_id: confirm-fresh-samples-within-sla
    title: Verify fresh telemetry samples arrive with staleness well under 90 seconds before closing
    risk: LOW
---
# Stale or Missing Telemetry (>90s Scrape Gap) Diagnostics

When `get_asset_health` reports `stale` (`>90s`) or `missing_data`, treat downstream missing metrics as an observability blind spot rather than assuming normal system health.
