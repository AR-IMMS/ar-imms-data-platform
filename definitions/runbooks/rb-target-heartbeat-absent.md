---
doc_id: rb-target-heartbeat-absent
title: Node Telemetry Heartbeat Absent (TargetDown)
asset_types: [SERVER, NODE, WORKLOAD]
services: []
env: prod
valid_from: "2026-01-01T00:00:00Z"
valid_to: null
source_uri: https://runbooks.prometheus-operator.dev/runbooks/general/targetdown/
---

## Symptoms

- Alert `arimms_node_heartbeat_absent` fires indicating no samples received for a `node_id` for more than 120 seconds.
- Do not assume the workload is healthy: missing telemetry represents an observability blind spot.

## Diagnostic Steps

- Check Fleet Manager agent heartbeat and host network reachability separately from application health.
- Inspect OTel Gateway receiver/exporter queues and Prometheus scrape targets for dropped batches.
- Confirm whether the affected asset is inside an active maintenance window before escalating.

## Safe Remediation Checklist

- Restore network connectivity or restart the host `telemetry-agent` / collector service under operator approval.
- Verify fresh samples carrying the expected `node_id` arrive within 60 seconds after restoration.
- Re-check host resource metrics and logs once telemetry resumes to ensure no hidden fault occurred during the gap.

## Escalation

- Escalate immediately if multiple nodes in the same rack stop reporting simultaneously (possible network or cooling event).
