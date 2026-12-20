---
doc_id: rb-stale-missing-telemetry
title: Stale or Incomplete Telemetry Pipeline Diagnostics
asset_types: [SERVER, NODE, WORKLOAD]
services: []
env: prod
valid_from: "2026-01-01T00:00:00Z"
valid_to: null
source_uri: https://opentelemetry.io/docs/collector/troubleshooting/
---

## Symptoms

- Snapshot `missing_sources` or `freshness_by_asset` flags `missing_data` / lag > 120 seconds for an instrumented asset.
- Partial signal visibility (e.g., metrics present while logs or traces are absent).

## Diagnostic Steps

- Check whether the missing modality is expected (`not_applicable` for infra-only assets without tracing).
- Verify OTel Collector Gateway logs, backpressure queues, and NATS/LGTM ingestion health.
- Confirm clock skew (NTP drift) is not pushing event timestamps outside the query horizon.

## Safe Remediation Checklist

- Restore collector/ingestion availability or clear blocked exporter queues under operator approval.
- Re-run investigation or expand the snapshot horizon once fresh samples resume.
- Document observability gaps truthfully in the incident record; do not mark missing data as healthy.

## Escalation

- Escalate to observability platform owners if ingestion lag persists across multiple nodes.
