# ADR-0001: Immutable Raw Storage as Query-Result Snapshots

- **Status:** Accepted
- **Date:** 2026-12-12

## Context
Upstream Loki retention is 7 days and Prometheus retention is 15 days. Directly copying Prometheus TSDB blocks or Loki chunks couples the downstream ML platform to internal TSDB formats and requires reproducing PromQL `rate()` / counter-reset semantics outside Prometheus.

## Decision
Store L0 Raw as gzipped, content-addressed (`sha256`) exact HTTP API JSON responses for declared definitions (`MetricDefinition`, `LogStreamDefinition`, `TraceQueryDefinition`), stamped with the definition hash (`def=<id>@<hash8>`) and copied verbatim chaos files (`run.json`, `ground-truth.jsonl`, `events.jsonl`). Chaos-tooling telemetry is preserved untouched in L0 for auditability and filtered only at L0 → L1 normalization.

## Consequences
- Recomputing normalization, alignment, denylist rules, features, or labels requires zero calls to Prometheus/Loki/Tempo (`dp replay --from-stage normalize`).
- Changing a PromQL query creates a new `defhash8` extraction without overwriting prior snapshots.
