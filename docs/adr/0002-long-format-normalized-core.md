# ADR-0002: Long-Format Normalized Core (Extensible by Rows, Not Columns)

- **Status:** Accepted
- **Date:** 2026-12-12

## Context
Physical hosts and virtual machines expose heterogeneous sensors (e.g., Windows LibreHardwareMonitor thermal/fan/power sensors vs. Linux VMs with none), and new microservices or exporters are added over time. A wide normalized table would force frequent schema migrations and conflate unsupported sensors with missing scrapes.

## Decision
L1 Normalized stores metrics, logs, spans, and topology in fixed long-format Parquet schemas keyed by `(entity_id, metric_id)` with `schema_version` on every row. New sensors, exporters, or services add rows (`metric_id` / `entity_id` values), never columns. Wide feature matrices appear only in versioned L3a (`features/set=<name>-<hash8>`), alongside explicit `obs_state` (`observed | filled | gap | unsupported | not_applicable`).

## Consequences
- Declarative YAML changes in `definitions/` work immediately without altering Parquet table schemas or Go normalizer code.
- DuckDB `read_parquet(..., union_by_name=true)` reads across additive future schema versions cleanly.
