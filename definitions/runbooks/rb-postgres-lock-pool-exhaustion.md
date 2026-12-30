---
doc_id: rb-postgres-lock-pool-exhaustion
title: PostgreSQL Lock Contention and Connection Pool Exhaustion
domain: database
asset_types: [WORKLOAD, NODE, SERVER, DATABASE]
services: [postgres, postgresql, pgbouncer]
metric_names: [pg_stat_activity_count, pg_locks_count, db_connection_utilization]
signal_patterns: ["too many clients", "lock wait timeout", "deadlock detected"]
related_runbook_ids: [rb-service-latency-error-spike]
env: prod
valid_from: "2026-01-01T00:00:00Z"
valid_to: null
source_uri: internal://ar-imms/runbooks/rb-postgres-lock-pool-exhaustion
---

## Symptoms

- Application latency spikes abruptly with HTTP 500/504 and `too many clients already` or `remaining connection slots are reserved`.
- `pg_stat_activity_count` plateaus at `max_connections`, with sessions stuck in `idle in transaction` or waiting on row/relation locks.
- Deadlock or lock wait timeout messages repeat in PostgreSQL logs.

## Diagnostic Steps

- Inspect active vs. `idle in transaction` sessions and lock wait chains via read-only catalog views (`pg_stat_activity`, `pg_locks`).
- Correlate onset with batch jobs, schema migrations, or recent deployment changes.
- Verify connection pooler (PgBouncer) queue depth and client pool sizing across dependent services.

## Safe Remediation Checklist

- Identify the longest-running blocking transaction and verify with the owning team before terminating any PID.
- Temporarily throttle non-critical batch writers or roll back the offending deployment.
- Tune `idle_in_transaction_session_timeout` and pool limits after restoring healthy latency.

## Escalation

- Escalate to DBA on-call with blocking query fingerprints and the frozen snapshot URI if pool saturation recurs within 15 minutes.
