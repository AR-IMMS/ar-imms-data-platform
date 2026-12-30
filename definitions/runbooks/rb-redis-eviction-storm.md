---
doc_id: rb-redis-eviction-storm
title: Redis Memory Saturation and Key Eviction Storm
domain: database
asset_types: [WORKLOAD, NODE, SERVER, DATABASE]
services: [redis, redis-server]
metric_names: [redis_memory_used_bytes, redis_evicted_keys_total, cache_hit_ratio]
signal_patterns: ["OOM command not allowed", "evicted_keys", "maxmemory"]
related_runbook_ids: [rb-container-oom-killed, rb-postgres-lock-pool-exhaustion]
env: prod
valid_from: "2026-01-01T00:00:00Z"
valid_to: null
source_uri: internal://ar-imms/runbooks/rb-redis-eviction-storm
---

## Symptoms

- `redis_memory_used_bytes` hits `maxmemory` and `redis_evicted_keys_total` spikes sharply.
- Cache hit ratio collapses, causing downstream PostgreSQL/MongoDB CPU and connection spikes.
- Write commands return `OOM command not allowed when used memory > 'maxmemory'` under `noeviction` policies.

## Diagnostic Steps

- Check memory fragmentation ratio, RDB/AOF fork copy-on-write overhead, and connected client output buffers.
- Inspect keyspace TTL distribution and identify unbounded key prefixes or missing expirations.
- Correlate cache miss surge with upstream traffic spikes or recent feature releases.

## Safe Remediation Checklist

- Verify cache eviction policy matches workload expectations before adjusting `maxmemory`.
- Roll back any release writing oversized or non-expiring cache keys; avoid running blocking `KEYS *` on production.
- Monitor downstream database load while cache hit ratio recovers above baseline.

## Escalation

- Escalate to the service owner and platform team if memory stays above 90% of `maxmemory` after TTL review.
