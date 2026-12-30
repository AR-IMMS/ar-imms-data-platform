---
doc_id: rb-mongodb-replication-lag
title: MongoDB Replica Set Replication Lag and Oplog Pressure
domain: database
asset_types: [WORKLOAD, NODE, SERVER, DATABASE]
services: [mongodb, mongod]
metric_names: [mongodb_replset_member_replication_lag, mongodb_op_counters_total, disk_io_await_ms]
signal_patterns: ["replication lag", "oplog", "not primary", "secondary fell off"]
related_runbook_ids: [rb-storage-nvme-iops-readonly]
env: prod
valid_from: "2026-01-01T00:00:00Z"
valid_to: null
source_uri: internal://ar-imms/runbooks/rb-mongodb-replication-lag
---

## Symptoms

- Secondary replication lag climbs steadily past 30 seconds while primary write throughput rises or disk latency degrades.
- Read-preference-secondary queries return stale data or time out.
- Logs show oplog window shrinkage warnings or slow write-concern acknowledgements.

## Diagnostic Steps

- Compare oplog generation rate on the primary against secondary disk IOPS and `disk_io_await_ms`.
- Check network RTT, retransmits, and packet drops between primary and secondary nodes.
- Inspect unindexed bulk writes, TTL cleanup storms, or index builds consuming WiredTiger cache.

## Safe Remediation Checklist

- Pause non-essential bulk imports or backfill jobs driving write amplification.
- Verify secondary node disk space, I/O queue depth, and network health before failover considerations.
- Confirm lag trends monotonically toward zero and oplog window exceeds 24 hours.

## Escalation

- Escalate to the database reliability team if lag exceeds 5 minutes or a secondary enters `RECOVERING` state.
