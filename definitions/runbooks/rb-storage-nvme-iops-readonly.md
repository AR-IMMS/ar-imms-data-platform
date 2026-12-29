---
doc_id: rb-storage-nvme-iops-readonly
title: Storage NVMe IOPS Saturation and Read-Only Remount
domain: storage
asset_types: [NODE, SERVER, STORAGE]
services: []
metric_names: [node_disk_io_time_seconds_total, disk_io_await_ms, node_filesystem_readonly]
signal_patterns: ["read-only file system", "i/o error", "nvme timeout", "blocked for more than 120 seconds"]
related_runbook_ids: [rb-node-filesystem-filling-up, rb-mongodb-replication-lag]
env: prod
valid_from: "2026-01-01T00:00:00Z"
valid_to: null
source_uri: internal://ar-imms/runbooks/rb-storage-nvme-iops-readonly
---

## Symptoms

- Disk write latency (`disk_io_await_ms`) surges and kernel logs emit NVMe timeouts or hung-task warnings.
- `node_filesystem_readonly` flips to 1 and services fail writes with `EROFS: Read-only file system`.
- Database commits, WAL flushes, and container startups stall.

## Diagnostic Steps

- Check SMART wear/error counters, kernel `dmesg` NVMe/SATA reset events, and RAID controller health (note missing sensor data if absent).
- Identify top I/O consumers (compaction, snapshots, backups, log flushes) during onset.
- Check whether the volume belongs to a replicated pool or standalone node.

## Safe Remediation Checklist

- Do not force-remount a read-only filesystem `rw` before ruling out underlying media or controller corruption.
- Drain stateful workloads to healthy nodes via approved maintenance procedures when replication is healthy.
- Schedule filesystem check or hardware replacement under a formal maintenance window.

## Escalation

- Immediately escalate to datacenter hardware ops with drive serial, rack location, and snapshot URI.
