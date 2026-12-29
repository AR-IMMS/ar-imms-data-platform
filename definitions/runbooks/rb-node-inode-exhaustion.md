---
doc_id: rb-node-inode-exhaustion
title: Node Filesystem Inode Exhaustion (ENOSPC with Free Bytes)
domain: storage
asset_types: [NODE, SERVER]
services: []
metric_names: [node_filesystem_files_free, node_filesystem_avail_bytes]
signal_patterns: ["no space left on device", "inode exhaustion", "cannot create temp file"]
related_runbook_ids: [rb-node-filesystem-filling-up]
env: prod
valid_from: "2026-01-01T00:00:00Z"
valid_to: null
source_uri: internal://ar-imms/runbooks/rb-node-inode-exhaustion
---

## Symptoms

- Applications fail with `No space left on device` (`ENOSPC`) even though `df -h` shows ample free disk bytes.
- `node_filesystem_files_free` approaches 0 (inode utilization near 100%).
- Cron jobs, container runtimes, or log writers cannot create temporary or lock files.

## Diagnostic Steps

- Compare byte utilization (`node_filesystem_avail_bytes`) against inode utilization (`node_filesystem_files_free`).
- Locate directories accumulating millions of tiny files (session caches, mail spools, orphaned container overlays, temp artifacts).
- Verify whether a misconfigured job or runaway exporter is continuously creating small files.

## Safe Remediation Checklist

- Confirm with the owning service before pruning stale spool, cache, or temp directories in bounded batches.
- Fix the retention/cleanup job or container log rotation causing tiny-file buildup.
- Verify free inodes recover above 20% and affected services resume normal writes.

## Escalation

- Escalate to infrastructure engineering if inode exhaustion stems from filesystem sizing rather than runaway file creation.
