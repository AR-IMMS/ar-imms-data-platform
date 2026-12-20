---
doc_id: rb-node-filesystem-filling-up
title: Node Filesystem Space or Inodes Filling Up
asset_types: [SERVER, NODE]
services: []
env: prod
valid_from: "2026-01-01T00:00:00Z"
valid_to: null
source_uri: https://runbooks.prometheus-operator.dev/runbooks/node/nodefilesystemspacefillingup/
---

## Symptoms

- Disk space utilization rises steadily toward exhaustion or write latency spikes across local volumes.
- Application or database logs report `no space left on device` or WAL flush failures.

## Diagnostic Steps

- Identify the affected mountpoint and inspect top directories (container logs, WAL segments, temporary caches).
- Check whether unlinked open files or runaway debug logging caused rapid disk growth.
- Verify log rotation and telemetry buffer caps are active on the host.

## Safe Remediation Checklist

- Safely rotate or truncate oversized non-critical temporary/log files under operator approval.
- Reduce debug log verbosity or adjust retention policies to stop ongoing growth.
- Confirm free disk headroom exceeds 20% and dependent write error rates return to zero.

## Escalation

- Escalate to infrastructure engineering if volume expansion or storage migration is required.
