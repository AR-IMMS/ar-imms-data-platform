---
doc_id: rb-dependency-outage
title: Downstream Dependency Outage and Cascading 5xx
asset_types: [WORKLOAD]
services: []
env: prod
valid_from: "2026-01-01T00:00:00Z"
valid_to: null
source_uri: https://sre.google/sre-book/addressing-cascading-failures/
---

## Symptoms

- Upstream callers report elevated 502/503 responses, `connection refused`, `broken pipe`, or upstream timeout log bursts.
- Topology PageRank concentrates blame on a downstream callee along `depends_on` edges.

## Diagnostic Steps

- Check readiness probes, container state, and recent exit codes on the downstream callee before touching callers.
- Inspect callee error logs and resource metrics (CPU/memory/disk) around `t_true_start`.
- Confirm whether upstream retry loops are overwhelming the recovering dependency.

## Safe Remediation Checklist

- Restore or restart the degraded downstream dependency under operator approval.
- Confirm downstream readiness probes pass and queue backlogs drain steadily.
- Verify upstream caller error rates and latency recover for at least 60 seconds without manual caller restarts.

## Escalation

- Escalate to the dependency service team if restarts fail or data corruption is suspected.
