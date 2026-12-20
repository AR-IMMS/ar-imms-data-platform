---
doc_id: rb-container-oom-killed
title: Container OOMKilled (Exit 137) and Memory Exhaustion
asset_types: [WORKLOAD, NODE, SERVER]
services: []
env: prod
valid_from: "2026-01-01T00:00:00Z"
valid_to: null
source_uri: https://runbooks.prometheus-operator.dev/runbooks/kubernetes/kubecontaineroomkilled/
---

## Symptoms

- Container terminates with exit code 137 (SIGKILL) or enters a restart loop.
- `container.memory.utilization` approaches 1.0 or RSS climbs monotonically preceding a scrape gap.
- Kernel or container runtime logs emit `oom-kill` / `out of memory` error templates.

## Diagnostic Steps

- Compare peak RSS against configured cgroup memory limits and check for recent memory limit changes.
- Correlate onset with request burst metrics or recent deployments in meso change events.
- Inspect Drain3 error bursts and pre-restart allocation or heap summaries when available.

## Safe Remediation Checklist

- Verify downstream callers are handling retries without amplifying memory buffers.
- Roll back a leaking deployment or increase the container memory limit with operator approval.
- Confirm steady-state memory utilization stays below 80% of limit without further restarts for 15 minutes.

## Escalation

- Escalate to the owning service team with the frozen snapshot URI if RSS continues growing linearly after rollback.
