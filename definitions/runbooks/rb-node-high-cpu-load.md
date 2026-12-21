---
doc_id: rb-node-high-cpu-load
title: Node High CPU Load and Compute Saturation
asset_types: [SERVER, NODE, WORKLOAD]
services: []
env: prod
valid_from: "2026-01-01T00:00:00Z"
valid_to: null
source_uri: https://runbooks.prometheus-operator.dev/runbooks/node/nodehighcpuload/
---

## Symptoms

- Sustained CPU utilization above 85% or CPU throttling spikes coinciding with elevated p95/p99 request latency.
- `host.cpu.utilization` or `container.cpu.utilization` deviates above the T-24h baseline (robust Z-score >= 3.5).

## Diagnostic Steps

- Compare host CPU utilization against the T-24h baseline to distinguish planned batch work from unexpected saturation.
- Identify top CPU-consuming workloads attached via `runs_on` edges on the affected node.
- Inspect Tempo traces and thread/GC metrics to separate CPU-bound loops from downstream lock/IO contention.

## Safe Remediation Checklist

- Confirm whether recent deploy or config change events overlap the onset timestamp before restarting services.
- Throttle or drain noisy non-critical workloads off the saturated node under operator approval.
- Scale CPU quota or horizontal replicas for the offending workload and observe utilization dropping below 75%.
- Verify request p95 latency returns to baseline for at least 2 consecutive alert evaluation windows.

## Escalation

- Escalate to the platform on-call owner if CPU stays above 90% after draining non-critical workloads or if hardware thermal throttling accompanies saturation.
