---
doc_id: rb-service-latency-error-spike
title: Service RED Tail Latency and Error Rate Spike
asset_types: [WORKLOAD]
services: []
env: prod
valid_from: "2026-01-01T00:00:00Z"
valid_to: null
source_uri: https://sre.google/sre-book/handling-overload/
---

## Symptoms

- Service error rate exceeds 5% or p95 latency exceeds 500ms across Tempo span metrics.
- Correlated Drain3 log bursts show HTTP 5xx, timeout, or retry storm patterns.

## Diagnostic Steps

- Compare `onset_at` across callers and callees along `depends_on` edges to locate the earliest failing component.
- Check change events for recent deployments, feature flags, or config pushes in the 60m meso window.
- Review error trace spans to determine whether failures are internal exceptions or upstream/downstream waits.

## Safe Remediation Checklist

- Roll back the suspected recent deployment if onset closely follows a release event.
- Apply conservative rate limiting or shed non-critical traffic while the root dependency recovers.
- Verify service error rate remains under 1% and p95 latency stabilizes within baseline before closure.

## Escalation

- Escalate to the service owner if errors persist after rollback or span multiple unrelated dependencies.
