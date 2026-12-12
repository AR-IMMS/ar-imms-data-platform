---
id: rb-dependency-outage
title: Downstream Dependency Outage & Cascading 5xx Triage
scenarios: [SCN-02, dependency_outage, downstream_unavailable]
symptoms: [connection refused, 502 bad gateway, 503 service unavailable, error_rate spike, broken pipe, timeout calling callee]
asset_types: [WORKLOAD]
steps:
  - step_id: verify-callee-container-state
    title: Check whether the downstream dependency workload is crashed, restarting, or paused
    risk: LOW
  - step_id: inspect-callee-error-logs
    title: Review error logs and recent exit status on the downstream workload before restarting callers
    risk: LOW
  - step_id: restore-or-restart-downstream-service
    title: Restore the degraded downstream service and confirm healthy readiness probes
    risk: MEDIUM
  - step_id: verify-upstream-caller-recovery
    title: Confirm caller error rates and circuit-breaker health normalize for at least 60 seconds
    risk: LOW
---
# Downstream Dependency Outage & Cascading 5xx Triage

When a caller workload (`edge-gateway`) reports elevated 5xx error rates alongside a `depends_on` edge to a downstream callee (`edge-worker` or `edge-cache`), verify whether the callee process stopped or refuses connections before mutating the caller.
